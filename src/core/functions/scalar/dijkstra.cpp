#include "duckdb/common/operator/add.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>
#include <duckpgq_extension.hpp>
#include <algorithm>
#include <type_traits>

namespace duckdb {

//! The distances from one source vertex, shared by all copies of the bind data so that the search runs once per query.
struct DijkstraState {
	explicit DijkstraState(ClientContext &context) : memory(context) {
	}

	//! Sizes reached and dist for vertex_count vertices, counted against memory_limit.
	template <class T>
	void Allocate(int64_t vertex_count, vector<T> &dist) {
		memory.Resize(BitmapBytes(vertex_count) + NumericCast<idx_t>(vertex_count) * sizeof(T));
		reached.assign(vertex_count, false);
		dist.assign(vertex_count, T(0));
	}
	static idx_t BitmapBytes(int64_t count) {
		return (NumericCast<idx_t>(count) + 7) / 8;
	}

	mutex lock;
	bool computed = false;
	int64_t source = -1;
	//! Per vertex: whether the source reaches it, and the length of the cheapest path to it.
	vector<bool> reached;
	vector<int64_t> dist_bigint;
	vector<double> dist_double;
	//! The memory of reached and of the distances, released with the state at the end of the query.
	DuckPGQMemoryReservation memory;
};

struct DijkstraFunctionData final : FunctionData {
	DijkstraFunctionData(ClientContext &context, int32_t csr_id, bool integer_weights, shared_ptr<DijkstraState> state)
	    : context(context), csr_id(csr_id), integer_weights(integer_weights), state(std::move(state)) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<DijkstraFunctionData>(context, csr_id, integer_weights, state);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<DijkstraFunctionData>();
		return csr_id == other.csr_id && integer_weights == other.integer_weights;
	}

	ClientContext &context;
	int32_t csr_id;
	bool integer_weights;
	shared_ptr<DijkstraState> state;
};

static unique_ptr<FunctionData> DijkstraBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}
	if (!arguments[3]->IsFoldable()) {
		throw InvalidInputException("The weight type of dijkstra must be constant.");
	}
	auto csr_id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]).GetValue<int32_t>();
	auto integer_weights = ExpressionExecutor::EvaluateScalar(context, *arguments[3]).GetValue<bool>();
	input.GetBoundFunction().SetReturnType(integer_weights ? LogicalType::BIGINT : LogicalType::DOUBLE);
	GetDuckPGQState(context)->csr_to_delete.insert(csr_id);
	return make_uniq<DijkstraFunctionData>(context, csr_id, integer_weights, make_shared_ptr<DijkstraState>(context));
}

template <class T>
static void CheckWeights(const vector<T> &weights) {
	for (auto weight : weights) {
		// The negated comparison also rejects NaN.
		if (!(weight >= T(0))) {
			throw InvalidInputException("dijkstra requires non-negative edge weights, found the weight %s",
			                            Value::CreateValue<T>(weight).ToString());
		}
	}
}

//! Orders heap entries so that the one with the smallest distance is on top.
template <class T>
struct DijkstraEntryGreater {
	bool operator()(const pair<T, int64_t> &left, const pair<T, int64_t> &right) const {
		return left > right;
	}
};

//! A binary min-heap of (distance, vertex) whose buffer is counted against memory_limit before it grows.
template <class T>
class DijkstraHeap {
public:
	using entry_t = pair<T, int64_t>;

	explicit DijkstraHeap(ClientContext &context) : memory(context) {
	}
	bool Empty() const {
		return entries.empty();
	}
	void Push(T distance, int64_t vertex) {
		if (entries.size() == entries.capacity()) {
			auto capacity = MaxValue<idx_t>(INITIAL_CAPACITY, 2 * entries.capacity());
			memory.Resize(capacity * sizeof(entry_t));
			entries.reserve(capacity);
		}
		entries.emplace_back(distance, vertex);
		std::push_heap(entries.begin(), entries.end(), DijkstraEntryGreater<T>());
	}
	entry_t Pop() {
		std::pop_heap(entries.begin(), entries.end(), DijkstraEntryGreater<T>());
		auto top = entries.back();
		entries.pop_back();
		return top;
	}

private:
	static constexpr idx_t INITIAL_CAPACITY = 1024;
	vector<entry_t> entries;
	DuckPGQMemoryReservation memory;
};

//! Dijkstra's algorithm with a binary heap. Entries that a shorter distance has superseded are skipped when popped.
template <class T>
static void RunDijkstra(ClientContext &context, const CSR &csr, int64_t vertex_count, int64_t source,
                        const vector<T> &weights, DijkstraState &state, vector<T> &dist) {
	CheckWeights(weights);
	state.Allocate(vertex_count, dist);
	auto &reached = state.reached;
	DuckPGQMemoryReservation settled_memory(context);
	settled_memory.Reserve(DijkstraState::BitmapBytes(vertex_count));
	vector<bool> settled(vertex_count, false);
	DijkstraHeap<T> queue(context);
	reached[source] = true;
	queue.Push(T(0), source);
	while (!queue.Empty()) {
		context.InterruptCheck();
		auto top = queue.Pop();
		auto vertex = top.second;
		if (settled[vertex]) {
			continue;
		}
		settled[vertex] = true;
		for (int64_t index = csr.v[vertex]; index < csr.v[vertex + 1]; index++) {
			auto neighbour = csr.e[index];
			if (settled[neighbour]) {
				continue;
			}
			T candidate;
			if constexpr (std::is_integral<T>::value) {
				if (!TryAddOperator::Operation<T, T, T>(top.first, weights[index], candidate)) {
					throw OutOfRangeException("dijkstra: the length of a path overflows BIGINT");
				}
			} else {
				candidate = top.first + weights[index];
			}
			if (!reached[neighbour] || candidate < dist[neighbour]) {
				reached[neighbour] = true;
				dist[neighbour] = candidate;
				queue.Push(candidate, neighbour);
			}
		}
	}
}

static void ComputeDistances(DuckPGQState &duckpgq_state, const DijkstraFunctionData &info, int64_t source) {
	auto &state = *info.state;
	auto csr = duckpgq_state.TryGetCSR(info.csr_id);
	state.source = source;
	state.computed = true;
	if (!csr || !csr->initialized_e) {
		// create_csr_edge never ran a row: the edge table has no edge with a weight, so the source reaches only itself.
		if (info.integer_weights) {
			state.Allocate(source + 1, state.dist_bigint);
		} else {
			state.Allocate(source + 1, state.dist_double);
		}
		state.reached[source] = true;
		return;
	}
	auto vertex_count = static_cast<int64_t>(csr->vsize) - 2;
	if (source < 0 || source >= vertex_count) {
		throw InvalidInputException("dijkstra: source vertex %d is outside the vertex range", source);
	}
	if (info.integer_weights) {
		if (csr->w.size() != csr->e.size()) {
			throw InternalException("dijkstra: the CSR has no integer weight for every edge");
		}
		RunDijkstra<int64_t>(info.context, *csr, vertex_count, source, csr->w, state, state.dist_bigint);
	} else {
		if (csr->w_double.size() != csr->e.size()) {
			throw InternalException("dijkstra: the CSR has no floating-point weight for every edge");
		}
		RunDijkstra<double>(info.context, *csr, vertex_count, source, csr->w_double, state, state.dist_double);
	}
}

template <class T>
static void WriteDistances(const DijkstraState &state, const vector<T> &dist, Vector &vertices, idx_t count,
                           Vector &result) {
	UnifiedVectorFormat vertex_data;
	vertices.ToUnifiedFormat(vertex_data);
	auto vertex_values = UnifiedVectorFormat::GetData<int64_t>(vertex_data);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto result_data = FlatVector::GetDataMutable<T>(result);
	auto &result_validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < count; i++) {
		auto index = vertex_data.sel->get_index(i);
		if (!vertex_data.validity.RowIsValid(index)) {
			result_validity.SetInvalid(i);
			continue;
		}
		auto vertex = vertex_values[index];
		if (vertex < 0 || vertex >= static_cast<int64_t>(state.reached.size()) || !state.reached[vertex]) {
			result_validity.SetInvalid(i);
			continue;
		}
		result_data[i] = dist[vertex];
	}
}

//! dijkstra(csr_id, source rowid, vertex rowid, integer_weights): the length of the cheapest path from the source to
//! the vertex in the weighted CSR, or NULL when there is none.
static void DijkstraFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<DijkstraFunctionData>();
	auto duckpgq_state = GetDuckPGQState(info.context);

	UnifiedVectorFormat source_data;
	args.data[1].ToUnifiedFormat(source_data);
	auto source_values = UnifiedVectorFormat::GetData<int64_t>(source_data);

	auto &search = *info.state;
	lock_guard<mutex> guard(search.lock);
	for (idx_t i = 0; i < args.size(); i++) {
		auto index = source_data.sel->get_index(i);
		if (!source_data.validity.RowIsValid(index)) {
			throw InvalidInputException("dijkstra: the source vertex does not exist");
		}
		auto source = source_values[index];
		if (!search.computed || search.source != source) {
			if (search.computed) {
				throw InvalidInputException("dijkstra: the source vertex must be the same for every row");
			}
			ComputeDistances(*duckpgq_state, info, source);
		}
	}
	if (info.integer_weights) {
		WriteDistances<int64_t>(search, search.dist_bigint, args.data[2], args.size(), result);
	} else {
		WriteDistances<double>(search, search.dist_double, args.data[2], args.size(), result);
	}
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterDijkstraScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("dijkstra",
	                        {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BOOLEAN},
	                        LogicalType::ANY, DijkstraFunction, DijkstraBind);
	// Negative weights, an unknown source and an overflowing path length are reported as errors.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
