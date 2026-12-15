#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>
#include <duckpgq/core/utils/weighted_search.hpp>
#include <duckpgq_extension.hpp>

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

//! The distances from the source to every vertex it reaches: the weighted search with a zero estimate.
template <class T>
static void RunDijkstra(ClientContext &context, const CSR &csr, int64_t vertex_count, int64_t source,
                        const vector<T> &weights, DijkstraState &state, vector<T> &dist) {
	CheckNonNegativeWeights(context, weights, "dijkstra");
	state.Allocate(vertex_count, dist);
	RunWeightedSearch(
	    context, csr, source, weights, dist, state.reached, "dijkstra", [](int64_t) { return T(0); },
	    [](int64_t, int64_t) {}, [](int64_t) { return false; });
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
	auto vertex_count = NumericCast<int64_t>(csr->VertexCount());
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
	UnaryExecutor::Execute<int64_t, T>(vertices, result, count, [&](int64_t vertex) {
		if (vertex < 0 || vertex >= static_cast<int64_t>(state.reached.size()) || !state.reached[vertex]) {
			return optional<T>();
		}
		return optional<T>(dist[vertex]);
	});
}

//! dijkstra(csr_id, source rowid, vertex rowid, integer_weights): the length of the cheapest path from the source to
//! the vertex in the weighted CSR, or NULL when there is none.
static void DijkstraFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<DijkstraFunctionData>();
	auto duckpgq_state = GetDuckPGQState(info.context);

	auto source_values = args.data[1].Values<int64_t>();

	auto &search = *info.state;
	lock_guard<mutex> guard(search.lock);
	for (auto entry : source_values) {
		if (!entry.IsValid()) {
			throw InvalidInputException("dijkstra: the source vertex does not exist");
		}
		auto source = entry.GetValue();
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
