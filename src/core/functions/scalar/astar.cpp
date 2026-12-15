#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/interrupt_checker.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>
#include <duckpgq/core/utils/weighted_search.hpp>
#include <duckpgq_extension.hpp>

#include <cmath>

namespace duckdb {

static constexpr const char *ASTAR_NAME = "astar";
//! Relative slack of the consistency check, so that an edge whose weight is exactly the straight-line distance of
//! its endpoints is not rejected for a rounding error.
static constexpr double CONSISTENCY_TOLERANCE = 1e-9;

struct AStarFunctionData final : FunctionData {
	AStarFunctionData(int32_t csr_id, bool integer_weights) : csr_id(csr_id), integer_weights(integer_weights) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<AStarFunctionData>(csr_id, integer_weights);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<AStarFunctionData>();
		return csr_id == other.csr_id && integer_weights == other.integer_weights;
	}

	int32_t csr_id;
	bool integer_weights;
};

static LogicalType AStarReturnType(bool integer_weights) {
	child_list_t<LogicalType> children;
	children.emplace_back("distance", integer_weights ? LogicalType::BIGINT : LogicalType::DOUBLE);
	children.emplace_back("path", LogicalType::LIST(LogicalType::BIGINT));
	return LogicalType::STRUCT(std::move(children));
}

static unique_ptr<FunctionData> AStarBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("astar: the CSR id must be constant");
	}
	if (!arguments[3]->IsFoldable()) {
		throw InvalidInputException("astar: the weight type must be constant");
	}
	auto csr_id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]).GetValue<int32_t>();
	auto integer_weights = ExpressionExecutor::EvaluateScalar(context, *arguments[3]).GetValue<bool>();
	input.GetBoundFunction().SetReturnType(AStarReturnType(integer_weights));
	GetDuckPGQState(context)->csr_to_delete.insert(csr_id);
	return make_uniq<AStarFunctionData>(csr_id, integer_weights);
}

//! The cheapest path found by the search: its length and its vertices from the source to the target.
template <class T>
struct AStarPath {
	T distance;
	vector<int64_t> vertices;
};

//! The estimate of every vertex's distance to the target, copied from the list argument and counted against
//! memory_limit.
struct AStarHeuristic {
	explicit AStarHeuristic(ClientContext &context) : memory(context) {
	}
	vector<double> values;
	DuckPGQMemoryReservation memory;
};

template <class LIST_ENTRY>
static void ReadHeuristic(ClientContext &context, const LIST_ENTRY &list, int64_t vertex_count,
                          AStarHeuristic &heuristic) {
	auto length = list.GetListLength();
	if (NumericCast<int64_t>(length) != vertex_count) {
		throw InvalidInputException("astar: the heuristic has %d values for a graph of %d vertices", length,
		                            vertex_count);
	}
	heuristic.memory.Reserve<double>(vertex_count);
	heuristic.values.reserve(length);
	InterruptChecker interrupt(context);
	for (auto value : list.GetChildValues()) {
		interrupt.Step();
		if (!value.IsValid()) {
			throw InvalidInputException("astar: every vertex needs both coordinates, found a vertex with a NULL one");
		}
		auto estimate = value.GetValue();
		if (!std::isfinite(estimate) || estimate < 0) {
			throw InvalidInputException("astar: the vertex coordinates must be finite numbers");
		}
		heuristic.values.push_back(estimate);
	}
}

//! A* answers correctly with non-negative weights and a heuristic that no edge undercuts: the estimate of an edge's
//! source may exceed the estimate of its destination by at most the edge's weight.
template <class T>
static void CheckWeightsAndConsistency(ClientContext &context, const CSR &csr, int64_t vertex_count,
                                       const vector<T> &weights, const vector<double> &heuristic) {
	InterruptChecker interrupt(context);
	for (int64_t vertex = 0; vertex < vertex_count; vertex++) {
		interrupt.Step(NumericCast<idx_t>(csr.v[vertex + 1] - csr.v[vertex]) + 1);
		for (int64_t index = csr.v[vertex]; index < csr.v[vertex + 1]; index++) {
			CheckNonNegativeWeight(weights[index], ASTAR_NAME);
			auto gain = heuristic[vertex] - heuristic[csr.e[index]];
			auto weight = static_cast<double>(weights[index]);
			if (gain - weight > CONSISTENCY_TOLERANCE * MaxValue(1.0, heuristic[vertex])) {
				throw InvalidInputException(
				    "astar: an edge of weight %s brings a path %s closer to the target in straight-line distance; "
				    "every edge weight must be at least the straight-line distance between its endpoints",
				    Value::CreateValue<T>(weights[index]).ToString(), Value::DOUBLE(gain).ToString());
			}
		}
	}
}

//! The search state per vertex, counted against memory_limit.
template <class T>
struct AStarVertices {
	AStarVertices(ClientContext &context, int64_t vertex_count) : memory(context) {
		auto count = NumericCast<idx_t>(vertex_count);
		memory.Reserve(count * (sizeof(T) + sizeof(int64_t)) + (count + 7) / 8);
		distance.assign(count, T(0));
		parent.assign(count, -1);
		reached.assign(count, false);
	}
	//! The cheapest known distance from the source, the vertex it was reached from, and whether it was reached.
	vector<T> distance;
	vector<int64_t> parent;
	vector<bool> reached;
	DuckPGQMemoryReservation memory;
};

static vector<int64_t> TracePath(const vector<int64_t> &parent, int64_t source, int64_t target,
                                 DuckPGQMemoryReservation &memory) {
	idx_t length = 1;
	for (auto vertex = target; vertex != source; vertex = parent[vertex]) {
		length++;
	}
	memory.Reserve<int64_t>(NumericCast<int64_t>(length));
	vector<int64_t> path(length);
	auto vertex = target;
	for (idx_t position = length; position > 0; position--) {
		path[position - 1] = vertex;
		vertex = parent[vertex];
	}
	return path;
}

//! A* from source to target, ordered by the distance from the source plus the heuristic's estimate of the rest.
template <class T>
static optional<AStarPath<T>> RunAStar(ClientContext &context, const CSR &csr, int64_t vertex_count, int64_t source,
                                       int64_t target, const vector<T> &weights, const vector<double> &heuristic,
                                       DuckPGQMemoryReservation &path_memory) {
	AStarVertices<T> vertices(context, vertex_count);
	bool found = false;
	RunWeightedSearch(
	    context, csr, source, weights, vertices.distance, vertices.reached, ASTAR_NAME,
	    [&](int64_t vertex) { return heuristic[vertex]; },
	    [&](int64_t vertex, int64_t from) { vertices.parent[vertex] = from; },
	    [&](int64_t vertex) {
		    found = vertex == target;
		    return found;
	    });
	if (!found) {
		return optional<AStarPath<T>>();
	}
	return AStarPath<T> {vertices.distance[target], TracePath(vertices.parent, source, target, path_memory)};
}

template <class T>
static const vector<T> &CSRWeights(const CSR &csr) {
	if constexpr (std::is_integral<T>::value) {
		return csr.w;
	} else {
		return csr.w_double;
	}
}

template <class T, class LIST_ENTRY>
static optional<AStarPath<T>> FindPath(ClientContext &context, optional_ptr<CSR> csr, int64_t source, int64_t target,
                                       const LIST_ENTRY &heuristic_list, DuckPGQMemoryReservation &path_memory) {
	if (!csr || !csr->initialized_e) {
		// create_csr_edge never ran a row: no edge has a weight, so the source reaches only itself.
		if (source == target) {
			return AStarPath<T> {T(0), vector<int64_t> {source}};
		}
		return optional<AStarPath<T>>();
	}
	auto vertex_count = static_cast<int64_t>(csr->vsize) - 2;
	if (source < 0 || source >= vertex_count || target < 0 || target >= vertex_count) {
		throw InvalidInputException("astar: the source or target vertex is outside the vertex range");
	}
	auto &weights = CSRWeights<T>(*csr);
	if (weights.size() != csr->e.size()) {
		throw InternalException("astar: the CSR has no weight of the expected type for every edge");
	}
	AStarHeuristic heuristic(context);
	ReadHeuristic(context, heuristic_list, vertex_count, heuristic);
	CheckWeightsAndConsistency(context, *csr, vertex_count, weights, heuristic.values);
	return RunAStar(context, *csr, vertex_count, source, target, weights, heuristic.values, path_memory);
}

template <class T>
static void ExecuteAStar(ClientContext &context, DuckPGQState &duckpgq_state, const AStarFunctionData &info,
                         DataChunk &args, Vector &result) {
	auto sources = args.data[1].Values<int64_t>();
	auto targets = args.data[2].Values<int64_t>();
	// The list iterator reads flat and constant lists; a dictionary vector it requires flattened (vector_iterator.hpp).
	if (args.data[4].GetVectorType() == VectorType::DICTIONARY_VECTOR) {
		args.data[4].Flatten();
	}
	auto heuristics = args.data[4].Values<VectorListType<double>>();
	auto csr = duckpgq_state.TryGetCSR(info.csr_id);

	auto writer = FlatVector::Writer<VectorStructType<T, VectorListType<int64_t>>>(result, args.size());
	for (idx_t row = 0; row < args.size(); row++) {
		auto source = sources[row];
		auto target = targets[row];
		auto heuristic = heuristics[row];
		if (!source.IsValid()) {
			throw InvalidInputException("astar: the source vertex does not exist");
		}
		if (!target.IsValid()) {
			throw InvalidInputException("astar: the target vertex does not exist");
		}
		if (!heuristic.IsValid()) {
			throw InvalidInputException("astar: every vertex needs both coordinates, found a vertex with a NULL one");
		}
		DuckPGQMemoryReservation path_memory(context);
		auto path = FindPath<T>(context, csr, source.GetValue(), target.GetValue(), heuristic, path_memory);
		if (!path) {
			writer.WriteNull();
			continue;
		}
		writer.WriteValue([&](auto &distance_writer, auto &path_writer) {
			distance_writer.WriteValue(path->distance);
			idx_t position = 0;
			for (auto &vertex_writer : path_writer.WriteList(path->vertices.size())) {
				vertex_writer.WriteValue(path->vertices[position++]);
			}
		});
	}
}

//! astar(csr_id, source rowid, target rowid, integer_weights, heuristic): the cheapest path from the source to the
//! target in the weighted CSR as STRUCT(distance, path of rowids), or NULL when there is none. heuristic holds, per
//! vertex rowid, an estimate of its distance to the target that no edge undercuts.
static void AStarFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<AStarFunctionData>();
	auto &context = state.GetContext();
	auto duckpgq_state = GetDuckPGQState(context);
	if (info.integer_weights) {
		ExecuteAStar<int64_t>(context, *duckpgq_state, info, args, result);
	} else {
		ExecuteAStar<double>(context, *duckpgq_state, info, args, result);
	}
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterAStarScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function(ASTAR_NAME,
	                        {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BOOLEAN,
	                         LogicalType::LIST(LogicalType::DOUBLE)},
	                        LogicalType::ANY, AStarFunction, AStarBind);
	// An unknown vertex, negative weights, an inconsistent heuristic and an overflowing length are errors.
	function.SetFallible();
	// A NULL vertex or heuristic is an unknown vertex or a missing coordinate, reported instead of propagated.
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(function);
}

} // namespace duckdb
