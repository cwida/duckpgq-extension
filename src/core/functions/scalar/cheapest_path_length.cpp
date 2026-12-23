#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/cheapest_path_length_function_data.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq_extension.hpp>

#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>
#include <duckpgq/core/utils/weighted_search.hpp>

namespace duckdb {

//! The distance of a vertex that a lane has not reached
template <typename T>
static constexpr T UnreachedDistance() {
	return std::numeric_limits<T>::max();
}

template <typename T, int16_t lane_limit>
static int16_t
InitialiseBellmanFord(const DataChunk &args, int64_t input_size, const VectorIterator<int64_t> &src_values,
                      const VectorIterator<int64_t> &target_values, idx_t result_size, vector<T> &dists) {
	// One flat array of input_size x lane_limit distances: the lanes of vertex v are dists[v * lane_limit, ...).
	dists.assign((idx_t)input_size * lane_limit, UnreachedDistance<T>());

	// The lane of a row is its position inside the batch. Rows with a NULL source or destination get no search, but
	// they must not shift the lanes of the valid rows behind them (the lane used to be counted over valid rows only
	// while the results were read back by row position, so valid rows could receive another row's distances).
	int16_t rows = 0;
	for (idx_t lane = 0; lane < (idx_t)lane_limit && result_size + lane < args.size(); lane++, rows++) {
		auto i = result_size + lane;
		auto src = src_values[i];
		if (src.IsValid() && target_values[i].IsValid()) {
			dists[(idx_t)src.GetValue() * lane_limit + lane] = 0;
		}
	}
	return rows;
}

template <typename T>
bool UpdateOneLane(T &n_dist, T v_dist, T weight, const char *name) {
	if (v_dist == UnreachedDistance<T>()) {
		return false;
	}
	T new_dist = AddPathLength(v_dist, weight, name);
	if (new_dist == UnreachedDistance<T>() && std::is_integral<T>::value) {
		// The largest BIGINT marks an unreached vertex, so it cannot be a cost.
		throw OutOfRangeException("%s: the length of a path overflows BIGINT", name);
	}
	bool better = new_dist < n_dist;
	T min = better ? new_dist : n_dist;
	n_dist = min;
	return better;
}

template <typename T, int16_t lane_limit>
bool UpdateLanes(vector<T> &dists, int64_t v, int64_t n, T weight, const char *name) {
	const T *v_dists = dists.data() + (idx_t)v * lane_limit;
	T *n_dists = dists.data() + (idx_t)n * lane_limit;
	bool xor_diff = false;
	for (idx_t lane_idx = 0; lane_idx < (idx_t)lane_limit; lane_idx++) {
		xor_diff |= UpdateOneLane<T>(n_dists[lane_idx], v_dists[lane_idx], weight, name);
	}
	return xor_diff;
}

template <typename T, int16_t lane_limit>
int16_t TemplatedBatchBellmanFord(CSR *csr, DataChunk &args, int64_t input_size,
                                  const VectorIterator<int64_t> &src_values,
                                  const VectorIterator<int64_t> &target_values, const std::vector<T> &weight_array,
                                  int16_t result_size, VectorWriter<T> &result_writer, ClientContext &context,
                                  InterruptChecker &interrupt, const char *name) {
	// dists: input_size x lane_limit distances in one flat array
	DuckPGQMemoryReservation memory(context);
	memory.Reserve<T>(input_size * lane_limit);
	vector<T> dists;
	int16_t curr_batch_size =
	    InitialiseBellmanFord<T, lane_limit>(args, input_size, src_values, target_values, result_size, dists);
	//! Worklist of the vertices whose distance improved in some lane since their edges were last relaxed. A pass
	//! relaxes only the edges of the vertices in `frontier` and collects the vertices it improves in `next`, so a pass
	//! costs the edges of the changed vertices instead of all edges, and the number of passes no longer depends on the
	//! order in which the vertex rows are stored. `queued` marks a vertex that is waiting in `frontier` or `next`: a
	//! vertex that improves while it still waits in `frontier` is relaxed with its new distance there and is not added
	//! again.
	//! `queued` keeps a vertex from appearing twice in `frontier` or in `next`, so each holds at most input_size.
	memory.Reserve<int64_t>(2 * input_size);
	memory.Reserve(NumericCast<idx_t>(input_size) / 8 + 1);
	vector<int64_t> frontier;
	vector<int64_t> next;
	frontier.reserve(NumericCast<idx_t>(input_size));
	next.reserve(NumericCast<idx_t>(input_size));
	vector<bool> queued(input_size, false);
	for (idx_t i = result_size; i < (idx_t)(result_size + curr_batch_size); i++) {
		auto src_entry = src_values[i];
		if (!src_entry.IsValid() || !target_values[i].IsValid()) {
			continue;
		}
		auto src = src_entry.GetValue();
		if (!queued[src]) {
			queued[src] = true;
			next.push_back(src);
		}
	}
	// Pass p accounts for every path of at most p edges. Without a cycle of negative weight reachable from a source,
	// no distance improves after pass input_size - 1; an improvement in pass input_size is such a cycle.
	for (int64_t pass = 0; !next.empty(); pass++) {
		if (pass == input_size) {
			throw InvalidInputException(
			    "%s: a source vertex reaches a cycle whose edge weights add up to less than zero", name);
		}
		interrupt.Step(next.size());
		std::swap(frontier, next);
		next.clear();
		for (auto v : frontier) {
			queued[v] = false;
			//! Loop through all the n neighbours of v
			for (auto index = (int64_t)csr->v[v]; index < (int64_t)csr->v[v + 1]; index++) {
				auto n = (int64_t)csr->e[index];
				//! Get weight of (v,n)
				if (UpdateLanes<T, lane_limit>(dists, v, n, weight_array[index], name) && !queued[n]) {
					queued[n] = true;
					next.push_back(n);
				}
			}
		}
	}
	for (idx_t i = result_size; i < (idx_t)(result_size + curr_batch_size); i++) {
		auto target = target_values[i];
		if (!src_values[i].IsValid() || !target.IsValid()) {
			result_writer.WriteNull();
			continue;
		}
		auto resulting_distance = dists[(idx_t)target.GetValue() * lane_limit + (i - result_size)];
		if (resulting_distance == UnreachedDistance<T>()) {
			result_writer.WriteNull();
		} else {
			result_writer.WriteValue(resulting_distance);
		}
	}
	dists.clear();
	return curr_batch_size;
}

template <typename T>
void TemplatedBellmanFord(CSR *csr, DataChunk &args, int64_t input_size, Vector &result,
                          const std::vector<T> &weight_array, ClientContext &context, const char *name) {
	auto src_values = args.data[2].Values<int64_t>();
	auto target_values = args.data[3].Values<int64_t>();
	idx_t result_size = 0;
	auto result_writer = FlatVector::Writer<T>(result, args.size());
	// One checker for all batches, so that the work of short batches adds up to a check
	InterruptChecker interrupt(context);
	while (result_size < args.size()) {
		if ((args.size() - result_size) / 256 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 256>(csr, args, input_size, src_values, target_values, weight_array,
			                                      result_size, result_writer, context, interrupt, name);
		} else if ((args.size() - result_size) / 128 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 128>(csr, args, input_size, src_values, target_values, weight_array,
			                                      result_size, result_writer, context, interrupt, name);
		} else if ((args.size() - result_size) / 64 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 64>(csr, args, input_size, src_values, target_values, weight_array,
			                                     result_size, result_writer, context, interrupt, name);
		} else if ((args.size() - result_size) / 16 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 16>(csr, args, input_size, src_values, target_values, weight_array,
			                                     result_size, result_writer, context, interrupt, name);
		} else if ((args.size() - result_size) / 8 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 8>(csr, args, input_size, src_values, target_values, weight_array,
			                                    result_size, result_writer, context, interrupt, name);
		} else if ((args.size() - result_size) / 4 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 4>(csr, args, input_size, src_values, target_values, weight_array,
			                                    result_size, result_writer, context, interrupt, name);
		} else if ((args.size() - result_size) / 2 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 2>(csr, args, input_size, src_values, target_values, weight_array,
			                                    result_size, result_writer, context, interrupt, name);
		} else {
			result_size +=
			    TemplatedBatchBellmanFord<T, 1>(csr, args, input_size, src_values, target_values, weight_array,
			                                    result_size, result_writer, context, interrupt, name);
		}
	}
}

template <typename T>
static void CheapestPathLength(CSR &csr, const CheapestPathLengthFunctionData &info, DataChunk &args,
                               int64_t input_size, Vector &result, const vector<T> &weights, ClientContext &context) {
	// A CSR without a weight of this type for every edge was built with other weights, or with none.
	if (weights.size() != csr.e.size()) {
		throw InvalidInputException("%s: the CSR %d has no %s weight for every edge", CHEAPEST_PATH_LENGTH, info.csr_id,
		                            info.integer_weights ? "BIGINT" : "DOUBLE");
	}
	auto name = info.ErrorName();
	if (info.non_negative_weights) {
		// With a negative cycle no walk is cheapest, and the search would not end.
		CheckNonNegativeWeights(context, weights, name, info.WeightName());
	}
	TemplatedBellmanFord<T>(&csr, args, input_size, result, weights, context, name);
}

static void CheapestPathLengthFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CheapestPathLengthFunctionData>();
	auto &context = state.GetContext();
	int64_t input_size = args.data[1].GetValue(0).GetValue<int64_t>();
	auto duckpgq_state = GetDuckPGQState(context);

	auto &csr = duckpgq_state->GetCompleteCSR(info.csr_id, CHEAPEST_PATH_LENGTH);
	if (info.integer_weights) {
		CheapestPathLength<int64_t>(csr, info, args, input_size, result, csr.w, context);
	} else {
		CheapestPathLength<double>(csr, info, args, input_size, result, csr.w_double, context);
	}
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}
//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterCheapestPathLengthScalarFunction(ExtensionLoader &loader) {
	ScalarFunction untyped({LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	                       LogicalType::ANY, CheapestPathLengthFunction,
	                       CheapestPathLengthFunctionData::CheapestPathLengthBind);
	ScalarFunction typed(
	    {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BOOLEAN},
	    LogicalType::ANY, CheapestPathLengthFunction, CheapestPathLengthFunctionData::CheapestPathLengthTypedBind);
	ScalarFunctionSet set(CHEAPEST_PATH_LENGTH);
	// The search throws for a negative weight, an interrupt or a memory limit.
	for (auto function : {untyped, typed}) {
		function.SetFallible();
		set.AddFunction(function);
	}
	loader.RegisterFunction(set);
}

} // namespace duckdb
