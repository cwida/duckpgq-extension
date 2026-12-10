#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/cheapest_path_length_function_data.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq_extension.hpp>

#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

template <typename T, int16_t lane_limit>
static int16_t InitialiseBellmanFord(const DataChunk &args, int64_t input_size, const UnifiedVectorFormat &vdata_src,
                                     const int64_t *src_data, const UnifiedVectorFormat &vdata_target,
                                     idx_t result_size, vector<T> &dists) {
	// One flat array of input_size x lane_limit distances: the lanes of vertex v are dists[v * lane_limit, ...).
	dists.assign((idx_t)input_size * lane_limit, std::numeric_limits<T>::max() / 2);

	// The lane of a row is its position inside the batch. Rows with a NULL source or destination get no search, but
	// they must not shift the lanes of the valid rows behind them (the lane used to be counted over valid rows only
	// while the results were read back by row position, so valid rows could receive another row's distances).
	int16_t rows = 0;
	for (idx_t lane = 0; lane < (idx_t)lane_limit && result_size + lane < args.size(); lane++, rows++) {
		auto i = result_size + lane;
		auto src_index = vdata_src.sel->get_index(i);
		auto dst_index = vdata_target.sel->get_index(i);
		if (vdata_src.validity.RowIsValid(src_index) && vdata_target.validity.RowIsValid(dst_index)) {
			dists[(idx_t)src_data[src_index] * lane_limit + lane] = 0;
		}
	}
	return rows;
}

template <typename T>
bool UpdateOneLane(T &n_dist, T v_dist, T weight) {
	T new_dist = v_dist + weight;
	bool better = new_dist < n_dist;
	T min = better ? new_dist : n_dist;
	n_dist = min;
	return better;
}

template <typename T, int16_t lane_limit>
bool UpdateLanes(vector<T> &dists, int64_t v, int64_t n, T weight) {
	const T *v_dists = dists.data() + (idx_t)v * lane_limit;
	T *n_dists = dists.data() + (idx_t)n * lane_limit;
	bool xor_diff = false;
	for (idx_t lane_idx = 0; lane_idx < (idx_t)lane_limit; lane_idx++) {
		xor_diff |= UpdateOneLane<T>(n_dists[lane_idx], v_dists[lane_idx], weight);
	}
	return xor_diff;
}

template <typename T, int16_t lane_limit>
int16_t TemplatedBatchBellmanFord(CSR *csr, DataChunk &args, int64_t input_size, UnifiedVectorFormat &vdata_src,
                                  const int64_t *src_data, const UnifiedVectorFormat &vdata_target,
                                  const int64_t *target_data, const std::vector<T> &weight_array, int16_t result_size,
                                  T *result_data, ValidityMask &result_validity, ClientContext &context) {
	// dists: input_size x lane_limit distances in one flat array
	DuckPGQMemoryReservation memory(context);
	memory.Reserve<T>(input_size * lane_limit);
	vector<T> dists;
	int16_t curr_batch_size =
	    InitialiseBellmanFord<T, lane_limit>(args, input_size, vdata_src, src_data, vdata_target, result_size, dists);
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
		auto src_index = vdata_src.sel->get_index(i);
		auto target_index = vdata_target.sel->get_index(i);
		if (!vdata_src.validity.RowIsValid(src_index) || !vdata_target.validity.RowIsValid(target_index)) {
			continue;
		}
		auto src = src_data[src_index];
		if (!queued[src]) {
			queued[src] = true;
			next.push_back(src);
		}
	}
	while (!next.empty()) {
		std::swap(frontier, next);
		next.clear();
		for (auto v : frontier) {
			queued[v] = false;
			//! Loop through all the n neighbours of v
			for (auto index = (int64_t)csr->v[v]; index < (int64_t)csr->v[v + 1]; index++) {
				auto n = (int64_t)csr->e[index];
				//! Get weight of (v,n)
				if (UpdateLanes<T, lane_limit>(dists, v, n, weight_array[index]) && !queued[n]) {
					queued[n] = true;
					next.push_back(n);
				}
			}
		}
	}
	for (idx_t i = result_size; i < (idx_t)(result_size + curr_batch_size); i++) {
		auto src_index = vdata_src.sel->get_index(i);
		auto target_index = vdata_target.sel->get_index(i);
		if (!vdata_src.validity.RowIsValid(src_index) || !vdata_target.validity.RowIsValid(target_index)) {
			result_validity.SetInvalid(i);
			result_data[i] = 0;
			continue;
		}

		const auto &target_entry = target_data[target_index];
		auto resulting_distance = dists[(idx_t)target_entry * lane_limit + (i - result_size)];

		if (resulting_distance == std::numeric_limits<T>::max() / 2) {
			result_validity.SetInvalid(i);
		} else {
			result_data[i] = resulting_distance;
		}
	}
	dists.clear();
	return curr_batch_size;
}

template <typename T>
void TemplatedBellmanFord(CSR *csr, DataChunk &args, int64_t input_size, Vector &result, UnifiedVectorFormat &vdata_src,
                          const int64_t *src_data, const UnifiedVectorFormat &vdata_target, const int64_t *target_data,
                          const std::vector<T> &weight_array, ClientContext &context) {
	idx_t result_size = 0;
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto result_data = FlatVector::GetDataMutable<T>(result);
	auto &result_validity = FlatVector::ValidityMutable(result);

	while (result_size < args.size()) {
		if ((args.size() - result_size) / 256 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 256>(csr, args, input_size, vdata_src, src_data, vdata_target, target_data,
			                                      weight_array, result_size, result_data, result_validity, context);
		} else if ((args.size() - result_size) / 128 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 128>(csr, args, input_size, vdata_src, src_data, vdata_target, target_data,
			                                      weight_array, result_size, result_data, result_validity, context);
		} else if ((args.size() - result_size) / 64 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 64>(csr, args, input_size, vdata_src, src_data, vdata_target, target_data,
			                                     weight_array, result_size, result_data, result_validity, context);
		} else if ((args.size() - result_size) / 16 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 16>(csr, args, input_size, vdata_src, src_data, vdata_target, target_data,
			                                     weight_array, result_size, result_data, result_validity, context);
		} else if ((args.size() - result_size) / 8 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 8>(csr, args, input_size, vdata_src, src_data, vdata_target, target_data,
			                                    weight_array, result_size, result_data, result_validity, context);
		} else if ((args.size() - result_size) / 4 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 4>(csr, args, input_size, vdata_src, src_data, vdata_target, target_data,
			                                    weight_array, result_size, result_data, result_validity, context);
		} else if ((args.size() - result_size) / 2 >= 1) {
			result_size +=
			    TemplatedBatchBellmanFord<T, 2>(csr, args, input_size, vdata_src, src_data, vdata_target, target_data,
			                                    weight_array, result_size, result_data, result_validity, context);
		} else {
			result_size +=
			    TemplatedBatchBellmanFord<T, 1>(csr, args, input_size, vdata_src, src_data, vdata_target, target_data,
			                                    weight_array, result_size, result_data, result_validity, context);
		}
	}
}

static void CheapestPathLengthFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CheapestPathLengthFunctionData>();
	int64_t input_size = args.data[1].GetValue(0).GetValue<int64_t>();
	auto duckpgq_state = GetDuckPGQState(info.context);

	CSR *csr = duckpgq_state->GetCSR(info.csr_id);
	auto &src = args.data[2];

	UnifiedVectorFormat vdata_src, vdata_target;
	src.ToUnifiedFormat(vdata_src);

	auto src_data = reinterpret_cast<const int64_t *>(vdata_src.data);

	auto &target = args.data[3];
	target.ToUnifiedFormat(vdata_target);
	auto target_data = reinterpret_cast<const int64_t *>(vdata_target.data);
	if (csr->w.empty()) {
		TemplatedBellmanFord<double>(csr, args, input_size, result, vdata_src, src_data, vdata_target, target_data,
		                             csr->w_double, info.context);
	} else {
		TemplatedBellmanFord<int64_t>(csr, args, input_size, result, vdata_src, src_data, vdata_target, target_data,
		                              csr->w, info.context);
	}
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}
//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterCheapestPathLengthScalarFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(ScalarFunction(
	    "cheapest_path_length", {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	    LogicalType::ANY, CheapestPathLengthFunction, CheapestPathLengthFunctionData::CheapestPathLengthBind));
}

} // namespace duckdb
