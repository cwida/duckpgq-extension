#include "duckdb/main/client_data.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/iterative_length_function_data.hpp"
#include <duckpgq_extension.hpp>

#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

typedef enum { NO_ARRAY, ARRAY, INTERMEDIATE } msbfs_modes_t;

// Rows with a NULL source or destination get no lane and are answered with NULL by the caller, but they are
// consumed: the returned count is the number of rows scanned, not the number of rows that got a lane. (Counting only
// lane rows stalled the batch loop forever when the remaining rows were all NULL, and made it rescan rows.)
static idx_t InitialiseBfs(idx_t curr_batch, idx_t size, const int64_t *src_data, const SelectionVector *src_sel,
                           const ValidityMask &src_validity, const SelectionVector *dst_sel,
                           const ValidityMask &dst_validity, vector<std::bitset<LANE_LIMIT>> &seen,
                           vector<std::bitset<LANE_LIMIT>> &visit, vector<std::bitset<LANE_LIMIT>> &visit_next,
                           unordered_map<int64_t, pair<int16_t, vector<idx_t>>> &lane_map) {
	int16_t lanes = 0;
	idx_t i = curr_batch;
	for (; i < size && lanes < LANE_LIMIT; i++) {
		auto src_index = src_sel->get_index(i);
		auto dst_index = dst_sel->get_index(i);
		if (!src_validity.RowIsValid(src_index) || !dst_validity.RowIsValid(dst_index)) {
			continue;
		}
		auto src_entry = src_data[src_index];
		auto entry = lane_map.find(src_entry);
		if (entry == lane_map.end()) {
			lane_map[src_entry].first = lanes;
			seen[src_entry][lanes] = true;
			visit[src_entry][lanes] = true;
			lanes++;
		}
		lane_map[src_entry].second.push_back(i);
	}
	return i - curr_batch;
}

static bool BfsWithoutArrayVariant(bool exit_early, CSR *csr, int64_t input_size, vector<std::bitset<LANE_LIMIT>> &seen,
                                   vector<std::bitset<LANE_LIMIT>> &visit, vector<std::bitset<LANE_LIMIT>> &visit_next,
                                   vector<int64_t> &visit_list) {
	for (int64_t i = 0; i < input_size; i++) {
		if (!visit[i].any()) {
			continue;
		}

		for (auto index = (int64_t)csr->v[i]; index < csr->v[i + 1]; index++) {
			auto n = csr->e[index];
			visit_next[n] = visit_next[n] | visit[i];
		}
	}

	for (int64_t i = 0; i < input_size; i++) {
		if (visit_next[i].none()) {
			continue;
		}
		visit_next[i] = visit_next[i] & ~seen[i];
		seen[i] = seen[i] | visit_next[i];
		if (exit_early && visit_next[i].any()) {
			exit_early = false;
		}
		if (visit_next[i].any()) {
			visit_list.push_back(i);
		}
	}
	return exit_early;
}

static bool BfsWithoutArray(bool exit_early, CSR *csr, int64_t input_size, vector<std::bitset<LANE_LIMIT>> &seen,
                            vector<std::bitset<LANE_LIMIT>> &visit, vector<std::bitset<LANE_LIMIT>> &visit_next) {
	for (int64_t i = 0; i < input_size; i++) {
		if (!visit[i].any()) {
			continue;
		}

		for (auto index = (int64_t)csr->v[i]; index < (int64_t)csr->v[i + 1]; index++) {
			auto n = csr->e[index];
			visit_next[n] = visit_next[n] | visit[i];
		}
	}

	for (int64_t i = 0; i < input_size; i++) {
		if (visit_next[i].none()) {
			continue;
		}
		visit_next[i] = visit_next[i] & ~seen[i];
		seen[i] = seen[i] | visit_next[i];
		if (exit_early && visit_next[i].any()) {
			exit_early = false;
		}
	}
	return exit_early;
}

static pair<bool, size_t> BfsTempStateVariant(bool exit_early, CSR *csr, int64_t input_size,
                                              vector<std::bitset<LANE_LIMIT>> &seen,
                                              vector<std::bitset<LANE_LIMIT>> &visit,
                                              vector<std::bitset<LANE_LIMIT>> &visit_next) {
	size_t num_nodes_to_visit = 0;
	for (int64_t i = 0; i < input_size; i++) {
		if (!visit[i].any()) {
			continue;
		}

		for (auto index = (int64_t)csr->v[i]; index < (int64_t)csr->v[i + 1]; index++) {
			auto n = csr->e[index];
			visit_next[n] = visit_next[n] | visit[i];
		}
	}

	for (int64_t i = 0; i < input_size; i++) {
		if (visit_next[i].none()) {
			continue;
		}
		visit_next[i] = visit_next[i] & ~seen[i];
		seen[i] = seen[i] | visit_next[i];
		if (exit_early && visit_next[i].any()) {
			exit_early = false;
		}
		if (visit_next[i].any()) {
			num_nodes_to_visit++;
		}
	}
	return pair<bool, size_t>(exit_early, num_nodes_to_visit);
}

static bool BfsWithArrayVariant(bool exit_early, CSR *csr, vector<std::bitset<LANE_LIMIT>> &seen,
                                vector<std::bitset<LANE_LIMIT>> &visit, vector<std::bitset<LANE_LIMIT>> &visit_next,
                                vector<int64_t> &visit_list) {
	unordered_set<int64_t> neighbours_set;
	for (int64_t i : visit_list) {
		for (auto index = (int64_t)csr->v[i]; index < (int64_t)csr->v[i + 1]; index++) {
			auto n = csr->e[index];
			visit_next[n] = visit_next[n] | visit[i];
			neighbours_set.insert(n);
		}
	}
	visit_list.clear();
	for (int64_t i : neighbours_set) {
		visit_next[i] = visit_next[i] & ~seen[i];
		seen[i] = seen[i] | visit_next[i];
		if (exit_early && visit_next[i].any()) {
			exit_early = false;
		}
		if (visit_next[i].any()) {
			visit_list.push_back(i);
		}
	}
	return exit_early;
}

static int FindMode(int mode, size_t visit_list_len, size_t visit_limit, size_t num_nodes_to_visit) {
	if (mode == 0 && visit_list_len > 0) {
		mode = 1;
	} else if (mode == 1 && visit_list_len > visit_limit) {
		mode = 2;
	} else if (mode == 2 && num_nodes_to_visit < visit_limit) {
		mode = 0;
	}
	return mode;
}

static void ReachabilityFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<IterativeLengthFunctionData>();

	bool is_variant = args.data[1].GetValue(0).GetValue<bool>();
	int64_t input_size = args.data[2].GetValue(0).GetValue<int64_t>();

	auto &src = args.data[3];

	UnifiedVectorFormat vdata_src, vdata_target;
	src.ToUnifiedFormat(vdata_src);

	// The unified format exposes raw bytes; the BIGINT columns must be read as int64_t (indexing the byte pointer
	// read one byte per element and made every comparison depend on neighbouring bytes).
	auto src_data = reinterpret_cast<const int64_t *>(vdata_src.data);

	auto &target = args.data[4];
	target.ToUnifiedFormat(vdata_target);
	auto target_data = reinterpret_cast<const int64_t *>(vdata_target.data);

	idx_t result_size = 0;
	vector<int64_t> visit_list;
	size_t visit_limit = input_size / VISIT_SIZE_DIVISOR;
	size_t num_nodes_to_visit = 0;
	result.SetVectorType(VectorType::FLAT_VECTOR);

	auto result_data = FlatVector::GetDataMutable<bool>(result);
	auto duckpgq_state = GetDuckPGQState(info.context);

	CSR *csr = duckpgq_state->GetCSR(info.csr_id);

	// NULL source or destination: the answer is NULL (these rows get no lane in InitialiseBfs)
	auto &result_validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < args.size(); i++) {
		if (!vdata_src.validity.RowIsValid(vdata_src.sel->get_index(i)) ||
		    !vdata_target.validity.RowIsValid(vdata_target.sel->get_index(i))) {
			result_validity.SetInvalid(i);
			result_data[i] = false;
		}
	}

	// the three lane sets of one batch; a batch frees them before the next allocates its own
	DuckPGQMemoryReservation memory(info.context);
	memory.Reserve<std::bitset<LANE_LIMIT>>(3 * input_size);
	while (result_size < args.size()) {
		vector<std::bitset<LANE_LIMIT>> seen(input_size);
		vector<std::bitset<LANE_LIMIT>> visit(input_size);
		vector<std::bitset<LANE_LIMIT>> visit_next(input_size);

		//! mapping of src_value ->  (bfs_num/lane, vector of indices in src_data)
		unordered_map<int64_t, pair<int16_t, vector<idx_t>>> lane_map;
		auto curr_batch_size =
		    InitialiseBfs(result_size, args.size(), src_data, vdata_src.sel, vdata_src.validity, vdata_target.sel,
		                  vdata_target.validity, seen, visit, visit_next, lane_map);
		int mode = 0;
		bool exit_early = false;
		while (!exit_early) {
			exit_early = true;
			if (is_variant) {
				mode = FindMode(mode, visit_list.size(), visit_limit, num_nodes_to_visit);
				switch (mode) {
				case 1:
					exit_early = BfsWithArrayVariant(exit_early, csr, seen, visit, visit_next, visit_list);
					break;
				case 0:
					exit_early =
					    BfsWithoutArrayVariant(exit_early, csr, input_size, seen, visit, visit_next, visit_list);
					break;
				case 2: {
					auto return_pair = BfsTempStateVariant(exit_early, csr, input_size, seen, visit, visit_next);
					exit_early = return_pair.first;
					num_nodes_to_visit = return_pair.second;
					break;
				}
				default:
					throw Exception(ExceptionType::INTERNAL, "Unknown reachability mode encountered");
				}
			} else {
				exit_early = BfsWithoutArray(exit_early, csr, input_size, seen, visit, visit_next);
			}

			visit = visit_next;
			for (auto i = 0; i < input_size; i++) {
				visit_next[i] = 0;
			}
		}

		for (const auto &iter : lane_map) {
			auto value = iter.first;
			auto bfs_num = iter.second.first;
			auto pos = iter.second.second;
			for (auto index : pos) {
				auto target_index = vdata_target.sel->get_index(index);
				if (seen[target_data[target_index]][bfs_num] && seen[value][bfs_num]) {
					// if(is_bit_set(seen[target_data[index]], bfs_num) &
					// is_bit_set(seen[value], bfs_num) ) {
					result_data[index] = true;
				} else {
					result_data[index] = false;
				}
			}
		}
		result_size = result_size + curr_batch_size;
	}
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterReachabilityScalarFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(ScalarFunction(
	    "reachability",
	    {LogicalType::INTEGER, LogicalType::BOOLEAN, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	    LogicalType::BOOLEAN, ReachabilityFunction, IterativeLengthFunctionData::IterativeLengthBind));
}

} // namespace duckdb
