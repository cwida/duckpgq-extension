#include "duckdb/main/client_data.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/iterative_length_function_data.hpp"

#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

static bool IterativeLengthBidirectional(int64_t v_size, int64_t *V, vector<int64_t> &E,
                                         vector<std::bitset<LANE_LIMIT>> &seen, vector<std::bitset<LANE_LIMIT>> &visit,
                                         vector<std::bitset<LANE_LIMIT>> &next) {
	bool change = false;
	for (auto v = 0; v < v_size; v++) {
		next[v] = 0;
	}
	for (auto v = 0; v < v_size; v++) {
		if (visit[v].any()) {
			for (auto e = V[v]; e < V[v + 1]; e++) {
				auto n = E[e];
				next[n] = next[n] | visit[v];
			}
		}
	}
	for (auto v = 0; v < v_size; v++) {
		next[v] = next[v] & ~seen[v];
		seen[v] = seen[v] | next[v];
		change |= next[v].any();
	}
	return change;
}
static std::bitset<LANE_LIMIT> InterSectFronteers(int64_t v_size, vector<std::bitset<LANE_LIMIT>> &src_seen,
                                                  vector<std::bitset<LANE_LIMIT>> &dst_seen) {
	std::bitset<LANE_LIMIT> result;
	for (auto v = 0; v < v_size; v++) {
		result |= src_seen[v] & dst_seen[v];
	}
	return result;
}

static void IterativeLengthBidirectionalFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<IterativeLengthFunctionData>();

	auto duckpgq_state = GetDuckPGQState(info.context);

	D_ASSERT(duckpgq_state->csr_list[info.csr_id]);
	int64_t v_size = args.data[1].GetValue(0).GetValue<int64_t>();
	int64_t *v = reinterpret_cast<int64_t *>(duckpgq_state->csr_list[info.csr_id]->v);
	vector<int64_t> &e = duckpgq_state->csr_list[info.csr_id]->e;

	// get src and dst vectors for searches
	auto src_values = args.data[2].Values<int64_t>();
	auto dst_values = args.data[3].Values<int64_t>();

	// searches finish out of row order
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto result_writer = FlatVector::ScatterWriter<int64_t>(result);

	// create temp SIMD arrays
	DuckPGQMemoryReservation memory(info.context);
	memory.Reserve<std::bitset<LANE_LIMIT>>(6 * v_size);
	vector<std::bitset<LANE_LIMIT>> src_seen(v_size);
	vector<std::bitset<LANE_LIMIT>> src_visit1(v_size);
	vector<std::bitset<LANE_LIMIT>> src_visit2(v_size);
	vector<std::bitset<LANE_LIMIT>> dst_seen(v_size);
	vector<std::bitset<LANE_LIMIT>> dst_visit1(v_size);
	vector<std::bitset<LANE_LIMIT>> dst_visit2(v_size);

	// maps lane to search number
	int64_t lane_to_num[LANE_LIMIT];
	for (int64_t lane = 0; lane < LANE_LIMIT; lane++) {
		lane_to_num[lane] = -1; // inactive
	}

	InterruptChecker interrupt(state.GetContext());
	int64_t started_searches = 0;
	while (started_searches < args.size()) {
		// empty visit vectors
		for (auto i = 0; i < v_size; i++) {
			src_seen[i] = 0;
			dst_seen[i] = 0;
			src_visit1[i] = 0;
			dst_visit1[i] = 0;
		}

		// add search jobs to free lanes
		uint64_t active = 0;
		for (int64_t lane = 0; lane < LANE_LIMIT; lane++) {
			lane_to_num[lane] = -1;
			while (started_searches < args.size()) {
				int64_t search_num = started_searches++;
				auto src_entry = src_values[search_num];
				auto dst_entry = dst_values[search_num];
				if (!src_entry.IsValid() || !dst_entry.IsValid()) {
					// a NULL source or destination has no path (the destination used to be read as its raw value)
					result_writer.SetInvalid(search_num);
				} else if (src_entry.GetValue() == dst_entry.GetValue()) {
					result_writer[search_num] = 0; // path of length 0 does not require a search
				} else {
					src_visit1[src_entry.GetValue()][lane] = true;
					dst_visit1[dst_entry.GetValue()][lane] = true;
					src_seen[src_entry.GetValue()][lane] = true;
					dst_seen[dst_entry.GetValue()][lane] = true;
					lane_to_num[lane] = search_num; // active lane
					active++;
					break;
				}
			}
		}

		// make passes while a lane is still active
		for (int64_t iter = 0; active; iter++) {
			interrupt.Step(NumericCast<idx_t>(v_size));
			if (!IterativeLengthBidirectional(v_size, v, e, (iter & 1) ? dst_seen : src_seen,
			                                  (iter & 2)   ? (iter & 1) ? dst_visit2 : src_visit2
			                                  : (iter & 1) ? dst_visit1
			                                               : src_visit1,
			                                  (iter & 2)   ? (iter & 1) ? dst_visit1 : src_visit1
			                                  : (iter & 1) ? dst_visit2
			                                               : src_visit2)) {
				break;
			}
			std::bitset<LANE_LIMIT> done = InterSectFronteers(v_size, src_seen, dst_seen);
			// detect lanes that finished
			for (int64_t lane = 0; lane < LANE_LIMIT; lane++) {
				if (done[lane]) {
					int64_t search_num = lane_to_num[lane];
					if (search_num >= 0) {
						result_writer[search_num] = iter + 1; /* found at iter => iter = path length */
						lane_to_num[lane] = -1;               // mark inactive
						active--;
					}
				}
			}
		}
		// no changes anymore: any still active searches have no path
		for (int64_t lane = 0; lane < LANE_LIMIT; lane++) {
			int64_t search_num = lane_to_num[lane];
			if (search_num >= 0) {
				result_writer.SetInvalid(search_num);
				lane_to_num[lane] = -1; // mark inactive
			}
		}
	}
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterIterativeLengthBidirectionalScalarFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(ScalarFunction(
	    "iterativelengthbidirectional",
	    {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT}, LogicalType::BIGINT,
	    IterativeLengthBidirectionalFunction, IterativeLengthFunctionData::IterativeLengthBind));
}

} // namespace duckdb
