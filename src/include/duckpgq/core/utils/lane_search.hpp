//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/lane_search.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/iterative_length_function_data.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq/core/utils/interrupt_checker.hpp"
#include "duckpgq_state.hpp"

#include <bitset>

namespace duckdb {

//! One bit per lane: the searches of a batch that have reached a vertex.
using LaneSet = std::bitset<LANE_LIMIT>;

//! One pass of a multi-lane BFS: [next] gets the vertices that the lanes of [visit] reach over one edge and that they
//! had not seen, and [seen] gets them too. [on_edge](i, offset, n) is called for every edge e[offset] = n from a vertex
//! i that a lane visits, before [next] and [seen] are merged. Returns whether any lane reached a vertex it had not
//! seen.
template <class ON_EDGE>
bool ExpandLanes(int64_t v_size, const int64_t *v, const vector<int64_t> &e, vector<LaneSet> &seen,
                 const vector<LaneSet> &visit, vector<LaneSet> &next, ON_EDGE &&on_edge) {
	for (int64_t i = 0; i < v_size; i++) {
		next[i] = 0;
	}
	for (int64_t i = 0; i < v_size; i++) {
		if (visit[i].none()) {
			continue;
		}
		for (auto offset = v[i]; offset < v[i + 1]; offset++) {
			auto n = e[offset];
			next[n] |= visit[i];
			on_edge(i, offset, n);
		}
	}
	bool change = false;
	for (int64_t i = 0; i < v_size; i++) {
		next[i] &= ~seen[i];
		seen[i] |= next[i];
		change |= next[i].any();
	}
	return change;
}

//! The plain BFS pass.
inline bool ExpandLanes(int64_t v_size, const int64_t *v, const vector<int64_t> &e, vector<LaneSet> &seen,
                        const vector<LaneSet> &visit, vector<LaneSet> &next) {
	return ExpandLanes(v_size, v, e, seen, visit, next, [](int64_t, int64_t, int64_t) {});
}

//! Raises an InvalidInputException when [vertex], an endpoint given to [function_name], is not a vertex below
//! [v_size].
inline void CheckLaneVertex(int64_t vertex, int64_t v_size, const string &function_name) {
	if (vertex < 0 || vertex >= v_size) {
		throw InvalidInputException("%s: vertex %d is not a vertex of the CSR, which has %d vertices", function_name,
		                            vertex, v_size);
	}
}

//! Raises an InvalidInputException when [v_size], the vertex count given to [function_name], is not the vertex count
//! of [csr]: it sizes the lanes and bounds the vertices a pass scans.
inline void CheckLaneVertexCount(const CSR &csr, int32_t csr_id, int64_t v_size, const string &function_name) {
	if (v_size < 0 || static_cast<idx_t>(v_size) != csr.VertexCount()) {
		throw InvalidInputException("%s: the vertex count %d does not match the %d vertices of CSR %d", function_name,
		                            v_size, csr.VertexCount(), csr_id);
	}
}

//! Answers one search per row from [sources] to [destinations], up to LANE_LIMIT rows at once, each on a bit lane. A
//! row with a NULL endpoint is answered with NULL and a row whose endpoints are equal is answered directly; every other
//! row gets a lane. An endpoint that is not a vertex below [v_size] raises an InvalidInputException naming
//! [function_name]. A batch makes passes over the graph until every lane has reached its destination or a pass reaches
//! no new vertex; the lanes left then have no path. SEARCH holds the lanes and writes the results:
//!   void Clear()                                  empties the lanes before a batch
//!   void Start(idx_t lane, int64_t source, int64_t destination)
//!   bool Expand(int64_t pass)                     pass 1, 2, ...; whether a lane reached a vertex it had not seen
//!   bool Reached(idx_t lane, int64_t destination) after a pass
//!   void WriteNull(idx_t row)
//!   void WriteSameVertex(idx_t row, int64_t vertex)
//!   void WriteFound(idx_t row, idx_t lane, int64_t source, int64_t destination, int64_t length)
template <class SEARCH>
void RunLaneSearches(ClientContext &context, SEARCH &search, int64_t v_size, idx_t row_count,
                     const VectorIterator<int64_t> &sources, const VectorIterator<int64_t> &destinations,
                     const string &function_name) {
	InterruptChecker interrupt(context);
	idx_t lane_row[LANE_LIMIT];
	idx_t next_row = 0;
	while (next_row < row_count) {
		search.Clear();
		idx_t active = 0;
		for (idx_t lane = 0; lane < LANE_LIMIT; lane++) {
			lane_row[lane] = DConstants::INVALID_INDEX;
			while (next_row < row_count) {
				auto row = next_row++;
				auto source = sources[row];
				auto destination = destinations[row];
				if (!source.IsValid() || !destination.IsValid()) {
					search.WriteNull(row);
					continue;
				}
				CheckLaneVertex(source.GetValue(), v_size, function_name);
				CheckLaneVertex(destination.GetValue(), v_size, function_name);
				if (source.GetValue() == destination.GetValue()) {
					search.WriteSameVertex(row, source.GetValue());
				} else {
					search.Start(lane, source.GetValue(), destination.GetValue());
					lane_row[lane] = row;
					active++;
					break;
				}
			}
		}

		for (int64_t pass = 1; active > 0; pass++) {
			interrupt.Step(NumericCast<idx_t>(v_size));
			if (!search.Expand(pass)) {
				break;
			}
			for (idx_t lane = 0; lane < LANE_LIMIT; lane++) {
				auto row = lane_row[lane];
				if (row == DConstants::INVALID_INDEX) {
					continue;
				}
				auto destination = destinations[row].GetValue();
				if (search.Reached(lane, destination)) {
					search.WriteFound(row, lane, sources[row].GetValue(), destination, pass);
					lane_row[lane] = DConstants::INVALID_INDEX;
					active--;
				}
			}
		}

		for (idx_t lane = 0; lane < LANE_LIMIT; lane++) {
			if (lane_row[lane] != DConstants::INVALID_INDEX) {
				search.WriteNull(lane_row[lane]);
			}
		}
	}
}

//! A path-finding function (csr_id, v_size, source, destination) on the lanes of SEARCH, which is made from the
//! ClientContext, the CSR, v_size and the result vector. [function_name] names the function in the errors for a
//! missing CSR, a v_size other than the vertex count of the CSR, and an endpoint that is not a vertex.
template <class SEARCH>
void ExecuteLaneSearches(DataChunk &args, ExpressionState &state, Vector &result, const string &function_name) {
	auto &info = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<IterativeLengthFunctionData>();
	auto &context = state.GetContext();
	auto duckpgq_state = GetDuckPGQState(context);
	auto &csr = duckpgq_state->GetCompleteCSR(info.csr_id, function_name);
	auto v_size = args.data[1].GetValue(0).GetValue<int64_t>();
	CheckLaneVertexCount(csr, info.csr_id, v_size, function_name);

	// searches finish out of row order
	result.SetVectorType(VectorType::FLAT_VECTOR);
	SEARCH search(context, csr, v_size, result);
	RunLaneSearches(context, search, v_size, args.size(), args.data[2].Values<int64_t>(),
	                args.data[3].Values<int64_t>(), function_name);
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

} // namespace duckdb
