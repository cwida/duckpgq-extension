#include "duckpgq/core/operator/physical_path_finding_operator.hpp"

#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/iterative_length/grouped_iterative_length_event.hpp"
#include "duckpgq/core/operator/iterative_length/iterative_length_state.hpp"
#include "duckpgq/core/operator/iterative_length/source_grouped_iterative_length_state.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//

//! Assembles an output chunk: the pair input's columns followed by the result column. A pair with equal non-NULL
//! endpoints has distance 0 and the path [endpoint] on every route, whether or not the vertex has edges; a
//! kernel reports NULL for it when the vertex is unknown to an index snapshot. Not so when the query asks for at
//! least one edge (answer_self_pairs false): the kernel's answer for such a pair, a cycle or NULL, stands.
static void EmitPathFindingOutput(DataChunk &result, DataChunk &pairs, Vector &results, bool answer_self_pairs) {
	auto count = pairs.size();
	auto pass_through = pairs.ColumnCount() - PhysicalPathFinding::PAIR_PREFIX_COLUMNS;
	D_ASSERT(result.ColumnCount() == pass_through + 1);

	results.Flatten();
	auto &result_validity = FlatVector::ValidityMutable(results);
	{
		auto src_keys = pairs.data[2].Values<int64_t>();
		auto dst_keys = pairs.data[3].Values<int64_t>();
		bool return_paths = results.GetType().id() == LogicalTypeId::LIST;
		for (idx_t row = 0; answer_self_pairs && row < count; row++) {
			if (result_validity.RowIsValid(row)) {
				continue;
			}
			auto src_key = src_keys[row];
			auto dst_key = dst_keys[row];
			if (!src_key.IsValid() || !dst_key.IsValid() || src_key.GetValue() != dst_key.GetValue()) {
				continue;
			}
			result_validity.SetValid(row);
			if (return_paths) {
				auto offset = ListVector::GetListSize(results);
				ListVector::PushBack(results, Value::BIGINT(src_key.GetValue()));
				FlatVector::GetDataMutable<list_entry_t>(results)[row] = list_entry_t(offset, 1);
			} else {
				FlatVector::GetDataMutable<int64_t>(results)[row] = 0;
			}
		}
	}

	for (idx_t i = 0; i < pass_through; i++) {
		result.data[i].Reference(pairs.data[PhysicalPathFinding::PAIR_PREFIX_COLUMNS + i]);
	}
	result.data[pass_through].Reference(results);
	result.SetChildCardinality(count);
}

class PathFindingLocalSourceState : public LocalSourceState {
public:
	//! REACH mode cursor: the slice this thread is emitting, the input row of its group and the vertex position
	idx_t reach_slice = DConstants::INVALID_INDEX;
	idx_t reach_row_idx = 0;
	idx_t reach_vertex_pos = 0;
};

class PathFindingGlobalSourceState : public GlobalSourceState {
public:
	explicit PathFindingGlobalSourceState(idx_t max_threads_p) : max_threads(max_threads_p) {
	}

	idx_t MaxThreads() override {
		return max_threads;
	}

	idx_t max_threads;
};

unique_ptr<GlobalSourceState> PhysicalPathFinding::GetGlobalSourceState(ClientContext &context) const {
	// Every mode's result scan is parallel: reach hands out slices of a group's distance array, the pair modes hand
	// out output chunks (result_scan_idx is claimed with fetch_add)
	idx_t max_threads = std::max<idx_t>(1, TaskScheduler::GetScheduler(context).NumberOfThreads());
	return make_uniq<PathFindingGlobalSourceState>(max_threads);
}

//! Vertices per slice of a group's distance array handed to one GetData call sequence
static constexpr idx_t REACH_SLICE = 1 << 16;

//! REACH output: the threads claim slices (group, vertex range); a slice emits, for every input row of the group
//! and every vertex in the range the source reached, the input row's columns and [vertex, distance]. One output
//! chunk holds rows of one input row, so its pass-through columns are constant references.
static SourceResultType GetReachData(ExecutionContext &context, DataChunk &result, PathFindingGlobalSinkState &pf_sink,
                                     PathFindingLocalSourceState &lstate) {
	auto group_count = pf_sink.source_group_states.size();
	auto v_size = static_cast<idx_t>(pf_sink.vertex_count + 2);
	auto slices_per_group = std::max<idx_t>(1, (v_size + REACH_SLICE - 1) / REACH_SLICE);
	auto total_slices = group_count * slices_per_group;
	auto snapshot = pf_sink.index_snapshot.get();
	auto pass_through = result.ColumnCount() - 1;
	auto &list_vector = result.data[pass_through];
	ListVector::Reserve(list_vector, 2ULL * STANDARD_VECTOR_SIZE);
	auto list_entries = FlatVector::GetDataMutable<list_entry_t>(list_vector);
	auto list_child = FlatVector::GetDataMutable<int64_t>(ListVector::GetChildMutable(list_vector));
	idx_t out = 0;
	DataChunk *chunk_of_output = nullptr;
	idx_t row_of_output = 0;
	while (out < STANDARD_VECTOR_SIZE) {
		if (lstate.reach_slice == DConstants::INVALID_INDEX) {
			auto slice = pf_sink.reach_next_slice.fetch_add(1);
			if (slice >= total_slices) {
				break;
			}
			lstate.reach_slice = slice;
			lstate.reach_row_idx = 0;
			lstate.reach_vertex_pos = (slice % slices_per_group) * REACH_SLICE;
		}
		auto group_idx = lstate.reach_slice / slices_per_group;
		auto range_end = std::min<idx_t>(v_size, ((lstate.reach_slice % slices_per_group) + 1) * REACH_SLICE);
		auto &rows = pf_sink.source_group_rows[group_idx];
		auto &group = *pf_sink.source_group_states[group_idx];
		// The slice covers positions of the group's result: entries of a sparse result, vertices of a dense one
		// (ReachResult); slices past its end are empty
		auto &reached = group.Reached();
		range_end = std::min<idx_t>(range_end, reached.Positions());
		bool slice_done = rows.empty() || reached.count == 0 || lstate.reach_vertex_pos >= range_end;
		if (!slice_done) {
			auto &row = rows[lstate.reach_row_idx];
			if (out > 0 && (row.first != chunk_of_output || row.second != row_of_output)) {
				break; // the chunk is bound to one input row; continue with the next call
			}
			chunk_of_output = row.first;
			row_of_output = row.second;
			auto vertex = lstate.reach_vertex_pos;
			if (reached.IsDense()) {
				// Vertices ascend within the slice: the index route resolves keys with a forward cursor
				auto bytes = reached.distances.data;
				unique_ptr<CSRIndexDictionary::KeyCursor> cursor;
				if (snapshot) {
					cursor = make_uniq<CSRIndexDictionary::KeyCursor>(*snapshot->epoch->dictionary);
				}
				for (; vertex < range_end && out < STANDARD_VECTOR_SIZE; vertex++) {
					auto byte = bytes[vertex];
					if (!byte) {
						continue;
					}
					list_entries[out] = list_entry_t(2 * out, 2);
					list_child[2 * out] = snapshot ? snapshot->KeyOf(vertex, *cursor) : static_cast<int64_t>(vertex);
					list_child[2 * out + 1] = static_cast<int64_t>(byte) - 1;
					out++;
				}
			} else {
				auto &entries = reached.entries;
				for (; vertex < range_end && out < STANDARD_VECTOR_SIZE; vertex++) {
					auto &entry = entries[vertex];
					list_entries[out] = list_entry_t(2 * out, 2);
					list_child[2 * out] = snapshot ? snapshot->KeyOf(entry.vertex) : static_cast<int64_t>(entry.vertex);
					list_child[2 * out + 1] = entry.distance;
					out++;
				}
			}
			lstate.reach_vertex_pos = vertex;
			if (vertex >= range_end) {
				lstate.reach_row_idx++;
				lstate.reach_vertex_pos = (lstate.reach_slice % slices_per_group) * REACH_SLICE;
				slice_done = lstate.reach_row_idx >= rows.size();
			}
		}
		if (slice_done) {
			lstate.reach_slice = DConstants::INVALID_INDEX;
			auto done = pf_sink.reach_slices_done[group_idx]->fetch_add(1) + 1;
			if (done == slices_per_group) {
				group.ReleaseResults();
			}
		}
	}
	if (out == 0) {
		// Rows whose source key is not in the graph: one row each, the source at distance 0 (the pair mode answers
		// a self pair of such a vertex with 0 as well)
		// With min_depth 1 such a source has no row: it has no edge, so no cycle leads back to it
		auto &ungrouped = pf_sink.reach_ungrouped_rows;
		auto begin = pf_sink.reach_next_ungrouped.fetch_add(STANDARD_VECTOR_SIZE);
		if (begin >= ungrouped.size() || pf_sink.min_depth > 0) {
			result.SetChildCardinality(0);
			return SourceResultType::FINISHED;
		}
		auto end = std::min<idx_t>(ungrouped.size(), begin + STANDARD_VECTOR_SIZE);
		for (idx_t idx = begin; idx < end; idx++) {
			auto &row = ungrouped[idx];
			for (idx_t column = 0; column < pass_through; column++) {
				// Row row.second of the pairs to row `out` of the result
				VectorOperations::Copy(row.first->data[PhysicalPathFinding::PAIR_PREFIX_COLUMNS + column],
				                       result.data[column], row.second + 1, row.second, out);
			}
			list_entries[out] = list_entry_t(2 * out, 2);
			// Not NULL: FinalizeSourceGroupedPathFindingPhase lists only rows with a source key
			list_child[2 * out] =
			    row.first->data[PhysicalPathFinding::SOURCE_KEY_COLUMN].Values<int64_t>().GetValueUnsafe(row.second);
			list_child[2 * out + 1] = 0;
			out++;
		}
		ListVector::SetListSize(list_vector, 2 * out);
		result.SetChildCardinality(out);
		return SourceResultType::HAVE_MORE_OUTPUT;
	}
	ListVector::SetListSize(list_vector, 2 * out);
	for (idx_t column = 0; column < pass_through; column++) {
		ConstantVector::Reference(result.data[column], count_t(out),
		                          chunk_of_output->data[PhysicalPathFinding::PAIR_PREFIX_COLUMNS + column],
		                          row_of_output, chunk_of_output->size());
	}
	result.SetChildCardinality(out);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

//! Source-grouped output: the threads claim output chunks; every row's length (or path) is read from the group of
//! its search source. With output order preserved the rows of a chunk map to groups through the per-row group list;
//! otherwise every chunk belongs to one group.
static SourceResultType GetSourceGroupedData(ExecutionContext &context, DataChunk &result,
                                             PathFindingGlobalSinkState &pf_sink) {
	auto scan_idx = pf_sink.result_scan_idx.fetch_add(1);
	if (scan_idx >= pf_sink.source_group_output_refs.size()) {
		return SourceResultType::FINISHED;
	}
	auto output_ref = pf_sink.source_group_output_refs[scan_idx];
	shared_ptr<DataChunk> output_pairs;
	optional_ptr<vector<idx_t>> output_states;
	optional_ptr<SourceGroupedIterativeLengthState> single_source_group;
	if (pf_sink.source_group_preserve_output_order) {
		output_pairs = pf_sink.global_output_batches[output_ref.second];
		output_states = pf_sink.source_group_output_states[output_ref.second];
		D_ASSERT(output_states->size() == output_pairs->size());
	} else {
		single_source_group = pf_sink.source_group_states[output_ref.first].get();
		output_pairs = single_source_group->output_chunks[output_ref.second];
	}

	auto output_size = output_pairs->size();
	bool return_paths = pf_sink.mode == PathFindingOperatorMode::SHORTEST_PATH;
	auto output_results = make_shared_ptr<DataChunk>();
	output_results->Initialize(
	    context.client, {return_paths ? LogicalType::LIST(LogicalType::BIGINT) : LogicalType::BIGINT}, output_size);
	output_results->SetChildCardinality(output_size);
	auto &result_vector = output_results->data[0];
	auto result_data = return_paths ? nullptr : FlatVector::GetDataMutable<int64_t>(result_vector);
	auto list_data = return_paths ? FlatVector::GetDataMutable<list_entry_t>(result_vector) : nullptr;
	auto &result_validity = FlatVector::ValidityMutable(result_vector);
	// Path elements of this chunk, flattened; vertices are keys with an index and row ids otherwise
	vector<int64_t> path_values;
	vector<bool> path_valid;
	auto snapshot = pf_sink.index_snapshot.get();
	auto vertex_value = [snapshot](uint32_t id) -> int64_t {
		return snapshot ? snapshot->KeyOf(id) : static_cast<int64_t>(id);
	};

	// The endpoint the search looked for: the destination, or the source when the search ran from the destinations.
	// A row with a NULL endpoint has no group, so its value is not used
	auto targets = output_pairs->data[pf_sink.search_orientation == PathFindingSearchOrientation::REVERSE ? 0 : 1]
	                   .Values<int64_t>();

	for (idx_t row = 0; row < output_size; row++) {
		auto target = targets.GetValueUnsafe(row);
		optional_ptr<SourceGroupedIterativeLengthState> source_group = single_source_group;
		if (pf_sink.source_group_preserve_output_order) {
			auto group_idx = (*output_states)[row];
			source_group =
			    group_idx == DConstants::INVALID_INDEX ? nullptr : pf_sink.source_group_states[group_idx].get();
		}
		// Rows without a group have a NULL endpoint and no path
		auto distance = source_group ? source_group->Distance(target) : -1;
		if (distance < 0) {
			result_validity.SetInvalid(row);
			if (return_paths) {
				list_data[row] = list_entry_t(path_values.size(), 0);
			} else {
				result_data[row] = -1;
			}
		} else if (return_paths) {
			auto offset = path_values.size();
			source_group->AppendPath(target, vertex_value, path_values, path_valid);
			list_data[row] = list_entry_t(offset, path_values.size() - offset);
		} else {
			result_data[row] = distance;
		}
	}
	if (return_paths) {
		ListVector::Reserve(result_vector, path_values.size());
		ListVector::SetListSize(result_vector, path_values.size());
		auto &child = ListVector::GetChildMutable(result_vector);
		auto child_data = FlatVector::GetDataMutable<int64_t>(child);
		auto &child_validity = FlatVector::ValidityMutable(child);
		for (idx_t i = 0; i < path_values.size(); i++) {
			child_data[i] = path_values[i];
			if (!path_valid[i]) {
				child_validity.SetInvalid(i);
			}
		}
	}

	EmitPathFindingOutput(result, *output_pairs, output_results->data[0], pf_sink.min_depth == 0);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

unique_ptr<LocalSourceState> PhysicalPathFinding::GetLocalSourceState(ExecutionContext &context,
                                                                      GlobalSourceState &gstate) const {
	return make_uniq<PathFindingLocalSourceState>();
}

SourceResultType PhysicalPathFinding::GetDataInternal(ExecutionContext &context, DataChunk &result,
                                                      OperatorSourceInput &input) const {
	auto &pf_sink = sink_state->Cast<PathFindingGlobalSinkState>();
	// If there are no pairs, we're done
	if (pf_sink.global_pairs->Count() == 0) {
		return SourceResultType::FINISHED;
	}
	if (pf_sink.mode == PathFindingOperatorMode::REACH) {
		return GetReachData(context, result, pf_sink, input.local_state.Cast<PathFindingLocalSourceState>());
	}
	if (pf_sink.use_source_grouping) {
		return GetSourceGroupedData(context, result, pf_sink);
	}
	// One batch per output chunk: the results are in the batch's order
	auto scan_idx = pf_sink.result_scan_idx.fetch_add(1);
	if (scan_idx >= pf_sink.bfs_states.size()) {
		return SourceResultType::FINISHED;
	}
	auto current_state = pf_sink.bfs_states[scan_idx];
	D_ASSERT(current_state->batch->output_index == scan_idx);
	current_state->pf_results->SetChildCardinality(current_state->pairs->size());
	EmitPathFindingOutput(result, *current_state->batch->output_pairs, current_state->pf_results->data[0],
	                      pf_sink.min_depth == 0);
	return SourceResultType::HAVE_MORE_OUTPUT;
}
} // namespace duckdb
