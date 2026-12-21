#include "duckpgq/core/operator/physical_path_finding_operator.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/hyperloglog.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/iterative_length/grouped_iterative_length_event.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq/core/utils/parallel_for.hpp"
#include "duckpgq_state.hpp"
#include <mutex>
#include <numeric>
#include <unordered_map>

namespace duckdb {

namespace {

void MarkTransientGlobalCSRForDeletion(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	if (gstate.route == PathFindingInputRoute::GLOBAL_CSR) {
		auto duckpgq_state = GetDuckPGQState(context);
		lock_guard<mutex> csr_delete_lock(duckpgq_state->csr_lock);
		duckpgq_state->csr_to_delete.insert(NumericCast<int32_t>(gstate.csr_id));
	}
}

//! The tail of every Finalize phase that scheduled this child's work: the next Finalize call handles the next
//! child, and a global CSR built for this query alone goes with the query
SinkFinalizeType FinishPathFindingChild(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	++gstate.child;
	MarkTransientGlobalCSRForDeletion(gstate, context);
	return SinkFinalizeType::READY;
}

//! Maps the pair keys of an index-backed query to the epoch's dense vertex ids in place; unknown keys become NULL
//! (unreachable). The hidden pair columns are never returned to the user, so overwriting them is safe.
void TranslatePairKeysInPlace(const CSRIndexSnapshot &snapshot, DataChunk &pairs) {
	for (idx_t column_idx = 0; column_idx < 2; column_idx++) {
		auto &column = pairs.data[column_idx];
		column.Flatten();
		auto values = FlatVector::GetDataMutable<int64_t>(column);
		auto &validity = FlatVector::ValidityMutable(column);
		for (idx_t row = 0; row < pairs.size(); row++) {
			if (!validity.RowIsValid(row)) {
				continue;
			}
			auto id = snapshot.Lookup(values[row]);
			if (id == DConstants::INVALID_INDEX) {
				validity.SetInvalid(row);
			} else {
				values[row] = NumericCast<int64_t>(id);
			}
		}
	}
}

void AccumulatePairStats(DataChunk &chunk, PathFindingPairStats &stats, HyperLogLog &distinct_srcs,
                         HyperLogLog &distinct_dsts) {
	auto src_values = chunk.data[0].Values<int64_t>();
	auto dst_values = chunk.data[1].Values<int64_t>();

	for (idx_t row = 0; row < chunk.size(); row++) {
		auto src_entry = src_values[row];
		auto dst_entry = dst_values[row];
		stats.pair_count++;
		if (!src_entry.IsValid() || !dst_entry.IsValid()) {
			stats.null_pair_count++;
			continue;
		}
		auto src = src_entry.GetValue();
		auto dst = dst_entry.GetValue();
		if (!stats.src_value_initialized) {
			stats.src_value_initialized = true;
			stats.single_src = src;
		} else if (stats.single_src != src) {
			stats.all_src_equal = false;
		}
		if (!stats.dst_value_initialized) {
			stats.dst_value_initialized = true;
			stats.single_dst = dst;
		} else if (stats.single_dst != dst) {
			stats.all_dst_equal = false;
		}
		distinct_srcs.InsertElement(Hash(src));
		distinct_dsts.InsertElement(Hash(dst));
		if (src == dst) {
			stats.self_pair_count++;
		}
	}
}

//! Merges the statistics of a pair subset into `into`
void MergePairStats(PathFindingPairStats &into, const PathFindingPairStats &other) {
	into.pair_count += other.pair_count;
	into.null_pair_count += other.null_pair_count;
	into.self_pair_count += other.self_pair_count;
	if (other.src_value_initialized) {
		if (!into.src_value_initialized) {
			into.src_value_initialized = true;
			into.single_src = other.single_src;
			into.all_src_equal = other.all_src_equal;
		} else {
			into.all_src_equal = into.all_src_equal && other.all_src_equal && into.single_src == other.single_src;
		}
	}
	if (other.dst_value_initialized) {
		if (!into.dst_value_initialized) {
			into.dst_value_initialized = true;
			into.single_dst = other.single_dst;
			into.all_dst_equal = other.all_dst_equal;
		} else {
			into.all_dst_equal = into.all_dst_equal && other.all_dst_equal && into.single_dst == other.single_dst;
		}
	}
}

void FinalizePairStats(PathFindingGlobalSinkState &gstate, PathFindingPairStats stats, const HyperLogLog &distinct_srcs,
                       const HyperLogLog &distinct_dsts) {
	stats.distinct_src_count = distinct_srcs.Count();
	stats.distinct_dst_count = distinct_dsts.Count();
	gstate.pair_stats = stats;
}

bool ShouldUseSourceGroupedIterativeLength(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	if (gstate.mode == PathFindingOperatorMode::SHORTEST_PATH || gstate.mode == PathFindingOperatorMode::REACH) {
		// Paths need parent pointers per vertex, which only the per-source kernel keeps; reach emits what each
		// source group reaches (per-source searches, or lane waves beyond the few-sources limit)
		return true;
	}
	auto ratio = GetPathFindingSourceGroupRatio(context);
	// Pairs with a NULL endpoint (a key absent from the graph) are answered NULL without joining a group
	if (gstate.mode != PathFindingOperatorMode::ITERATIVE_LENGTH || ratio <= 0) {
		return false;
	}
	auto distinct_search_sources = gstate.search_orientation == PathFindingSearchOrientation::REVERSE
	                                   ? gstate.pair_stats.distinct_dst_count
	                                   : gstate.pair_stats.distinct_src_count;
	if (distinct_search_sources == 0) {
		return false;
	}
	// Lengths always group by source: a few sources run the per-source frontier kernel, more run as MS-BFS
	// waves of one lane per source with its destination list (SourceGroupedScheduleEvent). A pair whose source is
	// unique is a lane with one destination, the same per-level work as a batch of one lane per pair. Those
	// batches remain behind source_group_ratio <= 0 and for the push-pull variant.
	return true;
}

bool TryGetExactSingleSearchSource(const PathFindingGlobalSinkState &gstate, int64_t &source) {
	if (gstate.pair_stats.pair_count == 0 || gstate.pair_stats.null_pair_count != 0) {
		return false;
	}
	if (gstate.search_orientation == PathFindingSearchOrientation::REVERSE) {
		if (!gstate.pair_stats.dst_value_initialized || !gstate.pair_stats.all_dst_equal) {
			return false;
		}
		source = gstate.pair_stats.single_dst;
		return true;
	}
	if (!gstate.pair_stats.src_value_initialized || !gstate.pair_stats.all_src_equal) {
		return false;
	}
	source = gstate.pair_stats.single_src;
	return true;
}

struct SourceGroupBuildState {
	int64_t source;
	idx_t row_count = 0;
};

//! single_source: the source every pair searches from, when TryGetExactSingleSearchSource found one. It is the
//! value of the pair column, so it may lie outside the graph (negative, or past the last vertex): such a source
//! reaches nothing.
SinkFinalizeType FinalizeSourceGroupedPathFindingPhase(PathFindingGlobalSinkState &gstate, Pipeline &pipeline,
                                                       Event &event, const PhysicalPathFinding &op,
                                                       ClientContext &context,
                                                       optional_ptr<const int64_t> single_source) {
	RecordStrategy(context, "scheduling", "source_grouped");
	if (single_source) {
		gstate.source_group_sources.push_back(*single_source);
		gstate.source_group_row_counts.push_back(gstate.pair_stats.pair_count);
		gstate.source_group_output_chunks.push_back(std::move(gstate.global_output_batches));
		gstate.use_source_grouping = true;
		ScheduleLocalCSRBuildThenSourceGrouped(gstate, pipeline, event, op, context);
		return FinishPathFindingChild(gstate, context);
	}

	std::unordered_map<int64_t, idx_t> source_to_group;
	vector<SourceGroupBuildState> groups;
	bool reach = gstate.mode == PathFindingOperatorMode::REACH;
	// Every pair is assigned to the group of its source here, on one thread
	InterruptChecker interrupt(context);

	for (auto &chunk : gstate.global_output_batches) {
		interrupt.Step(chunk->size());
		vector<idx_t> output_states;
		output_states.reserve(chunk->size());
		auto src_values = chunk->data[0].Values<int64_t>();
		auto dst_values = chunk->data[1].Values<int64_t>();
		// The source as the query gave it (column 0 is its vertex id, NULL also for a key the index does not know)
		VectorValidityIterator source_keys(chunk->data[PhysicalPathFinding::SOURCE_KEY_COLUMN]);

		for (idx_t row = 0; row < chunk->size(); row++) {
			auto src_entry = src_values[row];
			auto dst_entry = dst_values[row];
			if (!src_entry.IsValid() || !dst_entry.IsValid()) {
				// No group searches this row; the scatter emits NULL for it. Reach: a source whose key the index
				// does not know reaches only itself; a source whose key is NULL has no row, as a pair of it with
				// itself has none in pair mode
				output_states.push_back(DConstants::INVALID_INDEX);
				if (reach && source_keys.IsValid(row)) {
					gstate.reach_ungrouped_rows.emplace_back(chunk.get(), row);
				}
				continue;
			}
			auto source = gstate.search_orientation == PathFindingSearchOrientation::REVERSE ? dst_entry.GetValue()
			                                                                                 : src_entry.GetValue();
			auto entry = source_to_group.find(source);
			if (entry == source_to_group.end()) {
				auto group_idx = groups.size();
				source_to_group.emplace(source, group_idx);
				SourceGroupBuildState group;
				group.source = source;
				groups.push_back(group);
				entry = source_to_group.find(source);
			}
			groups[entry->second].row_count++;
			if (reach) {
				gstate.source_group_rows.resize(groups.size());
				gstate.source_group_rows[entry->second].emplace_back(chunk.get(), row);
			}
			output_states.push_back(entry->second);
		}
		gstate.source_group_output_states.push_back(std::move(output_states));
	}

	// The waves take the groups 256 at a time. Ordered by the id of their source, the sources of a wave are
	// neighbours in the id space: where the ids follow the graph's structure their searches cover the same vertices
	// and a level has fewer vertices with an active lane; where they do not, the order of the groups is free. The
	// pairs' order of first appearance remains behind the switch sort_source_groups.
	bool sort_groups = GetPathFindingSortSourceGroups(context) && groups.size() > 1;
	RecordStrategy(context, "source_group_order", sort_groups ? "source_id" : "arrival");
	if (sort_groups && !std::is_sorted(groups.begin(), groups.end(),
	                                   [](const SourceGroupBuildState &left, const SourceGroupBuildState &right) {
		                                   return left.source < right.source;
	                                   })) {
		// Only the order of the waves: the groups keep their numbers (the order of first appearance), so the
		// rows of the input still meet their groups in memory order when the destinations are registered and
		// when the results are read
		auto &order = gstate.source_group_wave_order;
		order.resize(groups.size());
		std::iota(order.begin(), order.end(), idx_t(0));
		std::sort(order.begin(), order.end(),
		          [&](idx_t left, idx_t right) { return groups[left].source < groups[right].source; });
	}

	for (auto &group : groups) {
		gstate.source_group_sources.push_back(group.source);
		gstate.source_group_row_counts.push_back(group.row_count);
		gstate.source_group_output_chunks.emplace_back();
	}

	gstate.source_group_preserve_output_order = true;
	gstate.use_source_grouping = true;
	ScheduleLocalCSRBuildThenSourceGrouped(gstate, pipeline, event, op, context);
	return FinishPathFindingChild(gstate, context);
}

SinkFinalizeType FinalizeCSRIdPhase(PathFindingGlobalSinkState &gstate) {
	++gstate.child;
	return SinkFinalizeType::READY;
}

SinkFinalizeType FinalizeEndpointPairPhase(PathFindingGlobalSinkState &gstate) {
	// The pairs are analysed once the edges are in (FinalizePathFindingPhase); endpoint inputs are forward-only,
	// so nothing about the pairs has to be known before the CSR build
	gstate.search_orientation = PathFindingSearchOrientation::FORWARD;
	++gstate.child;
	return SinkFinalizeType::READY;
}

SinkFinalizeType FinalizePathFindingPhase(PathFindingGlobalSinkState &gstate, Pipeline &pipeline, Event &event,
                                          const PhysicalPathFinding &op, ClientContext &context) {
	if (gstate.global_pairs->Count() == 0) {
		return SinkFinalizeType::READY;
	}

	// The pairs are materialised into the output chunks by several threads sharing one scan (the order of the
	// chunks is free), each translating keys and accumulating statistics for its chunks; the statistics are
	// merged below. The chunks remain live until BFS finishes and cannot reference the scan state's buffer
	// handles: under memory pressure, a zero-copy scan can evict or reuse an earlier chunk's backing block,
	// silently corrupting the retained source/destination pairs.
	auto pair_types = gstate.global_pairs->Types();
	idx_t thread_count = std::max<idx_t>(1, std::min<idx_t>(gstate.num_threads, gstate.global_pairs->ChunkCount()));
	vector<vector<shared_ptr<DataChunk>>> thread_batches(thread_count);
	vector<PathFindingPairStats> thread_stats(thread_count);
	vector<HyperLogLog> thread_distinct_srcs(thread_count);
	vector<HyperLogLog> thread_distinct_dsts(thread_count);
	ColumnDataParallelScanState parallel_scan;
	gstate.global_pairs->InitializeScan(parallel_scan, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
	ParallelFor(context, thread_count, thread_count, [&](idx_t thread_idx, idx_t, idx_t) {
		ColumnDataLocalScanState local_scan;
		while (true) {
			auto current_chunk = make_shared_ptr<DataChunk>();
			current_chunk->Initialize(context, pair_types);
			if (!gstate.global_pairs->Scan(parallel_scan, local_scan, *current_chunk)) {
				break;
			}
			if (gstate.index_snapshot) {
				TranslatePairKeysInPlace(*gstate.index_snapshot, *current_chunk);
			}
			AccumulatePairStats(*current_chunk, thread_stats[thread_idx], thread_distinct_srcs[thread_idx],
			                    thread_distinct_dsts[thread_idx]);
			thread_batches[thread_idx].push_back(std::move(current_chunk));
		}
	});
	PathFindingPairStats pair_stats;
	HyperLogLog distinct_srcs;
	HyperLogLog distinct_dsts;
	for (idx_t thread_idx = 0; thread_idx < thread_count; thread_idx++) {
		MergePairStats(pair_stats, thread_stats[thread_idx]);
		distinct_srcs.Merge(thread_distinct_srcs[thread_idx]);
		distinct_dsts.Merge(thread_distinct_dsts[thread_idx]);
		for (auto &chunk : thread_batches[thread_idx]) {
			gstate.global_output_batches.push_back(std::move(chunk));
		}
	}
	FinalizePairStats(gstate, pair_stats, distinct_srcs, distinct_dsts);
	gstate.search_orientation = ChooseSupportedSearchOrientation(gstate, context);
	RecordStrategy(context, "mode", PathFindingModeName(gstate.mode));
	RecordStrategy(context, "pairs", std::to_string(gstate.pair_stats.pair_count));
	RecordStrategy(context, "distinct_src", std::to_string(gstate.pair_stats.distinct_src_count));
	RecordStrategy(context, "distinct_dst", std::to_string(gstate.pair_stats.distinct_dst_count));
	RecordStrategy(context, "orientation", OrientationName(gstate.search_orientation));
	bool source_grouped = ShouldUseSourceGroupedIterativeLength(gstate, context);
	int64_t single_source_value;
	optional_ptr<const int64_t> single_source;
	if (TryGetExactSingleSearchSource(gstate, single_source_value)) {
		single_source = &single_source_value;
	}
	// Every pair from one source (single_source): the pairs are the group's destination list as they are, no rescan
	if (source_grouped) {
		return FinalizeSourceGroupedPathFindingPhase(gstate, pipeline, event, op, context, single_source);
	}

	vector<shared_ptr<PathFindingBatch>> oriented_batches;
	oriented_batches.reserve(gstate.global_output_batches.size());
	for (auto &output_batch : gstate.global_output_batches) {
		oriented_batches.push_back(CreateOrientedPathFindingBatch(context, gstate.search_orientation, output_batch,
		                                                          gstate.next_batch_index++));
	}
	ScheduleLocalCSRBuildThenPathFinding(gstate, std::move(oriented_batches), pipeline, event, op, context);
	return FinishPathFindingChild(gstate, context);
}

} // namespace

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//

static SinkFinalizeType FinalizePrecountedEndpointCounts(PathFindingGlobalSinkState &gstate) {
	InitializePrecountedEndpointState(gstate);
	if (gstate.counted_endpoint_count != gstate.expected_edge_count) {
		throw ConstraintException("Endpoint count scan expected %llu graph edges but received %llu",
		                          gstate.expected_edge_count, gstate.counted_endpoint_count);
	}

	for (auto &partition_ptr : gstate.endpoint_partition_csrs) {
		auto &partition = *partition_ptr;
		uint64_t running_sum = 0;
		idx_t sparse_row_count = 0;
		for (idx_t source = 0; source < partition.v_array_size; source++) {
			auto count = partition.v[source].load(std::memory_order_relaxed);
			partition.v[source].store(NumericCast<uint32_t>(running_sum), std::memory_order_relaxed);
			running_sum += count;
			sparse_row_count += count > 0;
		}
		partition.expected_sparse_row_count = sparse_row_count;
		partition.e.resize(NumericCast<idx_t>(running_sum));
		partition.initialized_e = true;
	}
	gstate.endpoint_counts_finalized = true;
	++gstate.child;
	return SinkFinalizeType::READY;
}

static void FinalizePartitionedEndpointInput(PathFindingGlobalSinkState &gstate) {
	if (gstate.counted_endpoint_count > gstate.expected_edge_count) {
		throw ConstraintException("Partitioned endpoint input expected at most %llu graph edges but received %llu; "
		                          "check vertex uniqueness",
		                          gstate.expected_edge_count, gstate.counted_endpoint_count);
	}
	auto &endpoint_partitions = gstate.endpoint_partition_data->GetPartitions();
	if (endpoint_partitions.size() < gstate.endpoint_logical_partition_count) {
		throw InternalException("Radix endpoint input has fewer buckets than logical CSR partitions");
	}
	gstate.endpoint_partition_csrs.clear();
	gstate.endpoint_partition_csrs.resize(gstate.endpoint_logical_partition_count);
	gstate.endpoint_partition_build_order.resize(gstate.endpoint_logical_partition_count);
	std::iota(gstate.endpoint_partition_build_order.begin(), gstate.endpoint_partition_build_order.end(), 0);
	std::stable_sort(gstate.endpoint_partition_build_order.begin(), gstate.endpoint_partition_build_order.end(),
	                 [&](idx_t left, idx_t right) {
		                 auto left_count = endpoint_partitions[left] ? endpoint_partitions[left]->Count() : 0;
		                 auto right_count = endpoint_partitions[right] ? endpoint_partitions[right]->Count() : 0;
		                 return left_count > right_count;
	                 });
	gstate.next_endpoint_partition.store(0, std::memory_order_relaxed);
	gstate.endpoint_count = gstate.counted_endpoint_count;
}

static void FinalizePrecountedEndpointRows(PathFindingGlobalSinkState &gstate) {
	for (auto &partition : gstate.endpoint_partition_csrs) {
		partition->FinalizeSparseRows();
	}
}

SinkFinalizeType PhysicalPathFinding::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                               OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<PathFindingGlobalSinkState>();
	switch (gstate.route) {
	case PathFindingInputRoute::CSR_INDEX:
		return FinalizePathFindingPhase(gstate, pipeline, event, *this, context);
	case PathFindingInputRoute::GLOBAL_CSR:
		if (gstate.csr == nullptr) {
			throw InternalException("CSR not initialized");
		}
		if (gstate.child == 0) {
			return FinalizeCSRIdPhase(gstate);
		}
		return FinalizePathFindingPhase(gstate, pipeline, event, *this, context);
	case PathFindingInputRoute::BUFFERED_ENDPOINTS:
		if (gstate.child == 0) {
			return FinalizeEndpointPairPhase(gstate);
		}
		FinalizePartitionedEndpointInput(gstate);
		return FinalizePathFindingPhase(gstate, pipeline, event, *this, context);
	case PathFindingInputRoute::PRECOUNTED_ENDPOINTS:
		if (gstate.child == 0) {
			return FinalizeEndpointPairPhase(gstate);
		}
		if (gstate.child == 1) {
			return FinalizePrecountedEndpointCounts(gstate);
		}
		if (gstate.endpoint_count != gstate.expected_edge_count) {
			throw ConstraintException("Pre-counted endpoint fill expected %llu graph edges but received %llu; check "
			                          "vertex uniqueness and references",
			                          gstate.expected_edge_count, gstate.endpoint_count);
		}
		FinalizePrecountedEndpointRows(gstate);
		return FinalizePathFindingPhase(gstate, pipeline, event, *this, context);
	}
	throw InternalException("Unhandled path-finding input route");
}
} // namespace duckdb
