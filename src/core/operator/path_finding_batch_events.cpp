#include "duckpgq/core/operator/physical_path_finding_operator.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/bfs_state.hpp"
#include "duckpgq/core/operator/iterative_length/grouped_iterative_length_event.hpp"
#include "duckpgq/core/operator/iterative_length/iterative_length_state.hpp"
#include "duckpgq/core/operator/iterative_length/push_pull_iterative_length_state.hpp"
#include "duckpgq/core/operator/path_finding_csr_build.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/operator/phased_kernel_event.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"

namespace duckdb {

namespace {

shared_ptr<PathFindingBatch> CreatePathFindingBatch(const shared_ptr<DataChunk> &output_pairs, idx_t output_index) {
	return make_shared_ptr<PathFindingBatch>(output_pairs, output_pairs, output_index);
}

shared_ptr<PathFindingBatch> CreatePathFindingBatch(const shared_ptr<DataChunk> &output_pairs,
                                                    const shared_ptr<DataChunk> &search_pairs, idx_t output_index) {
	return make_shared_ptr<PathFindingBatch>(output_pairs, search_pairs, output_index);
}

shared_ptr<DataChunk> CreateReversedSearchPairs(ClientContext &context, DataChunk &output_pairs) {
	auto search_pairs = make_shared_ptr<DataChunk>();
	search_pairs->Initialize(context, output_pairs.GetTypes());
	// The two endpoint columns have one type, so each is copied whole into the place of the other
	VectorOperations::Copy(output_pairs.data[1], search_pairs->data[0], output_pairs.size(), 0, 0);
	VectorOperations::Copy(output_pairs.data[0], search_pairs->data[1], output_pairs.size(), 0, 0);
	search_pairs->SetChildCardinality(output_pairs.size());
	return search_pairs;
}

bool ShouldUseReverseSearch(const PathFindingPairStats &stats, PathFindingOperatorMode mode, ClientContext &context) {
	auto ratio = GetPathFindingReverseOrientationRatio(context);
	if (mode != PathFindingOperatorMode::ITERATIVE_LENGTH || ratio <= 0 || stats.distinct_dst_count == 0) {
		return false;
	}
	return static_cast<double>(stats.distinct_src_count) >=
	       static_cast<double>(ratio) * static_cast<double>(stats.distinct_dst_count);
}

PathFindingSearchOrientation ChooseSearchOrientation(const PathFindingPairStats &stats, PathFindingOperatorMode mode,
                                                     ClientContext &context) {
	if (mode == PathFindingOperatorMode::SHORTEST_PATH || mode == PathFindingOperatorMode::REACH) {
		// Paths are reconstructed from parent pointers in source-to-destination order; reach emits what each
		// source reaches
		return PathFindingSearchOrientation::FORWARD;
	}
	return ShouldUseReverseSearch(stats, mode, context) ? PathFindingSearchOrientation::REVERSE
	                                                    : PathFindingSearchOrientation::FORWARD;
}

//! Only the global CSR input builds reverse partitions; endpoint inputs and cached indexes are forward-only, so a
//! reverse search would have nothing to traverse and the forward orientation is used instead. When the edge set is
//! symmetric the forward partitions are the reverse partitions, and a search from the destination side is allowed
//! (many sources to one destination then costs one traversal instead of one per source).
static bool CanSearchInReverse(const PathFindingGlobalSinkState &gstate) {
	if (gstate.symmetric_edges) {
		return true;
	}
	if (gstate.index_snapshot && !gstate.index_snapshot->reverse_partitions.empty()) {
		return true; // the index stores the reverse side
	}
	return gstate.route == PathFindingInputRoute::GLOBAL_CSR;
}

} // namespace

//! The snapshot overlay that goes with the partitions of the search orientation
const unsafe_vector<shared_ptr<LocalCSR>> &SearchDeltaCSRs(const PathFindingGlobalSinkState &gstate) {
	auto &state = *gstate.local_csr_state;
	return gstate.search_orientation == PathFindingSearchOrientation::REVERSE ? state.reverse_partition_delta_csrs
	                                                                          : state.partition_delta_csrs;
}

const unsafe_vector<shared_ptr<vector<uint64_t>>> &SearchSuppressed(const PathFindingGlobalSinkState &gstate) {
	auto &state = *gstate.local_csr_state;
	return gstate.search_orientation == PathFindingSearchOrientation::REVERSE ? state.reverse_partition_suppressed
	                                                                          : state.partition_suppressed;
}

PathFindingSearchOrientation ChooseSupportedSearchOrientation(const PathFindingGlobalSinkState &gstate,
                                                              ClientContext &context) {
	if (!CanSearchInReverse(gstate) || gstate.mode == PathFindingOperatorMode::SHORTEST_PATH ||
	    gstate.mode == PathFindingOperatorMode::REACH) {
		return PathFindingSearchOrientation::FORWARD;
	}
	return ChooseSearchOrientation(gstate.pair_stats, gstate.mode, context);
}

shared_ptr<PathFindingBatch> CreateOrientedPathFindingBatch(ClientContext &context,
                                                            PathFindingSearchOrientation orientation,
                                                            const shared_ptr<DataChunk> &output_pairs,
                                                            const shared_ptr<DataChunk> &search_pairs,
                                                            idx_t output_index) {
	if (orientation == PathFindingSearchOrientation::REVERSE) {
		return CreatePathFindingBatch(output_pairs, CreateReversedSearchPairs(context, *search_pairs), output_index);
	}
	return CreatePathFindingBatch(output_pairs, search_pairs, output_index);
}

shared_ptr<PathFindingBatch> CreateOrientedPathFindingBatch(ClientContext &context,
                                                            PathFindingSearchOrientation orientation,
                                                            const shared_ptr<DataChunk> &output_pairs,
                                                            idx_t output_index) {
	if (orientation == PathFindingSearchOrientation::REVERSE) {
		return CreatePathFindingBatch(output_pairs, CreateReversedSearchPairs(context, *output_pairs), output_index);
	}
	return CreatePathFindingBatch(output_pairs, output_index);
}

namespace {

shared_ptr<BFSState> CreateBFSStateForMode(const PathFindingGlobalSinkState &gstate,
                                           const shared_ptr<PathFindingBatch> &batch, ClientContext &context) {
	auto &local_csr_state = *gstate.local_csr_state;
	auto num_threads = gstate.num_threads;
	auto vsize = GetPathFindingVSize(gstate);
	switch (gstate.mode) {
	case PathFindingOperatorMode::ITERATIVE_LENGTH:
		throw InternalException("The MS-BFS batches of iterativelength run on the grouped scheduler.");
	case PathFindingOperatorMode::PUSH_PULL_ITERATIVE_LENGTH:
		return make_shared_ptr<PushPullIterativeLengthState>(
		    batch, local_csr_state.partition_csrs, local_csr_state.pull_partition_csrs, num_threads, context, vsize);
	case PathFindingOperatorMode::SHORTEST_PATH:
	case PathFindingOperatorMode::REACH:
		// Both run on the source-grouped kernel only
		throw NotImplementedException("Shortest path and reach run on the source-grouped kernel.");
	}
	throw InternalException("Unhandled path-finding operator mode");
}

shared_ptr<Event> CreateBFSEventForMode(PathFindingGlobalSinkState &gstate, const shared_ptr<PathFindingBatch> &batch,
                                        Pipeline &pipeline, const PhysicalPathFinding *op, ClientContext &context) {
	auto bfs_state = CreateBFSStateForMode(gstate, batch, context);
	bfs_state->delta_csrs = SearchDeltaCSRs(gstate);
	bfs_state->suppressed = SearchSuppressed(gstate);
	bfs_state->max_depth = gstate.max_depth;
	auto bfs_event = bfs_state->CreateBFSEvent(pipeline, op);
	gstate.bfs_states.push_back(std::move(bfs_state));
	return bfs_event;
}

//! The grouped scheduler runs every MS-BFS query of the iterativelength mode; see AppendGroupedKernelEvents for its
//! rule. The push-pull variant runs one event per batch.
bool ShouldUseGroupedIterativeLengthBatches(PathFindingGlobalSinkState &gstate, idx_t batch_count) {
	return batch_count > 0 && gstate.mode == PathFindingOperatorMode::ITERATIVE_LENGTH;
}

} // namespace

//! Worker-group events (GroupedIterativeLengthKernel) over lane-kernel states: the MS-BFS batches of a pair list or
//! the lane waves of a source-grouped query, whose memory and tasks are bounded like the batches' (waves started
//! all at once would each hold a working set and a task per thread). prefix names the strategy keys ("" for batches,
//! "wave_" for waves).
void AppendGroupedKernelEvents(PathFindingGlobalSinkState &gstate, vector<shared_ptr<IterativeLengthState>> states,
                               idx_t partitions, Pipeline &pipeline, const PhysicalPathFinding &op,
                               ClientContext &context, const string &prefix, vector<shared_ptr<Event>> &batch_events) {
	// Grouped scheduling: min(batches, threads) worker groups, each running one batch at a time on a reusable
	// working set; a group's level runs on its share of the threads, each split into one task per task_edges edges
	// of the graph (at most the threads in all), so a large graph pools the tasks of all groups in the executor
	// while a small graph keeps one task per group.
	// max_concurrent_batches > 0 fixes the window, threads_per_batch > 0 the tasks per group.
	auto threads = std::max<idx_t>(1, gstate.num_threads);
	// The working-set cap (a quarter of memory_limit unless set) bounds the live groups: a working set is 96 bytes
	// per vertex
	auto working_set_bytes = static_cast<double>(BFSWorkingSet::BytesFor(GetPathFindingVSize(gstate)));
	auto max_groups =
	    gstate.settings.CappedCount(working_set_bytes, std::max<idx_t>(1, std::min<idx_t>(states.size(), threads)));
	auto configured_groups = GetPathFindingMaxConcurrentBatches(context);
	idx_t window =
	    configured_groups > 0 ? std::min<idx_t>(NumericCast<idx_t>(configured_groups), max_groups) : max_groups;
	auto configured_workers = GetPathFindingThreadsPerBatch(context);
	idx_t fixed_workers = configured_workers > 0 ? NumericCast<idx_t>(configured_workers) : 0;
	auto grouped_batches = make_shared_ptr<GroupedIterativeLengthBatches>(
	    std::move(states), context, GetPathFindingVSize(gstate), threads, partitions, GetPathFindingEdgeCount(gstate),
	    window, fixed_workers, gstate.settings.task_edges);
	auto groups = grouped_batches->Groups();
	RecordStrategy(context, prefix + "scheduling", "grouped");
	RecordStrategy(context, prefix + "groups", std::to_string(groups));
	RecordStrategy(context, prefix + "workers_per_batch", std::to_string(grouped_batches->WorkersPerGroup()));
	RecordStrategy(context, prefix + "task_edges", std::to_string(gstate.settings.task_edges));
	RecordStrategy(context, prefix + "grouped_working_sets_mb",
	               std::to_string(static_cast<idx_t>(static_cast<double>(groups) * working_set_bytes / (1024 * 1024))));
	RecordStrategy(context, prefix + "working_set_cap_mb",
	               std::to_string(static_cast<idx_t>(gstate.settings.working_set_cap / (1024ULL * 1024ULL))));
	if (!grouped_batches->states.empty()) {
		auto &first = *grouped_batches->states.front();
		RecordStrategy(context, prefix + "bitmap_filter", first.bitmap_filter ? "on" : "off");
		RecordStrategy(context, prefix + "sparse_level_divisor", std::to_string(first.sparse_level_divisor));
	}
	for (idx_t group = 0; group < groups; group++) {
		auto kernel = make_shared_ptr<GroupedIterativeLengthKernel>(grouped_batches);
		batch_events.push_back(make_shared_ptr<PhasedKernelEvent>(std::move(kernel), pipeline, op));
	}
}

namespace {

//! Returns the batch events to register, or an empty vector when a single grouped event was inserted directly.
vector<shared_ptr<Event>> CreatePathFindingBatchEvents(PathFindingGlobalSinkState &gstate,
                                                       vector<shared_ptr<PathFindingBatch>> &batches,
                                                       Pipeline &pipeline, const PhysicalPathFinding &op,
                                                       ClientContext &context) {
	vector<shared_ptr<Event>> batch_events;
	RecordStrategy(context, "batches", std::to_string(batches.size()));
	if (!ShouldUseGroupedIterativeLengthBatches(gstate, batches.size())) {
		RecordStrategy(context, "scheduling", "per_batch");
		batch_events.reserve(batches.size());
		for (auto &batch : batches) {
			batch_events.push_back(CreateBFSEventForMode(gstate, batch, pipeline, &op, context));
		}
		return batch_events;
	}

	auto &partition_csrs = gstate.search_orientation == PathFindingSearchOrientation::REVERSE
	                           ? gstate.local_csr_state->reverse_partition_csrs
	                           : gstate.local_csr_state->partition_csrs;
	auto threads = std::max<idx_t>(1, gstate.num_threads);
	vector<shared_ptr<IterativeLengthState>> iterative_states;
	iterative_states.reserve(batches.size());
	for (auto &batch : batches) {
		auto state = make_shared_ptr<IterativeLengthState>(batch, partition_csrs, threads, context,
		                                                   GetPathFindingVSize(gstate), gstate.settings);
		state->delta_csrs = SearchDeltaCSRs(gstate);
		state->suppressed = SearchSuppressed(gstate);
		state->max_depth = gstate.max_depth;
		state->min_depth = gstate.min_depth;
		iterative_states.push_back(state);
		gstate.bfs_states.push_back(state);
	}
	AppendGroupedKernelEvents(gstate, std::move(iterative_states), partition_csrs.size(), pipeline, op, context, "",
	                          batch_events);
	return batch_events;
}

class PathFindingScheduleEvent : public PathFindingBatchSchedulerEvent {
public:
	PathFindingScheduleEvent(vector<shared_ptr<PathFindingBatch>> batches_p, PathFindingGlobalSinkState &gstate_p,
	                         Pipeline &pipeline_p, const PhysicalPathFinding &op_p, ClientContext &context_p)
	    : PathFindingBatchSchedulerEvent(pipeline_p), batches(std::move(batches_p)), gstate(gstate_p), op(op_p),
	      context(context_p) {
	}

	void FinishEvent() override {
		auto batch_events = CreatePathFindingBatchEvents(gstate, batches, *pipeline, op, context);
		if (!batch_events.empty()) {
			ScheduleBatchEvents(std::move(batch_events));
		}
	}

private:
	vector<shared_ptr<PathFindingBatch>> batches;
	PathFindingGlobalSinkState &gstate;
	const PhysicalPathFinding &op;
	ClientContext &context;
};

} // namespace

void ScheduleLocalCSRBuildThenPathFinding(PathFindingGlobalSinkState &gstate,
                                          vector<shared_ptr<PathFindingBatch>> batches, Pipeline &pipeline,
                                          Event &event, const PhysicalPathFinding &op, ClientContext &context) {
	ScheduleLocalCSRBuildThen(gstate, pipeline, event, op, context, [&]() {
		return make_shared_ptr<PathFindingScheduleEvent>(std::move(batches), gstate, pipeline, op, context);
	});
}
} // namespace duckdb
