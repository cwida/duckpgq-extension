#pragma once

#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/iterative_length/iterative_length_state.hpp"
#include "duckpgq/core/operator/physical_path_finding_operator.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include <functional>

namespace duckdb {

inline uint32_t UnpackPartitionedEndpointSource(hash_t endpoint, idx_t radix_bits);

inline hash_t PackPartitionedEndpoint(uint32_t source, idx_t partition_idx, uint16_t local_destination,
                                      idx_t radix_bits) {
	D_ASSERT(radix_bits <= RadixPartitioning::MAX_RADIX_BITS);
	auto source_low_bits = 32 - radix_bits;
	auto source_low_mask = (hash_t(1) << source_low_bits) - 1;
	hash_t result = local_destination;
	result |= (static_cast<hash_t>(source) & source_low_mask) << 16;
	result |= static_cast<hash_t>(partition_idx) << RadixPartitioning::Shift(radix_bits);
	if (radix_bits > 0) {
		result |= static_cast<hash_t>(source >> source_low_bits) << 48;
	}
	D_ASSERT(UnpackPartitionedEndpointSource(result, radix_bits) == source);
	D_ASSERT(RadixPartitioning::ApplyMask(result, radix_bits) == partition_idx);
	return result;
}

inline uint32_t UnpackPartitionedEndpointSource(hash_t endpoint, idx_t radix_bits) {
	auto source_low_bits = 32 - radix_bits;
	auto source_low_mask = (hash_t(1) << source_low_bits) - 1;
	auto source = static_cast<uint32_t>((endpoint >> 16) & source_low_mask);
	if (radix_bits > 0) {
		source |= static_cast<uint32_t>(endpoint >> 48) << source_low_bits;
	}
	return source;
}

//! Vertices of the CSR the kernels index, including the two padding vertices
idx_t GetPathFindingVSize(const PathFindingGlobalSinkState &gstate);
idx_t GetPathFindingEdgeCount(const PathFindingGlobalSinkState &gstate);
void RecordStrategy(ClientContext &context, const string &key, const string &value);
const char *OrientationName(PathFindingSearchOrientation orientation);

//! The snapshot overlay that goes with the partitions of the search orientation
const unsafe_vector<shared_ptr<LocalCSR>> &SearchDeltaCSRs(const PathFindingGlobalSinkState &gstate);
const unsafe_vector<shared_ptr<vector<uint64_t>>> &SearchSuppressed(const PathFindingGlobalSinkState &gstate);
PathFindingSearchOrientation ChooseSupportedSearchOrientation(const PathFindingGlobalSinkState &gstate,
                                                              ClientContext &context);
shared_ptr<PathFindingBatch> CreateOrientedPathFindingBatch(ClientContext &context,
                                                            PathFindingSearchOrientation orientation,
                                                            const shared_ptr<DataChunk> &output_pairs,
                                                            const shared_ptr<DataChunk> &search_pairs,
                                                            idx_t output_index);
shared_ptr<PathFindingBatch> CreateOrientedPathFindingBatch(ClientContext &context,
                                                            PathFindingSearchOrientation orientation,
                                                            const shared_ptr<DataChunk> &output_pairs,
                                                            idx_t output_index);
//! Worker-group events over lane-kernel states (path_finding_batch_events.cpp)
void AppendGroupedKernelEvents(PathFindingGlobalSinkState &gstate, vector<shared_ptr<IterativeLengthState>> states,
                               idx_t partitions, Pipeline &pipeline, const PhysicalPathFinding &op,
                               ClientContext &context, const string &prefix, vector<shared_ptr<Event>> &batch_events);
//! The partitioned CSR, then the scheduler of the batches of a pair list (path_finding_batch_events.cpp)
void ScheduleLocalCSRBuildThenPathFinding(PathFindingGlobalSinkState &gstate,
                                          vector<shared_ptr<PathFindingBatch>> batches, Pipeline &pipeline,
                                          Event &event, const PhysicalPathFinding &op, ClientContext &context);
//! The partitioned CSR, then the scheduler of the searches per source (source_grouped_schedule_event.cpp)
void ScheduleLocalCSRBuildThenSourceGrouped(PathFindingGlobalSinkState &gstate, Pipeline &pipeline, Event &event,
                                            const PhysicalPathFinding &op, ClientContext &context);

//! Sets up the sink state of precounted endpoints once the counts are known (path_finding_sink.cpp)
void InitializePrecountedEndpointState(PathFindingGlobalSinkState &gstate);

//! Finishes once every BFS batch event it depends on has finished. It takes over the parents of the scheduling
//! event, so the pipeline-complete event waits for all batches rather than for the first one only.
class PathFindingBatchesCompleteEvent : public BasePipelineEvent {
public:
	explicit PathFindingBatchesCompleteEvent(Pipeline &pipeline_p) : BasePipelineEvent(pipeline_p) {
	}

	void Schedule() override {
	}

	void FinishEvent() override {
	}
};

//! Base for events whose FinishEvent schedules the BFS batch events. Event::InsertEvent moves the parents of this
//! event into the inserted event, so calling it once per batch would detach every batch after the first from the
//! pipeline-complete event. Instead a single completion event is inserted and made dependent on all batch events.
class PathFindingBatchSchedulerEvent : public BasePipelineEvent {
public:
	explicit PathFindingBatchSchedulerEvent(Pipeline &pipeline_p) : BasePipelineEvent(pipeline_p) {
	}

	void Schedule() override {
	}

protected:
	//! Must be called from FinishEvent: the batch events run after this event, the completion event after them.
	//! `after` replaces the completion event by a further scheduler event (a stage that decides what runs next).
	void ScheduleBatchEvents(vector<shared_ptr<Event>> batch_events, shared_ptr<Event> after = nullptr) {
		shared_ptr<Event> complete_event = std::move(after);
		if (!complete_event) {
			complete_event = make_shared_ptr<PathFindingBatchesCompleteEvent>(*pipeline);
		}
		for (auto &batch_event : batch_events) {
			complete_event->AddDependency(*batch_event);
		}
		InsertEvent(complete_event);
		for (auto &batch_event : batch_events) {
			batch_event->AddDependency(*this);
			executor.AddEvent(std::move(batch_event));
		}
	}
};

//! A scheduler event whose work is given by its creator: a later stage of a schedule that depends on what the
//! events before it counted (the pairs cost rule of SourceGroupedScheduleEvent)
class PathFindingStageEvent : public PathFindingBatchSchedulerEvent {
public:
	PathFindingStageEvent(Pipeline &pipeline_p, std::function<void(PathFindingStageEvent &)> body_p)
	    : PathFindingBatchSchedulerEvent(pipeline_p), body(std::move(body_p)) {
	}

	void FinishEvent() override {
		body(*this);
	}

	void ScheduleNext(vector<shared_ptr<Event>> batch_events, shared_ptr<Event> after = nullptr) {
		ScheduleBatchEvents(std::move(batch_events), std::move(after));
	}

private:
	std::function<void(PathFindingStageEvent &)> body;
};
} // namespace duckdb
