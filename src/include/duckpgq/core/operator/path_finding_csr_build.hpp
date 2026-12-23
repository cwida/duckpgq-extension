#pragma once

#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/local_csr/local_csr_event.hpp"
#include "duckpgq/core/operator/partitioned_csr_geometry.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/operator/phased_kernel_event.hpp"
#include "duckpgq/core/operator/physical_path_finding_operator.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"

namespace duckdb {

void ConfigureLocalCSRStateForMode(LocalCSRState &local_csr_state, PathFindingOperatorMode mode);
//! Uses the CSR index snapshot when the query has one; otherwise the CSR is built for this query
bool TryLoadPartitionedCSR(PathFindingGlobalSinkState &gstate, LocalCSRState &local_csr_state, ClientContext &context);
//! Builds the CSR of one partition from its buffered endpoints; returns the number of edges
idx_t BuildCSRFromEndpointPartition(PathFindingGlobalSinkState &gstate, idx_t partition_idx,
                                    InterruptChecker &interrupt);

class PartitionedEndpointBuildTask : public ExecutorTask {
public:
	PartitionedEndpointBuildTask(shared_ptr<Event> event_p, ClientContext &context,
	                             PathFindingGlobalSinkState &gstate_p, const PhysicalPathFinding &op_p)
	    : ExecutorTask(context, std::move(event_p), op_p), gstate(gstate_p) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		idx_t built_count = 0;
		InterruptChecker interrupt(executor.context);
		interrupt.Check();
		while (true) {
			auto build_order_idx = gstate.next_endpoint_partition.fetch_add(1, std::memory_order_relaxed);
			if (build_order_idx >= gstate.endpoint_partition_build_order.size()) {
				break;
			}
			auto partition_idx = gstate.endpoint_partition_build_order[build_order_idx];
			built_count += BuildCSRFromEndpointPartition(gstate, partition_idx, interrupt);
		}
		gstate.built_endpoint_count.fetch_add(built_count, std::memory_order_relaxed);
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

private:
	PathFindingGlobalSinkState &gstate;
};

class PartitionedEndpointBuildEvent : public BasePipelineEvent {
public:
	PartitionedEndpointBuildEvent(PathFindingGlobalSinkState &gstate_p, Pipeline &pipeline_p,
	                              const PhysicalPathFinding &op_p, ClientContext &context_p)
	    : BasePipelineEvent(pipeline_p), gstate(gstate_p), op(op_p), context(context_p) {
	}

	void Schedule() override {
		if (!gstate.endpoint_partition_data) {
			throw InternalException("Partitioned endpoint build has no DuckDB partitioned collection");
		}
		vector<shared_ptr<Task>> tasks;
		auto task_count =
		    std::min<idx_t>(std::max<idx_t>(1, gstate.num_threads), gstate.endpoint_partition_csrs.size());
		for (idx_t task_idx = 0; task_idx < task_count; task_idx++) {
			tasks.push_back(make_uniq<PartitionedEndpointBuildTask>(shared_from_this(), context, gstate, op));
		}
		SetTasks(std::move(tasks));
	}

	void FinishEvent() override {
		auto built_count = gstate.built_endpoint_count.load(std::memory_order_relaxed);
		// Edge rows with NULL keys or without a matching vertex are dropped by the endpoint join; more rows than the
		// edge table has means a vertex key is not unique
		if (built_count > gstate.expected_edge_count) {
			throw ConstraintException("Partitioned endpoint build expected at most %llu graph edges but received %llu; "
			                          "check vertex uniqueness",
			                          gstate.expected_edge_count, built_count);
		}
		gstate.endpoint_count = built_count;
		for (auto &partition : gstate.endpoint_partition_csrs) {
			if (!partition) {
				throw InternalException("Partitioned endpoint build did not create all CSR partitions");
			}
		}
		gstate.local_csr_state->partition_csrs = gstate.endpoint_partition_csrs;
		if (gstate.symmetric_edges) {
			gstate.local_csr_state->reverse_partition_csrs = gstate.local_csr_state->partition_csrs;
		}
		gstate.endpoint_partition_data.reset();
	}

private:
	PathFindingGlobalSinkState &gstate;
	const PhysicalPathFinding &op;
	ClientContext &context;
};

//! Schedules the partitioned CSR the searches traverse, then the event `make_next` creates (the scheduler of the
//! searches). An index snapshot serves the partitions without a build; otherwise they are built from the global CSR
//! (LocalCSRBuildKernel), from buffered endpoints (PartitionedEndpointBuildEvent) or were built during the sink.
template <class MAKE_NEXT>
void ScheduleLocalCSRBuildThen(PathFindingGlobalSinkState &gstate, Pipeline &pipeline, Event &event,
                               const PhysicalPathFinding &op, ClientContext &context, MAKE_NEXT &&make_next) {
	auto route = gstate.route;
	bool endpoint_input =
	    route == PathFindingInputRoute::BUFFERED_ENDPOINTS || route == PathFindingInputRoute::PRECOUNTED_ENDPOINTS;
	if (gstate.search_orientation == PathFindingSearchOrientation::REVERSE && !gstate.symmetric_edges &&
	    endpoint_input) {
		throw NotImplementedException(
		    "Reverse search requires a reverse PartitionCSR; endpoint inputs build only the forward orientation");
	}
	if (route == PathFindingInputRoute::CSR_INDEX && gstate.endpoint_partition_width == 0) {
		gstate.endpoint_partition_width =
		    GetBufferedPartitionedCSRWidth(gstate.vertex_count, gstate.num_threads, context);
	}
	shared_ptr<LocalCSRState> local_csr_state;
	if (route == PathFindingInputRoute::GLOBAL_CSR) {
		local_csr_state = make_shared_ptr<LocalCSRState>(context, gstate.csr, gstate.num_threads);
	} else {
		unsafe_vector<unsafe_vector<LocalCSRBuildPartition>> empty_buffers;
		local_csr_state = make_shared_ptr<LocalCSRState>(context, std::move(empty_buffers), gstate.vertex_count,
		                                                 GetPathFindingEdgeCount(gstate),
		                                                 gstate.endpoint_partition_width, gstate.num_threads);
		local_csr_state->partition_csrs = gstate.endpoint_partition_csrs;
		if (gstate.symmetric_edges) {
			local_csr_state->reverse_partition_csrs = local_csr_state->partition_csrs;
		}
	}
	ConfigureLocalCSRStateForMode(*local_csr_state, gstate.mode);
	if (gstate.search_orientation == PathFindingSearchOrientation::REVERSE) {
		local_csr_state->build_forward_csr = false;
		local_csr_state->build_reverse_csr = true;
	}
	gstate.local_csr_state = local_csr_state;
	if (TryLoadPartitionedCSR(gstate, *local_csr_state, context)) {
		event.InsertEvent(make_next());
		return;
	}
	switch (route) {
	case PathFindingInputRoute::CSR_INDEX:
		throw ConstraintException("The cache-only path-finding form needs a CSR index; no index snapshot was found for "
		                          "key '%s'",
		                          op.input.cache_key);
	case PathFindingInputRoute::BUFFERED_ENDPOINTS: {
		auto build_event = make_shared_ptr<PartitionedEndpointBuildEvent>(gstate, pipeline, op, context);
		event.InsertEvent(build_event);
		build_event->InsertEvent(make_next());
		return;
	}
	case PathFindingInputRoute::PRECOUNTED_ENDPOINTS:
		// The partitions were filled during the sink
		event.InsertEvent(make_next());
		return;
	case PathFindingInputRoute::GLOBAL_CSR: {
		auto local_csr_event =
		    make_shared_ptr<PhasedKernelEvent>(make_shared_ptr<LocalCSRBuildKernel>(local_csr_state), pipeline, op);
		event.InsertEvent(local_csr_event);
		local_csr_event->InsertEvent(make_next());
		return;
	}
	}
}
} // namespace duckdb
