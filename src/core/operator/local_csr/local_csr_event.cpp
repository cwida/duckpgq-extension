#include "duckpgq/core/operator/local_csr/local_csr_event.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// LocalCSRBuildKernel
//===--------------------------------------------------------------------===//
LocalCSRBuildKernel::LocalCSRBuildKernel(shared_ptr<LocalCSRState> state_p) : state(std::move(state_p)) {
}

void LocalCSRBuildKernel::AddStep(std::function<void()> before, std::function<void(LocalCSRWorker &)> parallel,
                                  std::function<void()> after) {
	steps.push_back({std::move(before), std::move(parallel), std::move(after)});
}

//! Statistics, partitions, edge counts, running sums, distribution and sparse rows
void LocalCSRBuildKernel::PlanDenseBuild(bool reverse) {
	auto st = state;
	auto &statistics = reverse ? st->reverse_statistics_chunks : st->statistics_chunks;
	auto &partitions = reverse ? st->reverse_partition_csrs : st->partition_csrs;
	AddStep(
	    [st, &statistics, &partitions]() {
		    std::fill(statistics.begin(), statistics.end(), 0);
		    partitions.clear();
		    st->partition_index = 0;
	    },
	    [reverse, &statistics](LocalCSRWorker &worker) { worker.CreateStatistics(reverse, statistics); }, nullptr);
	AddStep(
	    [this, &statistics, &partitions]() { workers[0]->DeterminePartitions(statistics, partitions); },
	    [reverse, &partitions](LocalCSRWorker &worker) { worker.CountOutgoingEdgesPerPartition(reverse, partitions); },
	    [st]() { st->partition_index = 0; });
	AddStep(
	    nullptr, [&partitions](LocalCSRWorker &worker) { worker.CreateRunningSum(partitions); }, nullptr);
	AddStep([this, &partitions]() { workers[0]->PrepareDistributeEdges(partitions); },
	        [reverse, &partitions](LocalCSRWorker &worker) { worker.DistributeEdges(reverse, partitions); }, nullptr);
	AddStep([st]() { st->partition_index = 0; },
	        [&partitions](LocalCSRWorker &worker) { worker.FinalizeSparseRows(partitions); }, nullptr);
}

//! Statistics, partitions, per-worker edge buffers, merge
void LocalCSRBuildKernel::PlanSparseForwardBuild() {
	auto st = state;
	AddStep(
	    [st]() {
		    std::fill(st->statistics_chunks.begin(), st->statistics_chunks.end(), 0);
		    st->partition_csrs.clear();
		    st->forward_build_buffers.clear();
		    st->partition_index = 0;
	    },
	    [st](LocalCSRWorker &worker) { worker.CreateStatistics(false, st->statistics_chunks); }, nullptr);
	AddStep(
	    [this, st]() {
		    workers[0]->DeterminePartitions(st->statistics_chunks, st->partition_csrs, false);
		    st->forward_build_buffers.resize(st->num_threads);
		    for (auto &worker_buffers : st->forward_build_buffers) {
			    worker_buffers.resize(st->partition_csrs.size());
		    }
	    },
	    [st](LocalCSRWorker &worker) { worker.BufferForwardEdges(st->partition_csrs); },
	    [st]() { st->partition_index = 0; });
	AddStep(
	    nullptr, [st](LocalCSRWorker &worker) { worker.MergeForwardBuffers(st->partition_csrs); },
	    [st]() { st->forward_build_buffers.clear(); });
}

void LocalCSRBuildKernel::PlanPullBuild() {
	auto st = state;
	AddStep(
	    [this, st]() {
		    st->pull_partition_csrs.clear();
		    st->partition_index = 0;
		    workers[0]->DeterminePullPartitions(st->pull_partition_csrs);
	    },
	    [st](LocalCSRWorker &worker) { worker.CountIncomingEdgesPerPullPartition(st->pull_partition_csrs); },
	    [st]() { st->partition_index = 0; });
	AddStep(
	    nullptr, [st](LocalCSRWorker &worker) { worker.CreatePullRunningSum(st->pull_partition_csrs); }, nullptr);
	AddStep(
	    nullptr, [st](LocalCSRWorker &worker) { worker.DistributePullEdges(st->pull_partition_csrs); }, nullptr);
}

bool LocalCSRBuildKernel::Start() {
	auto worker_count = std::max<idx_t>(1, state->num_threads);
	state->num_threads = worker_count;
	for (idx_t worker = 0; worker < worker_count; worker++) {
		workers.push_back(make_uniq<LocalCSRWorker>(state, worker));
	}
	if (state->build_forward_csr) {
		if (state->streaming_endpoint_input) {
			// Serial: the streaming segments are promoted to partitions as they are
			state->partition_csrs.clear();
			workers[0]->PromoteStreamingEndpointBuffers(state->partition_csrs);
			state->forward_build_buffers.clear();
		} else {
			PlanSparseForwardBuild();
		}
	}
	if (state->build_reverse_csr) {
		if (state->streaming_endpoint_input) {
			throw InternalException("Streaming endpoint CSR cannot build reverse input");
		}
		PlanDenseBuild(true);
	}
	if (state->build_pull_csr) {
		PlanPullBuild();
	}
	if (steps.empty()) {
		return false;
	}
	if (steps[0].before) {
		steps[0].before();
	}
	return true;
}

idx_t LocalCSRBuildKernel::WorkerCount() const {
	return workers.size();
}

void LocalCSRBuildKernel::RunPhase(idx_t worker_id) {
	steps[step].parallel(*workers[worker_id]);
}

bool LocalCSRBuildKernel::AdvancePhase() {
	if (steps[step].after) {
		steps[step].after();
	}
	step++;
	if (step >= steps.size()) {
		return false;
	}
	if (steps[step].before) {
		steps[step].before();
	}
	return true;
}

void LocalCSRBuildKernel::Finished() {
	// Assume at least one partition exists
	D_ASSERT(!state->partition_csrs.empty() || !state->reverse_partition_csrs.empty());

	if (state->build_forward_csr) {
		std::sort(state->partition_csrs.begin(), state->partition_csrs.end(),
		          [](const shared_ptr<LocalCSR> &a, const shared_ptr<LocalCSR> &b) {
			          return a->GetEdgeSize() > b->GetEdgeSize(); // Sort by edge count
		          });
	}
	if (state->build_reverse_csr) {
		std::sort(state->reverse_partition_csrs.begin(), state->reverse_partition_csrs.end(),
		          [](const shared_ptr<LocalCSR> &a, const shared_ptr<LocalCSR> &b) {
			          return a->GetEdgeSize() > b->GetEdgeSize(); // Sort by edge count
		          });
	}
	std::sort(state->pull_partition_csrs.begin(), state->pull_partition_csrs.end(),
	          [](const shared_ptr<PullCSR> &a, const shared_ptr<PullCSR> &b) {
		          return a->GetEdgeSize() > b->GetEdgeSize(); // Sort by edge count
	          });
}

} // namespace duckdb
