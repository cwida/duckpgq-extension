#include "duckpgq/core/operator/iterative_length/push_pull_iterative_length_state.hpp"

#include <duckpgq/core/operator/iterative_length/push_pull_iterative_length_task.hpp>
#include <duckpgq/core/operator/physical_path_finding_operator.hpp>
#include <duckpgq/core/option/duckpgq_option.hpp>
#include <algorithm>

namespace duckdb {

PushPullIterativeLengthState::PushPullIterativeLengthState(const shared_ptr<PathFindingBatch> &batch_,
                                                           unsafe_vector<shared_ptr<LocalCSR>> &local_csrs_,
                                                           unsafe_vector<shared_ptr<PullCSR>> &pull_local_csrs_,
                                                           idx_t num_threads_, ClientContext &context_, int64_t vsize_)
    : BFSState(batch_, local_csrs_, num_threads_, PathFindingOperatorMode::PUSH_PULL_ITERATIVE_LENGTH, context_,
               vsize_),
      pull_local_csrs(pull_local_csrs_) {
	for (idx_t partition_idx = 0; partition_idx < pull_local_csrs.size(); partition_idx++) {
		auto vertex_count = pull_local_csrs[partition_idx]->GetVertexSize();
		for (idx_t local_start = 0; local_start < vertex_count; local_start += STANDARD_VECTOR_SIZE) {
			auto local_end = std::min<idx_t>(local_start + STANDARD_VECTOR_SIZE, vertex_count);
			pull_blocks.push_back({partition_idx, local_start, local_end});
		}
	}
	frontier_count_by_worker.resize(num_threads_, 0);
	worker_changed.resize(num_threads_, 0);
	pull_block_counter = 0;
	frontier_vertices = 0;
	pull_frontier_gate = std::max<idx_t>(1, static_cast<idx_t>(GetPathFindingPushPullFrontierGate(context_)));
	use_pull = false;
	continue_search = false;
	has_more_batches = false;
}

void PushPullIterativeLengthState::Clear() {
	// The working set keeps the last batch's bits: the INITIALIZE phase of the next batch clears them on the workers
	iter = 1;
	active = 0;
	change = false;
	frontier_vertices = 0;
	use_pull = false;
	continue_search = false;
}

PushPullIterativeLengthState::~PushPullIterativeLengthState() {
}

shared_ptr<Event> PushPullIterativeLengthState::CreateBFSEvent(Pipeline &pipeline, const PhysicalPathFinding *op) {
	auto self = shared_ptr_cast<BFSState, PushPullIterativeLengthState>(shared_from_this());
	return make_shared_ptr<PhasedKernelEvent>(shared_ptr<PhasedKernel>(self), pipeline, *op);
}

//===--------------------------------------------------------------------===//
// PhasedKernel
//===--------------------------------------------------------------------===//
void PushPullIterativeLengthState::BeginIteration() {
	change = false;
	std::fill(worker_changed.begin(), worker_changed.end(), 0);
	partition_counter = 0;
	local_csr_counter = 0;
	pull_block_counter = 0;
	phase = Phase::PREPARE;
}

void PushPullIterativeLengthState::BeginBatch() {
	AssignLanes();
	phase = Phase::INITIALIZE;
}

bool PushPullIterativeLengthState::Start() {
	idx_t num_partitions = std::max(local_csrs.size(), pull_local_csrs.size());
	worker_count = std::max<idx_t>(1, std::min<idx_t>(num_threads, std::max<idx_t>(1, num_partitions)));
	auto self = shared_ptr_cast<BFSState, PushPullIterativeLengthState>(shared_from_this());
	for (idx_t worker = 0; worker < worker_count; worker++) {
		workers.push_back(make_uniq<PushPullIterativeLengthWorker>(self, worker));
	}
	EnsureWorkingSet();
	has_more_batches = started_searches < pairs->size();
	if (!has_more_batches) {
		return false;
	}
	BeginBatch();
	return true;
}

idx_t PushPullIterativeLengthState::WorkerCount() const {
	return worker_count;
}

void PushPullIterativeLengthState::RunPhase(idx_t worker_id, InterruptChecker &interrupt) {
	switch (phase) {
	case Phase::INITIALIZE:
		workers[worker_id]->InitializePhase();
		break;
	case Phase::PREPARE:
		workers[worker_id]->PreparePhase(interrupt);
		break;
	case Phase::PUSH_EXPLORE:
		workers[worker_id]->PushExplore(interrupt);
		break;
	case Phase::PUSH_CHECK:
		workers[worker_id]->PushCheck(interrupt);
		break;
	case Phase::PULL:
		workers[worker_id]->Pull(interrupt);
		break;
	}
}

bool PushPullIterativeLengthState::AdvancePhase() {
	switch (phase) {
	case Phase::INITIALIZE:
		MarkLaneSources();
		BeginIteration();
		return true;
	case Phase::PREPARE:
		workers[0]->DecideMode();
		phase = use_pull ? Phase::PULL : Phase::PUSH_EXPLORE;
		return true;
	case Phase::PUSH_EXPLORE:
		partition_counter = 0;
		phase = Phase::PUSH_CHECK;
		return true;
	case Phase::PUSH_CHECK:
	case Phase::PULL:
		break;
	}
	// The iteration is complete
	partition_counter = 0;
	local_csr_counter = 0;
	for (idx_t worker = 0; worker < worker_count; worker++) {
		change |= worker_changed[worker] != 0;
	}
	ReachDetect();
	continue_search = change;
	if (continue_search) {
		BeginIteration();
		return true;
	}
	UnReachableSet();
	Clear();
	has_more_batches = started_searches < pairs->size();
	if (!has_more_batches) {
		return false;
	}
	BeginBatch();
	return true;
}

void PushPullIterativeLengthState::Finished() {
	ReleaseWorkingSet();
}

} // namespace duckdb
