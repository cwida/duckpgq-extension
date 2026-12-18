#pragma once

#include "duckpgq/common.hpp"

#include <duckpgq/core/operator/bfs_state.hpp>
#include <duckpgq/core/operator/phased_kernel_event.hpp>
#include <duckdb/common/vector_size.hpp>

namespace duckdb {
class PhysicalPathFinding;

struct PushPullPullBlock {
	idx_t partition_idx;
	idx_t local_start;
	idx_t local_end;
};

class PushPullIterativeLengthWorker;

//! Push/pull MS-BFS as a phased kernel: a batch opens with an INITIALIZE phase (the workers clear the working set
//! and fill `seen`), then every iteration is PREPARE (frontier count and clear), then PUSH_EXPLORE + PUSH_CHECK or
//! PULL, and a serial reach detection between iterations
class PushPullIterativeLengthState : public BFSState, public PhasedKernel {
public:
	PushPullIterativeLengthState(const shared_ptr<PathFindingBatch> &batch_,
	                             unsafe_vector<shared_ptr<LocalCSR>> &local_csrs_,
	                             unsafe_vector<shared_ptr<PullCSR>> &pull_local_csrs_, idx_t num_threads_,
	                             ClientContext &context_, int64_t vsize_);

	shared_ptr<Event> CreateBFSEvent(Pipeline &pipeline, const PhysicalPathFinding *op) override;
	~PushPullIterativeLengthState() override;

	bool Start() override;
	idx_t WorkerCount() const override;
	void RunPhase(idx_t worker_id, InterruptChecker &interrupt) override;
	bool AdvancePhase() override;
	void Finished() override;
	void Clear() override;

public:
	unsafe_vector<shared_ptr<PullCSR>> pull_local_csrs;
	vector<PushPullPullBlock> pull_blocks;
	vector<idx_t> frontier_count_by_worker;
	//! Set by a worker whose check or pull discovered a vertex; folded into `change` after the phase
	vector<uint8_t> worker_changed;
	atomic<int64_t> pull_block_counter;
	idx_t frontier_vertices;
	idx_t pull_frontier_gate;
	bool use_pull;
	bool continue_search;
	bool has_more_batches;

private:
	enum class Phase : uint8_t { INITIALIZE, PREPARE, PUSH_EXPLORE, PUSH_CHECK, PULL };
	void BeginBatch();
	void BeginIteration();

	Phase phase = Phase::INITIALIZE;
	idx_t worker_count = 1;
	vector<unique_ptr<PushPullIterativeLengthWorker>> workers;
};

} // namespace duckdb
