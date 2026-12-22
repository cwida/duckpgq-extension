#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/iterative_length/push_pull_iterative_length_state.hpp"

namespace duckdb {

//! The per-worker phases of the push/pull MS-BFS; the state (a PhasedKernel) sequences them
class PushPullIterativeLengthWorker {
public:
	PushPullIterativeLengthWorker(shared_ptr<PushPullIterativeLengthState> state_p, idx_t worker_id_p);

	//! Parallel phases; a worker reports the vertices and rows of every partition or block it claims to `interrupt`
	void InitializePhase();
	void PreparePhase(InterruptChecker &interrupt);
	void PushExplore(InterruptChecker &interrupt);
	void PushCheck(InterruptChecker &interrupt);
	void Pull(InterruptChecker &interrupt);
	//! Serial step, run through worker 0
	void DecideMode();

private:
	void CheckChange(std::bitset<LANE_LIMIT> *seen, std::bitset<LANE_LIMIT> *next,
	                 shared_ptr<LocalCSR> &local_csr) const;
	idx_t CountFrontierVertices(const std::bitset<LANE_LIMIT> *visit, idx_t start_vertex, idx_t end_vertex) const;
	void Explore(const std::bitset<LANE_LIMIT> *visit, std::bitset<LANE_LIMIT> *next, const LocalCSR &local_csr);

	shared_ptr<PushPullIterativeLengthState> state;
	idx_t worker_id;
};

} // namespace duckdb
