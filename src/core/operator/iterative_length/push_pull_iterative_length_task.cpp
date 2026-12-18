#include "duckpgq/core/operator/iterative_length/push_pull_iterative_length_task.hpp"

namespace duckdb {

PushPullIterativeLengthWorker::PushPullIterativeLengthWorker(shared_ptr<PushPullIterativeLengthState> state_p,
                                                             idx_t worker_id_p)
    : state(std::move(state_p)), worker_id(worker_id_p) {
}

idx_t PushPullIterativeLengthWorker::CountFrontierVertices(const std::bitset<LANE_LIMIT> *visit, idx_t start_vertex,
                                                           idx_t end_vertex) const {
	idx_t frontier_vertices = 0;
	for (idx_t i = start_vertex; i < end_vertex; i++) {
		if ((visit[i] & state->lane_active).any()) {
			frontier_vertices++;
		}
	}
	return frontier_vertices;
}

//! INITIALIZE phase of a batch: this worker's slice of the working set is zeroed and its `seen` lines filled
void PushPullIterativeLengthWorker::InitializePhase() {
	idx_t begin;
	idx_t end;
	state->working_set->Slice(worker_id, state->WorkerCount(), begin, end);
	state->working_set->Prepare(begin, end, state->seen_mask);
}

//! PREPARE phase: counts the frontier of this worker's vertex range and clears `next` for the partitions it claims;
//! the two touch different arrays, so they run as one phase
void PushPullIterativeLengthWorker::PreparePhase(InterruptChecker &interrupt) {
	auto &visit = state->iter & 1 ? state->visit1 : state->visit2;
	auto &next = state->iter & 1 ? state->visit2 : state->visit1;

	auto workers = state->WorkerCount();
	idx_t vertices_per_worker = (static_cast<idx_t>(state->v_size) + workers - 1) / workers;
	idx_t vertex_start = worker_id * vertices_per_worker;
	idx_t vertex_end = std::min(vertex_start + vertices_per_worker, static_cast<idx_t>(state->v_size));
	state->frontier_count_by_worker[worker_id] = CountFrontierVertices(visit, vertex_start, vertex_end);

	while (true) {
		auto partition_idx = state->partition_counter.fetch_add(1);
		if (partition_idx >= state->local_csrs.size()) {
			break;
		}
		auto &local_csr = state->local_csrs[partition_idx];
		interrupt.Step(local_csr->end_vertex - local_csr->start_vertex + 1);
		for (auto i = local_csr->start_vertex; i < local_csr->end_vertex; i++) {
			next[i] = 0;
		}
	}
}

//! Serial step after PREPARE: pull when the frontier is large enough; resets the shared cursors
void PushPullIterativeLengthWorker::DecideMode() {
	idx_t total_frontier_vertices = 0;
	for (idx_t i = 0; i < state->WorkerCount(); i++) {
		total_frontier_vertices += state->frontier_count_by_worker[i];
	}
	state->frontier_vertices = total_frontier_vertices;
	state->use_pull = state->frontier_vertices * state->pull_frontier_gate >= static_cast<idx_t>(state->v_size);
	state->partition_counter = 0;
	state->local_csr_counter = 0;
	state->pull_block_counter = 0;
}

void PushPullIterativeLengthWorker::Explore(const std::bitset<LANE_LIMIT> *visit, std::bitset<LANE_LIMIT> *next,
                                            const LocalCSR &local_csr) {
	const bool all_lanes_active = state->lane_active.all();
	if (local_csr.HasSparseRows()) {
		for (idx_t row_idx = 0; row_idx < local_csr.source_vertices.size(); row_idx++) {
			auto source_vertex = local_csr.source_vertices[row_idx];
			auto lanes = visit[source_vertex];
			if (!all_lanes_active) {
				lanes &= state->lane_active;
			}
			if (lanes.any()) {
				auto start_edges = local_csr.row_offsets[row_idx];
				auto end_edges = local_csr.row_offsets[row_idx + 1];
				for (auto offset = start_edges; offset < end_edges; offset++) {
					auto n = local_csr.e[offset] + local_csr.start_vertex;
					next[n] |= lanes;
				}
			}
		}
		return;
	}

	for (idx_t i = 0; i < local_csr.GetVertexSize(); i++) {
		auto lanes = visit[i];
		if (!all_lanes_active) {
			lanes &= state->lane_active;
		}
		if (lanes.any()) {
			auto start_edges = local_csr.v[i].load(std::memory_order_relaxed);
			auto end_edges = local_csr.v[i + 1].load(std::memory_order_relaxed);
			for (auto offset = start_edges; offset < end_edges; offset++) {
				auto n = local_csr.e[offset] + local_csr.start_vertex;
				next[n] |= lanes;
			}
		}
	}
}

void PushPullIterativeLengthWorker::PushExplore(InterruptChecker &interrupt) {
	auto &visit = state->iter & 1 ? state->visit1 : state->visit2;
	auto &next = state->iter & 1 ? state->visit2 : state->visit1;

	while (true) {
		auto partition_idx = state->local_csr_counter.fetch_add(1);
		if (partition_idx >= state->local_csrs.size()) {
			break;
		}
		auto local_csr = state->local_csrs[partition_idx].get();
		if (!local_csr) {
			throw InternalException("Tried to reference nullptr for LocalCSR");
		}
		interrupt.Step(local_csr->GetVertexSize() + local_csr->e.size() + 1);
		Explore(visit, next, *local_csr);
	}
}

void PushPullIterativeLengthWorker::PushCheck(InterruptChecker &interrupt) {
	auto &next = state->iter & 1 ? state->visit2 : state->visit1;
	while (true) {
		auto partition_idx = state->partition_counter.fetch_add(1);
		if (partition_idx >= state->local_csrs.size()) {
			break;
		}
		auto &local_csr = state->local_csrs[partition_idx];
		interrupt.Step(local_csr->end_vertex - local_csr->start_vertex + 1);
		CheckChange(state->seen, next, local_csr);
	}
}

void PushPullIterativeLengthWorker::Pull(InterruptChecker &interrupt) {
	if (state->pull_local_csrs.empty()) {
		throw InternalException("Push/pull path finding requires pull CSR partitions.");
	}

	auto &visit = state->iter & 1 ? state->visit1 : state->visit2;
	auto &next = state->iter & 1 ? state->visit2 : state->visit1;
	bool local_change = false;

	while (true) {
		auto block_idx = state->pull_block_counter.fetch_add(1);
		if (block_idx >= static_cast<int64_t>(state->pull_blocks.size())) {
			break;
		}
		auto &pull_block = state->pull_blocks[block_idx];
		interrupt.Step(pull_block.local_end - pull_block.local_start);

		auto pull_csr = state->pull_local_csrs[pull_block.partition_idx].get();
		if (!pull_csr) {
			throw InternalException("Tried to reference nullptr for PullCSR");
		}

		for (idx_t local_vertex = pull_block.local_start; local_vertex < pull_block.local_end; local_vertex++) {
			idx_t vertex = pull_csr->start_vertex + local_vertex;
			auto lanes = ~state->seen[vertex];
			lanes &= state->lane_active;
			if (!lanes.any()) {
				continue;
			}

			std::bitset<LANE_LIMIT> found;
			auto start_edges = pull_csr->offsets[local_vertex].load(std::memory_order_relaxed);
			auto end_edges = pull_csr->offsets[local_vertex + 1].load(std::memory_order_relaxed);
			for (auto offset = start_edges; offset < end_edges; offset++) {
				auto predecessor = pull_csr->predecessors[offset];
				found |= visit[predecessor] & lanes;
				if ((found & lanes) == lanes) {
					break;
				}
			}

			found &= lanes;
			if (found.any()) {
				next[vertex] = found;
				state->seen[vertex] |= found;
				local_change = true;
			}
		}
	}
	if (local_change) {
		state->worker_changed[worker_id] = 1;
	}
}

void PushPullIterativeLengthWorker::CheckChange(std::bitset<LANE_LIMIT> *seen, std::bitset<LANE_LIMIT> *next,
                                                shared_ptr<LocalCSR> &local_csr) const {
	bool changed = false;
	const bool all_lanes_active = state->lane_active.all();
	for (auto i = local_csr->start_vertex; i < local_csr->end_vertex; i++) {
		auto lanes = next[i];
		if (!all_lanes_active) {
			lanes &= state->lane_active;
		}
		if (lanes.any()) {
			lanes &= ~seen[i];
			next[i] = lanes;
			seen[i] |= lanes;
			changed = changed || lanes.any();
		}
	}
	if (changed) {
		state->worker_changed[worker_id] = 1;
	}
}

} // namespace duckdb
