#pragma once

#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/iterative_length/grouped_iterative_length_event.hpp"
#include "duckpgq/core/operator/iterative_length/iterative_length_state.hpp"
#include "duckpgq/core/operator/iterative_length/source_group_targets.hpp"
#include "duckpgq/core/operator/iterative_length/source_grouped_iterative_length_state.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/operator/physical_path_finding_operator.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"

namespace duckdb {

//! One MS-BFS wave whose lanes are source groups (Then et al.): lane i starts at group i's source and carries that
//! group's destination list; after every check phase each lane records the level of the destinations it has newly
//! reached and a lane with none left stops propagating. Sources with many destinations each are then a few waves
//! instead of one single-source search per source or one lane per pair.
class LaneWaveState : public IterativeLengthState {
public:
	LaneWaveState(vector<shared_ptr<SourceGroupedIterativeLengthState>> groups_p,
	              unsafe_vector<shared_ptr<LocalCSR>> &local_csrs_p, idx_t num_threads_p, ClientContext &context_p,
	              int64_t vsize_p, const PathFindingSettings &settings)
	    : IterativeLengthState(MakeLaneBatch(groups_p, context_p), local_csrs_p, num_threads_p, context_p, vsize_p,
	                           settings),
	      groups(std::move(groups_p)) {
	}

	void AssignLanes() override {
		seen_mask.set();
		for (idx_t lane = 0; lane < LANE_LIMIT; lane++) {
			lane_to_num[lane] = -1;
			lane_active[lane] = false;
		}
		for (idx_t lane = 0; lane < groups.size() && lane < LANE_LIMIT; lane++) {
			auto &group = *groups[lane];
			group.DeduplicatePendingTargets();
			auto &pending = group.PendingTargets();
			// A source that is no vertex of the graph reaches nothing (the lane stays inactive)
			if (!IsVertexInRange(group.source)) {
				continue;
			}
			// The source reaches itself at distance 0; under min_depth 1 it stays a destination, found over a cycle
			auto self = min_depth > 0 ? pending.end()
			                          : std::find(pending.begin(), pending.end(), NumericCast<uint32_t>(group.source));
			if (self != pending.end()) {
				group.SetTargetDistance(*self, 0);
				pending.erase(self);
			}
			if (pending.empty()) {
				continue;
			}
			lane_to_num[lane] = NumericCast<int64_t>(lane);
			lane_active[lane] = true;
			active++;
			seen_mask[lane] = false;
		}
		started_searches = pairs->size();
	}

	void MarkLaneSources() override {
		for (idx_t lane = 0; lane < groups.size() && lane < LANE_LIMIT; lane++) {
			if (!lane_active[lane]) {
				continue;
			}
			auto source = groups[lane]->source;
			visit1[source][lane] = true;
			if (active_bitmap) {
				active_bitmap[source >> 6] |= uint64_t(1) << (source & 63);
			}
		}
	}

	void DetectReached() override {
		for (idx_t lane = 0; lane < groups.size() && lane < LANE_LIMIT; lane++) {
			if (!lane_active[lane]) {
				continue;
			}
			auto &group = *groups[lane];
			auto &pending = group.PendingTargets();
			idx_t kept = 0;
			for (idx_t i = 0; i < pending.size(); i++) {
				auto target = pending[i];
				if (seen[target][lane]) {
					group.SetTargetDistance(target, iter);
				} else {
					pending[kept++] = target;
				}
			}
			pending.resize(kept);
			if (pending.empty()) {
				lane_active[lane] = false;
				lane_to_num[lane] = -1;
				active--;
			}
		}
		if (active == 0 || DepthBoundReached(iter)) {
			change = false;
		}
		iter++;
	}

	void MarkUnreachable() override {
		// Destinations still pending have no path (within the bound): Distance() answers -1 for them
		for (idx_t lane = 0; lane < groups.size() && lane < LANE_LIMIT; lane++) {
			lane_active[lane] = false;
			lane_to_num[lane] = -1;
			groups[lane]->SealTargetDistances();
		}
		active = 0;
	}

	bool HasNextWave() override {
		return false; // one wave per state
	}

protected:
	//! The lane kernel is built around a chunk of pairs; a wave's chunk holds one row per lane (its source twice)
	static shared_ptr<PathFindingBatch>
	MakeLaneBatch(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &groups, ClientContext &context) {
		auto chunk = make_shared_ptr<DataChunk>();
		chunk->Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT});
		auto src = FlatVector::GetDataMutable<int64_t>(chunk->data[0]);
		auto dst = FlatVector::GetDataMutable<int64_t>(chunk->data[1]);
		for (idx_t i = 0; i < groups.size(); i++) {
			src[i] = groups[i]->source;
			dst[i] = groups[i]->source;
		}
		chunk->SetChildCardinality(groups.size());
		return make_shared_ptr<PathFindingBatch>(chunk, chunk, 0);
	}

	vector<shared_ptr<SourceGroupedIterativeLengthState>> groups;
};

//! The reach mode (sources x all) as one lane wave: lane i is source group i with no destination list; it stays
//! active until a level reaches nothing new or the depth bound is hit. The check phase records every newly reached
//! (vertex, level) of every lane into the worker's buffers (IterativeLengthState::reach_recorder), and the COLLECT
//! phase at the end of the wave hands every lane its entries in parallel, so nothing per entry runs in the serial
//! step. The result equals the per-source route's: the source itself at
//! distance 0 (under min_depth 1 at the length of the shortest cycle through it, if there is one), levels
//! 1..max_depth, an out-of-range source reaching nothing.
class ReachLaneWaveState : public LaneWaveState {
public:
	ReachLaneWaveState(vector<shared_ptr<SourceGroupedIterativeLengthState>> groups_p,
	                   unsafe_vector<shared_ptr<LocalCSR>> &local_csrs_p, idx_t num_threads_p, ClientContext &context_p,
	                   int64_t vsize_p, const PathFindingSettings &settings, shared_ptr<ReachResultBudget> budget_p)
	    : LaneWaveState(std::move(groups_p), local_csrs_p, num_threads_p, context_p, vsize_p, settings) {
		reach_recorder = make_uniq<LaneReachRecorder>();
		reach_recorder->budget = std::move(budget_p);
	}

	void AssignLanes() override {
		seen_mask.set();
		for (idx_t lane = 0; lane < LANE_LIMIT; lane++) {
			lane_to_num[lane] = -1;
			lane_active[lane] = false;
		}
		for (idx_t lane = 0; lane < groups.size() && lane < LANE_LIMIT; lane++) {
			if (!IsVertexInRange(groups[lane]->source)) {
				continue; // reaches nothing, as the per-source search (Initialize returns before the source)
			}
			lane_to_num[lane] = NumericCast<int64_t>(lane);
			lane_active[lane] = true;
			active++;
			seen_mask[lane] = false;
		}
		started_searches = pairs->size();
	}

	void MarkLaneSources() override {
		LaneWaveState::MarkLaneSources();
		if (min_depth > 0) {
			return; // the source is not reached at the start: a cycle records it like any other vertex
		}
		// The source is reached at distance 0 (recorded at collect time); seen keeps a cycle from reporting it again
		for (idx_t lane = 0; lane < groups.size() && lane < LANE_LIMIT; lane++) {
			if (lane_active[lane]) {
				seen[groups[lane]->source][lane] = true;
			}
		}
	}

	void DetectReached() override {
		reach_recorder->ChargePending();
		// A lane that reached nothing new at this level has no frontier left: done
		auto touched = reach_recorder->TakeTouched();
		for (idx_t lane = 0; lane < groups.size() && lane < LANE_LIMIT; lane++) {
			if (lane_active[lane] && !touched[lane]) {
				lane_active[lane] = false;
				lane_to_num[lane] = -1;
				active--;
			}
		}
		if (active == 0 || DepthBoundReached(iter)) {
			change = false;
		}
		iter++;
		if (change) {
			// Between rounds: lanes past the dense threshold switch to a byte per vertex before the next level
			// (`iter`) is recorded; dense lanes whose next level no byte holds switch back
			reach_recorder->SwitchForms(NumericCast<idx_t>(iter));
		}
	}

	bool StartCollect() override {
		return !groups.empty();
	}

	//! Lanes worker_id, worker_id + workers, ...: the source at distance 0, then what the lane recorded
	void RunCollect(idx_t worker_id, InterruptChecker &interrupt) override {
		auto workers = WorkerCount();
		for (idx_t lane = worker_id; lane < groups.size() && lane < LANE_LIMIT; lane += workers) {
			auto &group = *groups[lane];
			auto recorded = reach_recorder->CountOf(lane);
			interrupt.Step(recorded + 1);
			bool in_range = IsVertexInRange(group.source);
			auto result =
			    reach_recorder->Take(lane, in_range ? NumericCast<idx_t>(group.source) : 0, in_range, min_depth == 0);
			// The lane's entries were charged at twice their size while they grew; the result holds them at their
			// size, and a dense lane was charged its array
			idx_t charge = 0;
			if (reach_recorder->budget) {
				charge = result.IsDense() ? result.distances.size : recorded * sizeof(ReachedEntry);
				if (!result.IsDense()) {
					reach_recorder->budget->Release(recorded * ReachResultBudget::ENTRY_GROWTH_BYTES - charge);
				}
			}
			group.SetReached(std::move(result), charge);
		}
	}
};
} // namespace duckdb
