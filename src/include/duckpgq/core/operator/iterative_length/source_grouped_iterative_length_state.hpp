#pragma once

#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/bfs_state.hpp"
#include "duckpgq/core/operator/bidirectional_pair_search.hpp"
#include "duckpgq/core/operator/iterative_length/grouped_iterative_length_event.hpp"
#include "duckpgq/core/operator/iterative_length/iterative_length_state.hpp"
#include "duckpgq/core/operator/iterative_length/source_group_targets.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/operator/phased_kernel_event.hpp"
#include "duckpgq/core/operator/physical_path_finding_operator.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include <atomic>
#include <unordered_map>

namespace duckdb {

//! Single-source BFS over the partitioned CSR for one group of pairs that share a source.
//!
//! The frontier is a list of vertex ids. Small frontiers are expanded vertex by vertex, looking each vertex up in
//! every partition (binary search in the sparse rows), so an iteration costs O(frontier + edges) instead of a sweep
//! over all vertices; large frontiers switch to the partition sweep, which streams the CSR once. Discovery is a
//! compare-and-swap on `seen`, so there is no separate check phase and the next frontier is collected per worker.
//!
//! One BFS level is one phase of a PhasedKernel: the workers expand the frontier concurrently and the serial step
//! between phases merges their discoveries into the next frontier.
class SourceGroupedIterativeLengthState : public PhasedKernel {
public:
	//! lane_mode: the group is one lane of a LaneWaveState (an MS-BFS wave of up to LANE_LIMIT source groups); it
	//! keeps only its destination list and their distances, none of the per-vertex arrays
	//! graph_p: the partitions of the search direction with the snapshot's overlay, one object for all groups of the
	//! query (a copy of the three lists per group would be a reference count per entry, shared by every thread that
	//! builds groups)
	SourceGroupedIterativeLengthState(ClientContext &context_p, int64_t source_p, shared_ptr<SearchGraphSide> graph_p,
	                                  idx_t num_threads_p, int64_t v_size_p, const PathFindingSettings &settings,
	                                  bool lane_mode_p = false)
	    : context(context_p), source(source_p), graph(std::move(graph_p)), local_csrs(graph->csrs),
	      delta_csrs(graph->delta_csrs), suppressed(graph->suppressed), num_threads(num_threads_p), v_size(v_size_p),
	      iter(1), change(false), lane_mode(lane_mode_p) {
		// The per-vertex arrays are allocated in Start() and freed in Finished(), once the results of the group's
		// pairs have been extracted, so that only the searches in flight hold them
		reach_dense_divisor = settings.reach_dense_divisor;
		sparse_frontier_divisor = settings.sparse_frontier_divisor;
		threads_per_batch = settings.threads_per_batch;
	}

	//! ---- PhasedKernel
	//! Bytes of the per-vertex arrays of one search: distances, seen, frontier stamp, and the parents for paths
	static idx_t BytesPerVertex(bool paths) {
		return sizeof(int64_t) + sizeof(uint8_t) + sizeof(uint32_t) + (paths ? sizeof(uint32_t) + sizeof(uint64_t) : 0);
	}

	bool Start() override {
		worker_count = ChooseWorkerCount();
		if (bidirectional) {
			if (split_targets.empty()) {
				targets.ForEach([&](uint32_t value) { split_targets.push_back(value); });
			}
			return StartNextPair();
		}
		next_lists.assign(worker_count, {});
		AllocateArrays();
		Initialize();
		if (!change) {
			return false;
		}
		PrepareLevel();
		return true;
	}

	idx_t WorkerCount() const override {
		return worker_count;
	}

	void RunPhase(idx_t worker_id, InterruptChecker &interrupt) override {
		if (worker_count == 1) {
			// A single worker runs the whole search in this task: with many groups in flight (one per source) the
			// event per level would cost more than the level itself. The levels report to the task's checker, which
			// counts across them, so a search of many short levels is interrupted as well
			while (true) {
				interrupt.Step();
				RunLevel(0, interrupt);
				if (!AdvanceLevel(interrupt)) {
					return;
				}
			}
		}
		RunLevel(worker_id, interrupt);
	}

	bool AdvancePhase() override {
		if (worker_count == 1) {
			return false; // the levels were advanced inside RunPhase
		}
		// A search from both ends runs its levels of one slice in this step, one after the other
		return AdvanceLevel(serial_interrupt);
	}

	//! ---- Search from both ends
	//! Called by the scheduler once the group's destinations are registered: a group with exactly one destination
	//! is searched from both ends over `opposite`, the partitions of the other direction (BidirectionalPairSearch).
	//! False when the group keeps the search from its source: several destinations, a search that must not stop at
	//! the destination, partitions without row lookup, or a destination that is the source itself under min_depth 1
	//! (the two sides of a search from both ends start at the same vertex and meet at once; the search from the
	//! source finds the cycle).
	//! own, opposite: the two directions of the graph, shared by the searches of the query and checked for row lookup
	//! by the scheduler; pool: the seen bitmaps the query's searches pass on
	bool TryEnableBidirectional(const shared_ptr<SearchGraphSide> &own, const shared_ptr<SearchGraphSide> &opposite,
	                            const shared_ptr<PairSearchScratchPool> &pool) {
		if (lane_mode || reach_mode || remaining_targets.load(std::memory_order_relaxed) != 1 || SearchesCycle()) {
			return false;
		}
		own_side = own;
		opposite_side = opposite;
		pair_scratch_pool = pool;
		bidirectional = true;
		return true;
	}

	//! The parallel part of one level on one worker. It reports what it passes over to `interrupt`: the lookups of
	//! every slice of the frontier, or the rows of every partition task of a sweep
	void RunLevel(idx_t worker_id, InterruptChecker &interrupt) {
		if (pair_search) {
			pair_search->RunLevel(worker_id, interrupt);
			return;
		}
		if (sparse_expansion) {
			ForEachFrontierSlice(interrupt, [&](uint32_t vertex) { ExpandVertex(vertex, worker_id); });
			return;
		}
		// Dense sweep tasks are (partition, row range): discovery is a compare-and-swap, so a partition's rows can be
		// split between workers when there are fewer partitions than workers (coarse partitions)
		auto task_count = static_cast<int64_t>(local_csrs.size() * dense_sub_ranges);
		while (true) {
			auto task_idx = local_csr_counter.fetch_add(1);
			if (task_idx >= task_count) {
				break;
			}
			auto partition_idx = task_idx / static_cast<int64_t>(dense_sub_ranges);
			auto sub_idx = static_cast<idx_t>(task_idx % static_cast<int64_t>(dense_sub_ranges));
			interrupt.Step(local_csrs[partition_idx]->GetVertexSize() / dense_sub_ranges + 1);
			ExplorePartition(*local_csrs[partition_idx], SuppressedOf(partition_idx), partition_idx, false, worker_id,
			                 sub_idx, dense_sub_ranges);
			if (partition_idx < static_cast<int64_t>(delta_csrs.size()) && delta_csrs[partition_idx]) {
				ExplorePartition(*delta_csrs[partition_idx], nullptr, partition_idx, true, worker_id, sub_idx,
				                 dense_sub_ranges);
			}
		}
	}

	//! The serial step between levels: the next frontier is the union of what every worker discovered
	bool AdvanceLevel(InterruptChecker &interrupt) {
		if (pair_search) {
			if (pair_search->AdvanceLevel(interrupt)) {
				return true;
			}
			// This destination is answered: the next one of the group, if any
			return FinishPair() && StartNextPair();
		}
		if (next_lists.size() == 1) {
			frontier_list.swap(next_lists[0]);
			next_lists[0].clear();
		} else {
			frontier_list.clear();
			for (auto &next : next_lists) {
				frontier_list.insert(frontier_list.end(), next.begin(), next.end());
				next.clear();
			}
		}
		iter++;
		// A discovered vertex is listed once by the worker that found it and once in the frontier
		list_memory.Add(frontier_list.size() * 2 * sizeof(uint32_t));
		change = !frontier_list.empty() && !Exhausted();
		if (change) {
			PrepareLevel();
		}
		return change;
	}

	void Finished() override {
		if (!lane_mode) {
			ExtractResults();
			ReleaseWorkingSets();
		}
	}

	//! ---- Results
	int64_t Distance(int64_t target) const {
		if (target < 0 || target >= v_size) {
			return -1;
		}
		if (lane_mode || results_extracted) {
			return target_distance.Find(NumericCast<uint32_t>(target));
		}
		return distances.empty() ? -1 : distances[target];
	}

	//! Path reconstruction: the vertex and the edge through which each vertex was first discovered. Edges are
	//! packed as (delta flag << 63 | partition << 32 | offset); INVALID_EDGE when the edge has no row id.
	static constexpr uint64_t INVALID_EDGE = NumericLimits<uint64_t>::Maximum();

	void EnableParentTracking() {
		track_parents = true;
	}

	//! Allocates the per-vertex arrays of the search (Start); lane-mode groups have none
	void AllocateArrays() {
		if (lane_mode || arrays_allocated) {
			return;
		}
		// Counted against memory_limit before they are allocated; the frontier lists follow as they grow
		working_memory = DuckPGQMemoryReservation(context);
		working_memory.Reserve(NumericCast<idx_t>(v_size) * BytesPerVertex(track_parents));
		distances.assign(v_size, -1);
		vector<atomic<uint8_t>>(v_size).swap(seen);
		frontier_stamp.assign(v_size, 0);
		if (track_parents) {
			parent_vertex.assign(v_size, NumericLimits<uint32_t>::Maximum());
			parent_edge.assign(v_size, INVALID_EDGE);
		}
		arrays_allocated = true;
	}

	//! Copies what the group's pairs need out of the per-vertex arrays: lengths, the distance of every registered
	//! destination; paths, the path of every reached destination (dense vertex ids, mapped to keys at the scatter);
	//! reach, every reached (vertex, distance). After this the arrays can go.
	void ExtractResults() {
		if (bidirectional) {
			// Searches from both ends record their results as they end (FinishPair). A search of a stopped sample
			// has none, and a sampled group may have run only some of its destinations: both keep their
			// destinations and run again (ReturnToLaneMode, ContinueSplit)
			if (sample_abandoned || split_next < split_targets.size()) {
				return;
			}
			target_distance.Seal();
			targets.Release();
			results_extracted = true;
			return;
		}
		if (results_extracted || !arrays_allocated) {
			results_extracted = true;
			return;
		}
		// The passes over the vertices and the walks along the paths report to the checker of the serial step
		if (reach_mode) {
			idx_t count = 0;
			int64_t max_distance = 0;
			serial_interrupt.Step(NumericCast<idx_t>(v_size));
			for (int64_t v = 0; v < v_size; v++) {
				count += distances[v] >= 0;
				max_distance = std::max(max_distance, distances[v]);
			}
			reached.count = count;
			auto vertices = NumericCast<idx_t>(v_size);
			bool dense = reach_dense_divisor > 0 && count > vertices / reach_dense_divisor &&
			             max_distance <= static_cast<int64_t>(ReachResult::MAX_DENSE_DISTANCE);
			if (dense) {
				// A byte per vertex (distance + 1): the per-source form of the lanes' dense result
				if (reach_budget) {
					reach_budget->Charge(vertices);
					reached_charge = vertices;
				}
				reached.distances = ZeroedBytes(vertices);
				serial_interrupt.Step(vertices);
				for (int64_t v = 0; v < v_size; v++) {
					if (distances[v] >= 0) {
						reached.distances.data[v] = static_cast<uint8_t>(distances[v] + 1);
					}
				}
			} else {
				if (reach_budget) {
					reach_budget->Charge(count * sizeof(ReachedEntry));
					reached_charge = count * sizeof(ReachedEntry);
				}
				reached.entries.reserve(count);
				serial_interrupt.Step(vertices);
				for (int64_t v = 0; v < v_size; v++) {
					if (distances[v] >= 0) {
						reached.entries.push_back({NumericCast<uint32_t>(v), NumericCast<int32_t>(distances[v])});
					}
				}
			}
		} else {
			auto identity = [](uint32_t id) {
				return static_cast<int64_t>(id);
			};
			targets.ForEach([&](uint32_t target) {
				serial_interrupt.Step();
				auto distance = distances[target];
				if (distance < 0) {
					return;
				}
				target_distance.Set(target, distance);
				if (track_parents) {
					auto offset = path_values.size();
					WalkPath(target, identity, path_values, path_valid);
					path_index[target] = {offset, path_values.size() - offset};
					CountPath(path_values.size() - offset);
					serial_interrupt.Step(path_values.size() - offset);
				}
			});
		}
		targets.Release();
		results_extracted = true;
	}

	static uint64_t PackEdge(idx_t partition_idx, uint32_t offset, bool is_delta) {
		return (is_delta ? (uint64_t(1) << 63) : 0) | (static_cast<uint64_t>(partition_idx) << 32) | offset;
	}

	//! Row id of a packed edge; false when the partition it came from carries no row ids
	bool EdgeRowId(uint64_t packed, row_t &row) const {
		if (packed == INVALID_EDGE) {
			return false;
		}
		bool is_delta = (packed >> 63) != 0;
		idx_t partition_idx = (packed >> 32) & 0x7FFFFFFF;
		auto offset = static_cast<uint32_t>(packed & 0xFFFFFFFF);
		auto &partitions = is_delta ? delta_csrs : local_csrs;
		if (partition_idx >= partitions.size() || !partitions[partition_idx] ||
		    !partitions[partition_idx]->HasRowIds()) {
			return false;
		}
		row = partitions[partition_idx]->row_ids[offset];
		return true;
	}

	//! Appends the path from the group's source to `target` as [v0, e0, v1, ..., vk]: vertices through
	//! `vertex_value` (dense id -> key or row id), edges as edge-table row ids, NULL when unknown. After the search
	//! has ended the path comes from the extracted lists (vertices at even positions still need the mapping).
	template <class VERTEX_VALUE>
	void AppendPath(int64_t target, VERTEX_VALUE vertex_value, vector<int64_t> &values, vector<bool> &valid) const {
		if (results_extracted) {
			auto found = path_index.find(NumericCast<uint32_t>(target));
			if (found == path_index.end()) {
				return;
			}
			auto offset = found->second.first;
			auto length = found->second.second;
			for (idx_t i = 0; i < length; i++) {
				bool is_vertex = (i % 2) == 0;
				values.push_back(is_vertex ? vertex_value(NumericCast<uint32_t>(path_values[offset + i]))
				                           : path_values[offset + i]);
				valid.push_back(path_valid[offset + i]);
			}
			return;
		}
		WalkPath(target, vertex_value, values, valid);
	}

	template <class VERTEX_VALUE>
	void WalkPath(int64_t target, VERTEX_VALUE vertex_value, vector<int64_t> &values, vector<bool> &valid) const {
		vector<int64_t> reversed;
		vector<bool> reversed_valid;
		auto current = NumericCast<uint32_t>(target);
		reversed.push_back(vertex_value(current));
		reversed_valid.push_back(true);
		// The source as a destination under min_depth 1 was reached over a cycle: the walk goes once around it
		bool cycle = min_depth > 0 && static_cast<int64_t>(current) == source;
		while (cycle || static_cast<int64_t>(current) != source) {
			cycle = false;
			auto parent = parent_vertex[current];
			if (parent == NumericLimits<uint32_t>::Maximum()) {
				throw InternalException("Path reconstruction found a reached vertex without a parent");
			}
			row_t row = 0;
			bool has_row = EdgeRowId(parent_edge[current], row);
			reversed.push_back(has_row ? row : 0);
			reversed_valid.push_back(has_row);
			reversed.push_back(vertex_value(parent));
			reversed_valid.push_back(true);
			current = parent;
		}
		for (idx_t i = reversed.size(); i > 0; i--) {
			values.push_back(reversed[i - 1]);
			valid.push_back(reversed_valid[i - 1]);
		}
	}

	//! Frees the per-vertex arrays (after ExtractResults)
	void ReleaseWorkingSets() {
		vector<int64_t>().swap(distances);
		vector<atomic<uint8_t>>().swap(seen);
		vector<uint32_t>().swap(frontier_stamp);
		vector<uint32_t>().swap(parent_vertex);
		vector<uint64_t>().swap(parent_edge);
		vector<uint32_t>().swap(frontier_list);
		vector<vector<uint32_t>>().swap(next_lists);
		working_memory.Release();
		list_memory.Release();
		arrays_allocated = false;
	}

	//! REACH: what the source reached, valid after the search ended (ReachResult: entries while sparse, a byte per
	//! vertex once dense). The order of the entries is unspecified: the per-source search extracts them ascending
	//! by vertex, a reach lane in level order per check-phase worker (ReachLaneWaveState); the scatter
	//! (GetReachData) emits them by position and the output rows carry no order
	const ReachResult &Reached() const {
		return reached;
	}

	//! REACH on the lane kernel: the wave hands the lane's result over when it ends (the group has no arrays)
	//! charge: the bytes the query's reach budget holds for the result
	void SetReached(ReachResult result, idx_t charge) {
		reached = std::move(result);
		reached_charge = charge;
		results_extracted = true;
	}

	//! Frees the extracted results once the scatter has emitted them (REACH mode)
	void ReleaseResults() {
		reached.Release();
		if (reach_budget) {
			reach_budget->Release(reached_charge);
		}
		reached_charge = 0;
	}

	//! Sizes the destination set before the destinations are registered
	void ReserveTargets(idx_t expected_count) {
		if (lane_mode) {
			pending_targets.reserve(expected_count);
			return;
		}
		targets.Reserve(expected_count, NumericCast<idx_t>(v_size));
	}

	//! Registers the destinations of this group so the search can stop when all of them are found; in lane mode the
	//! destinations are the lane's work list
	void AddTarget(int64_t target) {
		if (target < 0 || target >= v_size) {
			return;
		}
		if (lane_mode) {
			// The lane's work list; no set (a node per destination): the wave removes the duplicates once
			pending_targets.push_back(NumericCast<uint32_t>(target));
			return;
		}
		if (targets.Insert(NumericCast<uint32_t>(target))) {
			remaining_targets.fetch_add(1, std::memory_order_relaxed);
		}
	}

	//! ---- Lane mode
	vector<uint32_t> &PendingTargets() {
		return pending_targets;
	}
	void SetTargetDistance(uint32_t target, int64_t distance) {
		target_distance.Set(target, distance);
	}
	//! The lane's wave is over: the distances are complete
	void SealTargetDistances() {
		target_distance.Seal();
	}
	//! A sampled group whose search was abandoned (the cost rule's sample stopped): a lane again, with its
	//! destination pending, as it was before it left lane mode
	void ReturnToLaneMode() {
		D_ASSERT(!lane_mode);
		lane_mode = true;
		pending_targets.clear();
		if (split_targets.empty()) {
			targets.ForEach([&](uint32_t target) { pending_targets.push_back(target); });
		} else {
			// The destinations its searches from both ends did not answer; the distances found stay
			pending_targets.assign(split_targets.begin() + NumericCast<int64_t>(split_next), split_targets.end());
		}
		targets.Release();
		remaining_targets.store(0, std::memory_order_relaxed);
		vector<uint32_t>().swap(split_targets);
		split_next = 0;
		split_limit = 0;
		bidirectional = false;
		results_extracted = false;
		sample_abandoned = false;
		sample_counts.reset();
		own_side.reset();
		opposite_side.reset();
		pair_scratch_pool.reset();
	}
	bool SampleAbandoned() const {
		return sample_abandoned;
	}

	//! A group with several destinations runs as one search from both ends per destination, one after the other
	//! (the scheduler's split of a group: the pairs cost rule). limit: only the first so many destinations (the
	//! rule's sample), 0 for all. False when the group cannot be searched from both ends.
	bool EnableSplit(const shared_ptr<SearchGraphSide> &own, const shared_ptr<SearchGraphSide> &opposite,
	                 const shared_ptr<PairSearchScratchPool> &pool, idx_t limit) {
		if (lane_mode || reach_mode || track_parents || remaining_targets.load(std::memory_order_relaxed) < 1 ||
		    SearchesCycle()) {
			return false;
		}
		own_side = own;
		opposite_side = opposite;
		pair_scratch_pool = pool;
		bidirectional = true;
		split_limit = limit;
		return true;
	}
	//! Every destination of the group has been searched
	bool SplitDone() const {
		return bidirectional && !split_targets.empty() && split_next >= split_targets.size();
	}
	//! A sampled group runs the destinations its sample left
	void ContinueSplit() {
		split_limit = 0;
		sample_counts.reset();
	}

	//! A group built as a lane becomes a search of the per-source kernel (the groups of the cost rule's sample, and
	//! the groups a rule sends to the per-source kernel): its destinations, pending or already found, become the
	//! destination set of the search
	void LeaveLaneMode() {
		D_ASSERT(lane_mode);
		lane_mode = false;
		targets.Reserve(pending_targets.size() + target_distance.Entries().size(), NumericCast<idx_t>(v_size));
		for (auto target : pending_targets) {
			if (targets.Insert(target)) {
				remaining_targets.fetch_add(1, std::memory_order_relaxed);
			}
		}
		for (auto &entry : target_distance.Entries()) {
			if (targets.Insert(entry.first)) {
				remaining_targets.fetch_add(1, std::memory_order_relaxed);
			}
		}
		vector<uint32_t>().swap(pending_targets);
		target_distance.Clear();
	}
	//! Lane mode keeps its destinations as a list only (AddTarget): duplicates go before the wave starts. Sorted,
	//! so the lane checks them in vertex order after every level
	void DeduplicatePendingTargets() {
		std::sort(pending_targets.begin(), pending_targets.end());
		pending_targets.erase(std::unique(pending_targets.begin(), pending_targets.end()), pending_targets.end());
	}

	ClientContext &context;
	int64_t source;
	//! The graph side shared by the groups of the query; the three lists below are its members
	shared_ptr<SearchGraphSide> graph;
	const unsafe_vector<shared_ptr<LocalCSR>> &local_csrs;
	//! Index snapshot overlay aligned with local_csrs (empty for a plain CSR), see BFSState
	const unsafe_vector<shared_ptr<LocalCSR>> &delta_csrs;
	const unsafe_vector<shared_ptr<vector<uint64_t>>> &suppressed;
	idx_t num_threads;
	int64_t v_size;
	vector<int64_t> distances;
	//! Stop after this many iterations (0 = unbounded) or once every destination of the group has been reached
	idx_t max_depth = 0;
	//! 0 or 1 (PathFindingInput::min_depth). With 1 the source does not start as reached: the search finds it again
	//! at the length of the shortest cycle through it, with a parent like any other vertex
	idx_t min_depth = 0;
	//! Source groups scheduled together with this one (they share the threads), set by the scheduler
	idx_t concurrent_groups = 1;
	SourceGroupTargets targets;
	//! What a search from both ends read and the levels it ran (BidirectionalPairSearch::Work, Levels), set by
	//! ExtractResults(): the sample of the pairs cost rule
	idx_t search_work = 0;
	idx_t search_levels = 0;
	//! The sample's running counts (set by the scheduler on the sampled groups); sample_abandoned when the sample
	//! stopped before this group's search had its result
	shared_ptr<PairSampleCounts> sample_counts;
	bool sample_abandoned = false;
	//! Lane mode: the destinations still to find and the distances of those found
	bool lane_mode = false;
	vector<uint32_t> pending_targets;
	TargetDistances target_distance;
	bool track_parents = false;
	vector<uint32_t> parent_vertex;
	vector<uint64_t> parent_edge;
	vector<shared_ptr<DataChunk>> output_chunks;
	//! The group's destinations are searched from both ends, one search each (TryEnableBidirectional for a group
	//! with one destination, EnableSplit for more); a search exists from StartNextPair() to FinishPair() and
	//! replaces the per-vertex arrays below
	bool bidirectional = false;
	//! The destinations in the order they are searched, the next one, and how many this run may search (0: all)
	vector<uint32_t> split_targets;
	idx_t split_next = 0;
	idx_t split_limit = 0;
	shared_ptr<SearchGraphSide> own_side;
	shared_ptr<SearchGraphSide> opposite_side;
	shared_ptr<PairSearchScratchPool> pair_scratch_pool;
	unique_ptr<BidirectionalPairSearch> pair_search;
	//! REACH: the group emits every reached vertex (set by the scheduler)
	bool reach_mode = false;
	idx_t reach_dense_divisor = 0;
	//! REACH: the query's result budget, charged when the reached entries are extracted (null: unbounded)
	shared_ptr<ReachResultBudget> reach_budget;
	//! Set by Start() / ReleaseWorkingSets()
	bool arrays_allocated = false;
	//! Set by ExtractResults(): Distance(), AppendPath() and Reached() answer from the extracted results
	bool results_extracted = false;
	//! Extracted paths: [v0, e0, v1, ...] per destination as (offset, length) into path_values / path_valid
	vector<int64_t> path_values;
	vector<bool> path_valid;
	std::unordered_map<uint32_t, std::pair<idx_t, idx_t>> path_index;
	ReachResult reached;
	//! Bytes the query's reach budget holds for `reached`, returned to it by ReleaseResults()
	idx_t reached_charge = 0;

private:
	//! A frontier this small is cheaper to expand by vertex lookups than by a sweep over the partitions.
	//! Partitions assembled from streaming segments have no row lookup, so they are always swept.
	//! Starts the search from both ends for the next destination; false when none is left for this run, or the
	//! sample it reports to has stopped
	bool StartNextPair() {
		auto limit = split_limit > 0 ? std::min<idx_t>(split_limit, split_targets.size()) : split_targets.size();
		while (split_next < limit) {
			pair_search = make_uniq<BidirectionalPairSearch>(context, own_side, opposite_side,
			                                                 NumericCast<idx_t>(v_size), track_parents, max_depth,
			                                                 sparse_frontier_divisor, pair_scratch_pool);
			if (sample_counts) {
				pair_search->SetSampleCounts(sample_counts);
			}
			if (pair_search->Start(source, split_targets[split_next], worker_count)) {
				return true;
			}
			// Answered without a level (the source itself, an endpoint outside the graph), or the sample has stopped
			if (!FinishPair()) {
				return false;
			}
		}
		return false;
	}

	//! Records the result of the search that ended and goes to the next destination; false when the search was
	//! abandoned (a stopped sample): its destination stays unanswered
	bool FinishPair() {
		search_work += pair_search->Work();
		search_levels += pair_search->Levels();
		if (pair_search->Abandoned()) {
			sample_abandoned = true;
			pair_search.reset();
			return false;
		}
		auto target = split_targets[split_next];
		auto length = pair_search->Length();
		if (concurrent_groups <= 1 && split_targets.size() == 1) {
			// A query of one search reports what it did: levels of both sides, vertices discovered, sweeps
			RecordStrategy(context, "bidirectional_levels", std::to_string(pair_search->Levels()));
			RecordStrategy(context, "bidirectional_discovered", std::to_string(pair_search->Discovered()));
			RecordStrategy(context, "bidirectional_sweeps", std::to_string(pair_search->Sweeps()));
		}
		if (length >= 0) {
			target_distance.Set(target, length);
			if (track_parents) {
				auto offset = path_values.size();
				pair_search->AppendPath(path_values, path_valid);
				path_index[target] = {offset, path_values.size() - offset};
				CountPath(path_values.size() - offset);
			}
		}
		pair_search.reset();
		split_next++;
		return true;
	}

	//! Counts an extracted path of `values` vertices and edges against memory_limit: its values, and its entry in
	//! the index of the group's paths
	void CountPath(idx_t values) {
		static constexpr idx_t PATH_INDEX_ENTRY_BYTES = 64;
		path_memory.Add(values * (sizeof(int64_t) + 1) + PATH_INDEX_ENTRY_BYTES);
	}

	//! Whether the source is one of the group's destinations and must be reached over a cycle (min_depth 1)
	bool SearchesCycle() const {
		return min_depth > 0 && source >= 0 && source < v_size && targets.Contains(NumericCast<uint32_t>(source));
	}

	bool UseSparseExpansion() const {
		if (!row_lookup_available) {
			return false;
		}
		return sparse_frontier_divisor > 0 &&
		       frontier_list.size() * sparse_frontier_divisor < static_cast<idx_t>(v_size);
	}

	void CheckRowLookupAvailable() {
		row_lookup_available = true;
		for (auto &local_csr : local_csrs) {
			if (local_csr && !local_csr->segments.empty()) {
				row_lookup_available = false;
			}
		}
		for (auto &delta : delta_csrs) {
			if (delta && !delta->segments.empty()) {
				row_lookup_available = false;
			}
		}
	}

	void Initialize() {
		if (source < 0 || source >= v_size) {
			return;
		}
		CheckRowLookupAvailable();
		frontier_list.push_back(NumericCast<uint32_t>(source));
		if (min_depth == 0) {
			seen[source].store(1, std::memory_order_relaxed);
			distances[source] = 0;
			if (!targets.Empty() && targets.Contains(NumericCast<uint32_t>(source))) {
				remaining_targets.fetch_sub(1, std::memory_order_relaxed);
			}
		}
		change = !Exhausted();
	}

	//! Chooses the expansion mode of the coming level and resets the shared cursors. For the partition sweep the
	//! frontier vertices are stamped with the level, which replaces a parallel mark and unmark of a membership byte
	//! array (the frontier is at most v_size entries and this runs once per level).
	void PrepareLevel() {
		sparse_expansion = UseSparseExpansion();
		auto partitions = std::max<idx_t>(1, local_csrs.size());
		dense_sub_ranges =
		    worker_count > partitions ? std::min<idx_t>(16, (worker_count + partitions - 1) / partitions) : 1;
		frontier_cursor = 0;
		local_csr_counter = 0;
		if (!sparse_expansion) {
			auto stamp = NumericCast<uint32_t>(iter);
			for (auto vertex : frontier_list) {
				frontier_stamp[vertex] = stamp;
			}
		}
	}

	bool Exhausted() const {
		return (max_depth > 0 && static_cast<idx_t>(iter) > max_depth) ||
		       (!targets.Empty() && remaining_targets.load(std::memory_order_relaxed) <= 0);
	}

	//! Workers for one source: never more than the configured per-batch limit or than there are partitions, and
	//! roughly one per EDGES_PER_WORKER edges so small graphs do not pay for scheduling idle workers
	idx_t ChooseWorkerCount() const {
		static constexpr idx_t EDGES_PER_WORKER = 1 << 16;
		idx_t workers = std::max<idx_t>(1, num_threads);
		// Groups scheduled together share the threads: each gets its slice, down to one worker that runs the
		// whole search without an event per level
		workers = std::max<idx_t>(1, workers / std::max<idx_t>(1, concurrent_groups));
		if (threads_per_batch > 0) {
			workers = std::min<idx_t>(workers, static_cast<idx_t>(threads_per_batch));
		}
		// Not capped by the partition count: the dense sweep splits a partition's rows between workers
		idx_t edge_count = 0;
		for (auto &local_csr : local_csrs) {
			edge_count += local_csr->GetEdgeSize();
		}
		return std::max<idx_t>(1, std::min<idx_t>(workers, (edge_count + EDGES_PER_WORKER - 1) / EDGES_PER_WORKER));
	}

	//! Discovers `target` at the current distance if no other worker did; the first to flip `seen` owns it and,
	//! when paths are requested, records the source vertex and the edge it arrived through
	inline void Relax(idx_t target, uint32_t from, uint64_t packed_edge, idx_t worker_id) {
		if (seen[target].load(std::memory_order_relaxed)) {
			return;
		}
		uint8_t expected = 0;
		if (seen[target].compare_exchange_strong(expected, 1, std::memory_order_relaxed)) {
			distances[target] = iter;
			if (track_parents) {
				parent_vertex[target] = from;
				parent_edge[target] = packed_edge;
			}
			next_lists[worker_id].push_back(NumericCast<uint32_t>(target));
			if (!targets.Empty() && targets.Contains(NumericCast<uint32_t>(target))) {
				remaining_targets.fetch_sub(1, std::memory_order_relaxed);
			}
		}
	}

	inline static bool IsSuppressed(const uint64_t *suppressed_bits, idx_t offset) {
		return suppressed_bits && ((suppressed_bits[offset >> 6] >> (offset & 63)) & 1);
	}

	//! Relaxes the edges of one row of a partition
	inline void RelaxRow(const LocalCSR &local_csr, uint32_t start_edges, uint32_t end_edges,
	                     const uint64_t *suppressed_bits, uint32_t from, idx_t partition_idx, bool is_delta,
	                     idx_t worker_id) {
		for (auto offset = start_edges; offset < end_edges; offset++) {
			if (IsSuppressed(suppressed_bits, offset)) {
				continue;
			}
			Relax(local_csr.e[offset] + local_csr.start_vertex, from, PackEdge(partition_idx, offset, is_delta),
			      worker_id);
		}
	}

	const uint64_t *SuppressedOf(idx_t partition_idx) const {
		return partition_idx < suppressed.size() && suppressed[partition_idx] ? suppressed[partition_idx]->data()
		                                                                      : nullptr;
	}

	//! Sparse expansion: one frontier vertex, looked up in every partition and its delta companion
	void ExpandVertex(idx_t vertex, idx_t worker_id) {
		if (graph->directory && vertex + 1 < graph->directory->offsets.size()) {
			// The partitions that hold edges of the vertex (the directory of the CSR index), then those with a delta
			auto &directory = *graph->directory;
			auto begin = directory.offsets[vertex];
			auto end = directory.offsets[vertex + 1];
			auto from = NumericCast<uint32_t>(vertex);
			uint32_t start_edges;
			uint32_t end_edges;
			for (auto entry = begin; entry < end; entry++) {
				idx_t partition_idx = directory.partitions[entry];
				auto &local_csr = *local_csrs[partition_idx];
				if (local_csr.GetRowEdges(vertex, start_edges, end_edges)) {
					RelaxRow(local_csr, start_edges, end_edges, SuppressedOf(partition_idx), from, partition_idx, false,
					         worker_id);
				}
			}
			for (auto partition_idx : graph->delta_indices) {
				auto &delta = *delta_csrs[partition_idx];
				if (delta.GetRowEdges(vertex, start_edges, end_edges)) {
					RelaxRow(delta, start_edges, end_edges, nullptr, from, partition_idx, true, worker_id);
				}
			}
			return;
		}
		for (idx_t partition_idx = 0; partition_idx < local_csrs.size(); partition_idx++) {
			auto &local_csr = *local_csrs[partition_idx];
			uint32_t start_edges;
			uint32_t end_edges;
			auto from = NumericCast<uint32_t>(vertex);
			if (local_csr.GetRowEdges(vertex, start_edges, end_edges)) {
				RelaxRow(local_csr, start_edges, end_edges, SuppressedOf(partition_idx), from, partition_idx, false,
				         worker_id);
			}
			if (partition_idx < delta_csrs.size() && delta_csrs[partition_idx]) {
				auto &delta = *delta_csrs[partition_idx];
				if (delta.GetRowEdges(vertex, start_edges, end_edges)) {
					RelaxRow(delta, start_edges, end_edges, nullptr, from, partition_idx, true, worker_id);
				}
			}
		}
	}

	bool InFrontier(idx_t vertex) const {
		return frontier_stamp[vertex] == static_cast<uint32_t>(iter);
	}

	//! Dense expansion: the rows of one partition whose source is in the frontier; rows [rows x sub / subs, rows x
	//! (sub + 1) / subs) when the partition is split between tasks
	void ExplorePartition(const LocalCSR &local_csr, const uint64_t *suppressed_bits, idx_t partition_idx,
	                      bool is_delta, idx_t worker_id, idx_t sub = 0, idx_t subs = 1) {
		for (const auto &segment : local_csr.segments) {
			auto rows = segment.source_vertices.size();
			for (idx_t row_idx = rows * sub / subs; row_idx < rows * (sub + 1) / subs; row_idx++) {
				auto source_vertex = segment.source_vertices[row_idx];
				if (!InFrontier(source_vertex)) {
					continue;
				}
				for (auto offset = segment.row_offsets[row_idx]; offset < segment.row_offsets[row_idx + 1]; offset++) {
					// Streaming segments carry no row ids
					Relax(segment.edges[offset] + local_csr.start_vertex, source_vertex, INVALID_EDGE, worker_id);
				}
			}
		}
		if (!local_csr.segments.empty()) {
			return;
		}
		if (local_csr.HasSparseRows()) {
			auto rows = local_csr.source_vertices.size();
			for (idx_t row_idx = rows * sub / subs; row_idx < rows * (sub + 1) / subs; row_idx++) {
				auto source_vertex = local_csr.source_vertices[row_idx];
				if (!InFrontier(source_vertex)) {
					continue;
				}
				RelaxRow(local_csr, local_csr.row_offsets[row_idx], local_csr.row_offsets[row_idx + 1], suppressed_bits,
				         source_vertex, partition_idx, is_delta, worker_id);
			}
			return;
		}
		auto vertices = local_csr.GetVertexSize();
		for (idx_t vertex = vertices * sub / subs; vertex < vertices * (sub + 1) / subs; vertex++) {
			if (!InFrontier(vertex)) {
				continue;
			}
			RelaxRow(local_csr, local_csr.v[vertex].load(std::memory_order_relaxed),
			         local_csr.v[vertex + 1].load(std::memory_order_relaxed), nullptr, NumericCast<uint32_t>(vertex),
			         partition_idx, is_delta, worker_id);
		}
	}

	//! Work over slices of the frontier list, shared between workers through the cursor. A vertex costs a lookup in
	//! each of its partitions by the directory, and in every partition without it
	template <class FUNC>
	void ForEachFrontierSlice(InterruptChecker &interrupt, FUNC &&fn) {
		auto lookups = graph->directory ? 1 : local_csrs.size();
		while (true) {
			auto begin = frontier_cursor.fetch_add(FRONTIER_SLICE);
			if (begin >= frontier_list.size()) {
				break;
			}
			auto end = std::min<idx_t>(frontier_list.size(), begin + FRONTIER_SLICE);
			interrupt.Step((end - begin) * (lookups + 1));
			for (idx_t i = begin; i < end; i++) {
				fn(frontier_list[i]);
			}
		}
	}

	//! duckpgq_path_finding_operator_sparse_frontier_divisor (0: always sweep)
	idx_t sparse_frontier_divisor = 64;
	//! Row ranges per partition in the dense sweep, so that partitions x ranges >= workers
	idx_t dense_sub_ranges = 1;
	static constexpr idx_t FRONTIER_SLICE = 256;

	bool row_lookup_available = true;
	//! The per-vertex arrays below (BytesPerVertex), reserved by AllocateArrays and released with them; the frontier
	//! and the workers' next lists, counted per level as the search discovers vertices; the extracted paths
	DuckPGQMemoryReservation working_memory;
	DuckPGQSteppedMemoryReservation list_memory {context};
	DuckPGQSteppedMemoryReservation path_memory {context};
	//! Visited flags; set with compare-and-swap at discovery
	vector<atomic<uint8_t>> seen;
	//! Level at which a vertex was last in the frontier; only maintained while the dense sweep is used
	vector<uint32_t> frontier_stamp;
	vector<uint32_t> frontier_list;
	vector<vector<uint32_t>> next_lists;
	bool sparse_expansion = true;
	atomic<int64_t> remaining_targets {0};
	atomic<int64_t> local_csr_counter {0};
	atomic<idx_t> frontier_cursor {0};
	int64_t iter;
	bool change;
	idx_t worker_count = 1;
	//! duckpgq_path_finding_operator_threads_per_batch (0: not capped)
	int64_t threads_per_batch = 0;
	//! For the serial step between the levels of several workers (AdvancePhase), which no two threads run at once
	InterruptChecker serial_interrupt {context};
};
} // namespace duckdb
