#include "duckpgq/core/operator/physical_path_finding_operator.hpp"

#include <functional>
#include "duckpgq/core/operator/iterative_length/iterative_length_state.hpp"
#include "duckpgq/core/utils/csr_build.hpp"
#include "duckpgq/core/utils/parallel_for.hpp"
#include "duckpgq/core/operator/phased_kernel_event.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/scalar.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include <duckpgq/core/operator/logical_path_finding_operator.hpp>
#include <duckpgq/core/operator/partitioned_csr_geometry.hpp>

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/hyperloglog.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckpgq/core/operator/bfs_state.hpp"
#include <duckpgq/core/operator/bidirectional_pair_search.hpp>
#include <duckpgq/core/operator/graph_shape_probe.hpp>
#include <duckpgq/core/operator/iterative_length/bidirectional_iterative_length_state.hpp>
#include <duckpgq/core/operator/iterative_length/grouped_iterative_length_event.hpp>
#include <duckpgq/core/operator/iterative_length/iterative_length_state.hpp>
#include <duckpgq/core/operator/iterative_length/push_pull_iterative_length_state.hpp>
#include <duckpgq/core/operator/local_csr/local_csr_event.hpp>
#include <duckpgq/core/option/duckpgq_option.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq_state.hpp>
#include <atomic>
#include <chrono>
#include <unordered_set>
#include <fstream>
#include <mutex>
#include <numeric>
#include <unordered_map>

namespace duckdb {

namespace {

static void UpdatePeak(std::atomic<idx_t> &peak, idx_t value) {
	auto previous = peak.load(std::memory_order_relaxed);
	while (previous < value &&
	       !peak.compare_exchange_weak(previous, value, std::memory_order_relaxed, std::memory_order_relaxed)) {
	}
}

static void SampleCSRBuildMemory(PathFindingGlobalSinkState &gstate) {
	if (!GetPathFindingBenchmarkOption(gstate.context_)) {
		return;
	}
	auto &buffer_manager = BufferManager::GetBufferManager(gstate.context_);
	UpdatePeak(gstate.csr_build_buffer_peak_bytes, buffer_manager.GetUsedMemory());
	UpdatePeak(gstate.csr_build_swap_peak_bytes, buffer_manager.GetUsedSwap());
}

static uint32_t UnpackPartitionedEndpointSource(hash_t endpoint, idx_t radix_bits);

static hash_t PackPartitionedEndpoint(uint32_t source, idx_t partition_idx, uint16_t local_destination,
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

static uint32_t UnpackPartitionedEndpointSource(hash_t endpoint, idx_t radix_bits) {
	auto source_low_bits = 32 - radix_bits;
	auto source_low_mask = (hash_t(1) << source_low_bits) - 1;
	auto source = static_cast<uint32_t>((endpoint >> 16) & source_low_mask);
	if (radix_bits > 0) {
		source |= static_cast<uint32_t>(endpoint >> 48) << source_low_bits;
	}
	return source;
}

} // namespace

void AppendOperatorPhaseTiming(ClientContext &context, const string &phase, idx_t thread_count, idx_t pair_count,
                               idx_t unique_count, idx_t duplicate_count, double time_ms, idx_t memory_bytes) {
	if (!GetPathFindingBenchmarkOption(context)) {
		return;
	}
	// The operator's rows reuse the EdgeCount and PartitionCount columns for the unique and duplicate counts
	AppendPhaseTimingRow(GetPathFindingBenchmarkPrefix(context), phase, "operator", thread_count, pair_count, 0,
	                     unique_count, duplicate_count, time_ms, memory_bytes);
}

namespace {

//! Vertices of the CSR the kernels index, including the two padding vertices
idx_t GetPathFindingVSize(const PathFindingGlobalSinkState &gstate) {
	return gstate.route == PathFindingInputRoute::GLOBAL_CSR ? gstate.csr->vsize : gstate.vertex_count + 2;
}

idx_t GetPathFindingEdgeCount(const PathFindingGlobalSinkState &gstate) {
	switch (gstate.route) {
	case PathFindingInputRoute::GLOBAL_CSR:
		return gstate.csr->e.size();
	case PathFindingInputRoute::CSR_INDEX:
		return gstate.expected_edge_count;
	default:
		return gstate.endpoint_count;
	}
}

void RecordStrategy(ClientContext &context, const string &key, const string &value) {
	GetDuckPGQState(context)->RecordPathFindingStrategy(key, value);
}

const char *OrientationName(PathFindingSearchOrientation orientation) {
	return orientation == PathFindingSearchOrientation::REVERSE ? "reverse" : "forward";
}

void MarkTransientGlobalCSRForDeletion(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	if (gstate.route == PathFindingInputRoute::GLOBAL_CSR) {
		GetDuckPGQState(context)->csr_to_delete.insert(NumericCast<int32_t>(gstate.csr_id));
	}
}

//! The tail of every Finalize phase that scheduled this child's work: the next Finalize call handles the next
//! child, and a global CSR built for this query alone goes with the query
SinkFinalizeType FinishPathFindingChild(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	++gstate.child;
	MarkTransientGlobalCSRForDeletion(gstate, context);
	return SinkFinalizeType::READY;
}

} // namespace

//! The distances of the destinations a source group found. Appended as they are found, sorted by destination once
//! the search is over (Seal) and then looked up by binary search: one array per group. As a hash map this was a node
//! per destination, allocated by the thread that ran the group's wave and freed when the query ended; a query of
//! 2186 groups with 1040 destinations each (BI19 at SF300) spent a third of its time on those nodes, and more when
//! the groups of a wave were not neighbours in the order they are destroyed in.
class TargetDistances {
public:
	void Set(uint32_t target, int64_t distance) {
		entries.emplace_back(target, NumericCast<int32_t>(distance));
		sealed = false;
	}
	void Seal() {
		std::sort(entries.begin(), entries.end());
		sealed = true;
	}
	const vector<std::pair<uint32_t, int32_t>> &Entries() const {
		return entries;
	}
	void Clear() {
		entries.clear();
		sealed = false;
	}
	//! -1 when the destination was not found
	int64_t Find(uint32_t target) const {
		if (!sealed) {
			// Not reached by a search that ends with Seal(): the few entries a group has before it runs
			for (auto &entry : entries) {
				if (entry.first == target) {
					return entry.second;
				}
			}
			return -1;
		}
		auto found = std::lower_bound(entries.begin(), entries.end(), std::make_pair(target, int32_t(-1)));
		return found != entries.end() && found->first == target ? found->second : -1;
	}

private:
	vector<std::pair<uint32_t, int32_t>> entries;
	bool sealed = false;
};

//! The destinations of one source group: a hash set while they are few, a bitmap over the vertex ids once a group
//! targets a large part of the graph (sources x all vertices registers one entry per vertex per group)
class SourceGroupTargets {
public:
	void Reserve(idx_t expected_count, idx_t v_size) {
		if (!use_bits && expected_count * 64 > v_size) {
			use_bits = true;
			bits.assign((v_size + 63) / 64, 0);
			for (auto value : set) {
				bits[value >> 6] |= uint64_t(1) << (value & 63);
			}
			set.clear();
		}
	}

	//! True when the value was not registered before
	bool Insert(uint32_t value) {
		if (use_bits) {
			auto &word = bits[value >> 6];
			auto mask = uint64_t(1) << (value & 63);
			if (word & mask) {
				return false;
			}
			word |= mask;
			count++;
			return true;
		}
		return set.insert(value).second;
	}

	bool Contains(uint32_t value) const {
		if (use_bits) {
			return (bits[value >> 6] >> (value & 63)) & 1;
		}
		return set.count(value) != 0;
	}

	bool Empty() const {
		return use_bits ? count == 0 : set.empty();
	}

	//! Every registered value, in ascending order for the bitmap and in set order otherwise
	template <class FUNC>
	void ForEach(FUNC &&fn) const {
		if (use_bits) {
			for (idx_t word_idx = 0; word_idx < bits.size(); word_idx++) {
				auto word = bits[word_idx];
				while (word) {
					auto bit = static_cast<idx_t>(__builtin_ctzll(word));
					fn(NumericCast<uint32_t>(word_idx * 64 + bit));
					word &= word - 1;
				}
			}
			return;
		}
		for (auto value : set) {
			fn(value);
		}
	}

	void Release() {
		std::unordered_set<uint32_t>().swap(set);
		vector<uint64_t>().swap(bits);
		use_bits = false;
		count = 0;
	}

private:
	std::unordered_set<uint32_t> set;
	vector<uint64_t> bits;
	bool use_bits = false;
	idx_t count = 0;
};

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
	//! query (a copy of the three lists per group, each entry a reference count shared by every thread building
	//! groups, was 15% of the CPU time of 65,536 pairs on wiki-Talk; 3 Dec)
	SourceGroupedIterativeLengthState(ClientContext &context_p, int64_t source_p, shared_ptr<SearchGraphSide> graph_p,
	                                  idx_t num_threads_p, int64_t v_size_p, const PathFindingSettings &settings,
	                                  bool lane_mode_p = false)
	    : context(context_p), source(source_p), graph(std::move(graph_p)), local_csrs(graph->csrs),
	      delta_csrs(graph->delta_csrs), suppressed(graph->suppressed), num_threads(num_threads_p), v_size(v_size_p),
	      iter(1), change(false), lane_mode(lane_mode_p) {
		// The per-vertex arrays are allocated in Start() and freed in Finished(), once the results of the group's
		// pairs have been extracted (29 Oct: a many-source path query held every search's arrays from the scheduler's
		// start to the result scatter, 72 GiB for BI19 at SF300)
		benchmark_enabled = settings.benchmark_enabled;
		reach_dense_divisor = settings.reach_dense_divisor;
		benchmark_output_prefix = settings.benchmark_output_prefix;
		target_early_termination = settings.target_early_termination;
		sparse_frontier_divisor = settings.sparse_frontier_divisor;
		threads_per_batch = settings.threads_per_batch;
	}

	//! ---- PhasedKernel
	//! Bytes of the per-vertex arrays of one search: distances, seen, frontier stamp, and the parents for paths
	static idx_t BytesPerVertex(bool paths) {
		return sizeof(int64_t) + sizeof(uint8_t) + sizeof(uint32_t) + (paths ? sizeof(uint32_t) + sizeof(uint64_t) : 0);
	}

	bool Start() override {
		phase_start_time = std::chrono::steady_clock::now();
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

	void RunPhase(idx_t worker_id) override {
		if (worker_count == 1) {
			// A single worker runs the whole search in this task: with many groups in flight (one per source) the
			// event per level would cost more than the level itself
			while (true) {
				RunLevel(0);
				if (!AdvanceLevel()) {
					return;
				}
			}
		}
		RunLevel(worker_id);
	}

	bool AdvancePhase() override {
		if (worker_count == 1) {
			return false; // the levels were advanced inside RunPhase
		}
		return AdvanceLevel();
	}

	//! ---- Search from both ends
	//! Called by the scheduler once the group's destinations are registered: a group with exactly one destination
	//! is searched from both ends over `opposite`, the partitions of the other direction (BidirectionalPairSearch).
	//! False when the group keeps the search from its source: several destinations, a search that must not stop at
	//! the destination, or partitions without row lookup.
	//! own, opposite: the two directions of the graph, shared by the searches of the query and checked for row lookup
	//! by the scheduler; pool: the seen bitmaps the query's searches pass on
	bool TryEnableBidirectional(const shared_ptr<SearchGraphSide> &own, const shared_ptr<SearchGraphSide> &opposite,
	                            const shared_ptr<PairSearchScratchPool> &pool) {
		if (lane_mode || reach_mode || !target_early_termination ||
		    remaining_targets.load(std::memory_order_relaxed) != 1) {
			return false;
		}
		own_side = own;
		opposite_side = opposite;
		pair_scratch_pool = pool;
		bidirectional = true;
		return true;
	}

	//! The parallel part of one level on one worker
	void RunLevel(idx_t worker_id) {
		if (pair_search) {
			pair_search->RunLevel(worker_id);
			return;
		}
		if (sparse_expansion) {
			ForEachFrontierSlice([&](uint32_t vertex) { ExpandVertex(vertex, worker_id); });
			return;
		}
		// Dense sweep tasks are (partition, row range): discovery is a compare-and-swap, so a partition's rows can be
		// split between workers when there are fewer partitions than workers (coarse geometry, W32)
		auto task_count = static_cast<int64_t>(local_csrs.size() * dense_sub_ranges);
		while (true) {
			auto task_idx = local_csr_counter.fetch_add(1);
			if (task_idx >= task_count) {
				break;
			}
			auto partition_idx = task_idx / static_cast<int64_t>(dense_sub_ranges);
			auto sub_idx = static_cast<idx_t>(task_idx % static_cast<int64_t>(dense_sub_ranges));
			ExplorePartition(*local_csrs[partition_idx], SuppressedOf(partition_idx), partition_idx, false, worker_id,
			                 sub_idx, dense_sub_ranges);
			if (partition_idx < static_cast<int64_t>(delta_csrs.size()) && delta_csrs[partition_idx]) {
				ExplorePartition(*delta_csrs[partition_idx], nullptr, partition_idx, true, worker_id, sub_idx,
				                 dense_sub_ranges);
			}
		}
	}

	//! The serial step between levels: the next frontier is the union of what every worker discovered
	bool AdvanceLevel() {
		if (pair_search) {
			if (pair_search->AdvanceLevel()) {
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
		auto phase_end_time = std::chrono::steady_clock::now();
		auto time_ms = std::chrono::duration<double, std::milli>(phase_end_time - phase_start_time).count();
		// From Start() to here on the search's workers (one when the searches of a round fill the threads)
		thread_seconds = time_ms / 1000.0 * static_cast<double>(std::max<idx_t>(1, worker_count));
		if (!benchmark_enabled) {
			return;
		}
		idx_t output_count = 0;
		for (auto &chunk : output_chunks) {
			output_count += chunk->size();
		}
		// Report the workers that actually ran: small graphs have fewer partitions than configured threads
		AppendOperatorPhaseTiming(context, "source_group_bfs", worker_count, output_count, v_size - 2,
		                          local_csrs.size(), time_ms, 0);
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
		if (reach_mode) {
			idx_t count = 0;
			int64_t max_distance = 0;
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
				}
				reached.distances = ZeroedBytes(vertices);
				for (int64_t v = 0; v < v_size; v++) {
					if (distances[v] >= 0) {
						reached.distances.data[v] = static_cast<uint8_t>(distances[v] + 1);
					}
				}
			} else {
				if (reach_budget) {
					reach_budget->Charge(count * sizeof(ReachedEntry));
				}
				reached.entries.reserve(count);
				for (int64_t v = 0; v < v_size; v++) {
					if (distances[v] >= 0) {
						reached.entries.push_back({NumericCast<uint32_t>(v), NumericCast<int32_t>(distances[v])});
					}
				}
			}
		} else {
			auto identity = [](uint32_t id) { return static_cast<int64_t>(id); };
			targets.ForEach([&](uint32_t target) {
				auto distance = distances[target];
				if (distance < 0) {
					return;
				}
				target_distance.Set(target, distance);
				if (track_parents) {
					auto offset = path_values.size();
					WalkPath(target, identity, path_values, path_valid);
					path_index[target] = {offset, path_values.size() - offset};
				}
			});
		}
		targets.Release();
		results_extracted = true;
	}

	bool ResultsExtracted() const {
		return results_extracted;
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
		while (static_cast<int64_t>(current) != source) {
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
	void SetReached(ReachResult result) {
		reached = std::move(result);
		results_extracted = true;
	}

	//! Frees the extracted results once the scatter has emitted them (REACH mode)
	void ReleaseResults() {
		reached.Release();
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
	bool LaneMode() const {
		return lane_mode;
	}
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
		if (lane_mode || reach_mode || track_parents || !target_early_termination ||
		    remaining_targets.load(std::memory_order_relaxed) < 1) {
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

	//! A group built as a lane becomes a search of the per-source kernel (pairs trial: the groups of the sample, and
	//! every unfinished group when the trial wave was abandoned): its destinations, pending or found by an abandoned
	//! wave, become the destination set of the search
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
	const std::vector<shared_ptr<LocalCSR>> &local_csrs;
	//! Index snapshot overlay aligned with local_csrs (empty for a plain CSR), see BFSState
	const std::vector<shared_ptr<LocalCSR>> &delta_csrs;
	const std::vector<shared_ptr<vector<uint64_t>>> &suppressed;
	idx_t num_threads;
	int64_t v_size;
	vector<int64_t> distances;
	//! Stop after this many iterations (0 = unbounded) or once every destination of the group has been reached
	idx_t max_depth = 0;
	//! Source groups scheduled together with this one (they share the threads), set by the scheduler
	idx_t concurrent_groups = 1;
	SourceGroupTargets targets;
	//! Thread time of the search, set by Finished() (the pairs trial sums it over its sample)
	double thread_seconds = 0;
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

private:
	//! A frontier this small is cheaper to expand by vertex lookups than by a sweep over the partitions.
	//! Partitions assembled from streaming segments have no row lookup, so they are always swept.
	//! Starts the search from both ends for the next destination; false when none is left for this run, or the
	//! sample it reports to has stopped
	bool StartNextPair() {
		auto limit = split_limit > 0 ? std::min<idx_t>(split_limit, split_targets.size()) : split_targets.size();
		while (split_next < limit) {
			pair_search = make_uniq<BidirectionalPairSearch>(own_side, opposite_side, NumericCast<idx_t>(v_size),
			                                                 track_parents, max_depth, sparse_frontier_divisor,
			                                                 pair_scratch_pool);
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
			}
		}
		pair_search.reset();
		split_next++;
		return true;
	}

	bool UseSparseExpansion() const {
		if (!row_lookup_available) {
			return false;
		}
		return sparse_frontier_divisor > 0 && frontier_list.size() * sparse_frontier_divisor < static_cast<idx_t>(v_size);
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
		seen[source].store(1, std::memory_order_relaxed);
		distances[source] = 0;
		frontier_list.push_back(NumericCast<uint32_t>(source));
		if (!targets.Empty() && targets.Contains(NumericCast<uint32_t>(source))) {
			remaining_targets.fetch_sub(1, std::memory_order_relaxed);
		}
		change = !Exhausted();
	}

	//! Chooses the expansion mode of the coming level and resets the shared cursors. For the partition sweep the
	//! frontier vertices are stamped with the level, which replaces a parallel mark and unmark of a membership byte
	//! array (the frontier is at most v_size entries and this runs once per level).
	void PrepareLevel() {
		sparse_expansion = UseSparseExpansion();
		auto partitions = std::max<idx_t>(1, local_csrs.size());
		dense_sub_ranges = worker_count > partitions ? std::min<idx_t>(16, (worker_count + partitions - 1) / partitions) : 1;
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
		       (target_early_termination && !targets.Empty() && remaining_targets.load(std::memory_order_relaxed) <= 0);
	}

	//! Workers for one source: never more than the configured per-batch limit or than there are partitions, and
	//! roughly one per EDGES_PER_WORKER edges so small graphs do not pay for scheduling idle workers
	idx_t ChooseWorkerCount() const {
		static constexpr idx_t EDGES_PER_WORKER = 1 << 16;
		idx_t workers = std::max<idx_t>(1, num_threads);
		// Groups scheduled together share the threads: each gets its slice, down to one worker that runs the
		// whole search without an event per level (1024 sources x all vertices at SF10: 13.6 s -> see plan)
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

	//! Work over slices of the frontier list, shared between workers through the cursor
	template <class FUNC>
	void ForEachFrontierSlice(FUNC &&fn) {
		while (true) {
			auto begin = frontier_cursor.fetch_add(FRONTIER_SLICE);
			if (begin >= frontier_list.size()) {
				break;
			}
			auto end = std::min<idx_t>(frontier_list.size(), begin + FRONTIER_SLICE);
			for (idx_t i = begin; i < end; i++) {
				fn(frontier_list[i]);
			}
		}
	}

	//! experimental_path_finding_operator_sparse_frontier_divisor (0: always sweep)
	idx_t sparse_frontier_divisor = 64;
	//! Row ranges per partition in the dense sweep, so that partitions x ranges >= workers
	idx_t dense_sub_ranges = 1;
	//! experimental_path_finding_operator_target_early_termination
	bool target_early_termination = true;
	static constexpr idx_t FRONTIER_SLICE = 256;

	bool row_lookup_available = true;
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
	bool benchmark_enabled;
	string benchmark_output_prefix;
	//! experimental_path_finding_operator_threads_per_batch (0: not capped)
	int64_t threads_per_batch = 0;
	std::chrono::steady_clock::time_point phase_start_time;
};

namespace {

struct PairKey {
	bool src_valid;
	bool dst_valid;
	int64_t src;
	int64_t dst;

	bool operator==(const PairKey &other) const {
		return src_valid == other.src_valid && dst_valid == other.dst_valid && src == other.src && dst == other.dst;
	}
};

struct PairKeyHash {
	size_t operator()(const PairKey &key) const {
		auto result = std::hash<int64_t> {}(key.src);
		result ^= std::hash<int64_t> {}(key.dst) + 0x9e3779b97f4a7c15ULL + (result << 6) + (result >> 2);
		result ^= std::hash<bool> {}(key.src_valid) + 0x9e3779b97f4a7c15ULL + (result << 6) + (result >> 2);
		result ^= std::hash<bool> {}(key.dst_valid) + 0x9e3779b97f4a7c15ULL + (result << 6) + (result >> 2);
		return result;
	}
};

PairKey GetPairKey(const UnifiedVectorFormat &src_format, const UnifiedVectorFormat &dst_format,
                   const int64_t *src_data, const int64_t *dst_data, idx_t row) {
	auto src_idx = src_format.sel->get_index(row);
	auto dst_idx = dst_format.sel->get_index(row);
	bool src_valid = src_format.validity.RowIsValid(src_idx);
	bool dst_valid = dst_format.validity.RowIsValid(dst_idx);
	return {src_valid, dst_valid, src_valid ? src_data[src_idx] : 0, dst_valid ? dst_data[dst_idx] : 0};
}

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
	for (idx_t row = 0; row < output_pairs.size(); row++) {
		search_pairs->data[0].SetValue(row, output_pairs.GetValue(1, row));
		search_pairs->data[1].SetValue(row, output_pairs.GetValue(0, row));
	}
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

//! Only the legacy CSR inputs build reverse partitions; endpoint inputs and cached indexes are forward-only, so a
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

//! The snapshot overlay that goes with the partitions of the search orientation
static const std::vector<shared_ptr<LocalCSR>> &SearchDeltaCSRs(const PathFindingGlobalSinkState &gstate) {
	auto &state = *gstate.local_csr_state;
	return gstate.search_orientation == PathFindingSearchOrientation::REVERSE ? state.reverse_partition_delta_csrs
	                                                                           : state.partition_delta_csrs;
}

static const std::vector<shared_ptr<vector<uint64_t>>> &SearchSuppressed(const PathFindingGlobalSinkState &gstate) {
	auto &state = *gstate.local_csr_state;
	return gstate.search_orientation == PathFindingSearchOrientation::REVERSE ? state.reverse_partition_suppressed
	                                                                           : state.partition_suppressed;
}

static PathFindingSearchOrientation ChooseSupportedSearchOrientation(const PathFindingGlobalSinkState &gstate,
                                                                     ClientContext &context) {
	if (!CanSearchInReverse(gstate) || gstate.mode == PathFindingOperatorMode::SHORTEST_PATH ||
	    gstate.mode == PathFindingOperatorMode::REACH) {
		return PathFindingSearchOrientation::FORWARD;
	}
	return ChooseSearchOrientation(gstate.pair_stats, gstate.mode, context);
}

//! Maps the pair keys of an index-backed query to the epoch's dense vertex ids in place; unknown keys become NULL
//! (unreachable). The hidden pair columns are never returned to the user, so overwriting them is safe.
void TranslatePairKeysInPlace(const CSRIndexSnapshot &snapshot, DataChunk &pairs) {
	for (idx_t column_idx = 0; column_idx < 2; column_idx++) {
		auto &column = pairs.data[column_idx];
		column.Flatten(pairs.size());
		auto values = FlatVector::GetDataMutable<int64_t>(column);
		auto &validity = FlatVector::ValidityMutable(column);
		for (idx_t row = 0; row < pairs.size(); row++) {
			if (!validity.RowIsValid(row)) {
				continue;
			}
			auto id = snapshot.Lookup(values[row]);
			if (id == DConstants::INVALID_INDEX) {
				validity.SetInvalid(row);
			} else {
				values[row] = NumericCast<int64_t>(id);
			}
		}
	}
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

void AccumulatePairStats(DataChunk &chunk, PathFindingPairStats &stats, HyperLogLog &distinct_srcs,
                         HyperLogLog &distinct_dsts) {
	UnifiedVectorFormat src_format;
	UnifiedVectorFormat dst_format;
	chunk.data[0].ToUnifiedFormat(src_format);
	chunk.data[1].ToUnifiedFormat(dst_format);
	auto src_data = UnifiedVectorFormat::GetData<int64_t>(src_format);
	auto dst_data = UnifiedVectorFormat::GetData<int64_t>(dst_format);

	for (idx_t row = 0; row < chunk.size(); row++) {
		auto src_idx = src_format.sel->get_index(row);
		auto dst_idx = dst_format.sel->get_index(row);
		bool src_valid = src_format.validity.RowIsValid(src_idx);
		bool dst_valid = dst_format.validity.RowIsValid(dst_idx);
		stats.pair_count++;
		if (!src_valid || !dst_valid) {
			stats.null_pair_count++;
			continue;
		}
		auto src = src_data[src_idx];
		auto dst = dst_data[dst_idx];
		if (!stats.src_value_initialized) {
			stats.src_value_initialized = true;
			stats.single_src = src;
		} else if (stats.single_src != src) {
			stats.all_src_equal = false;
		}
		if (!stats.dst_value_initialized) {
			stats.dst_value_initialized = true;
			stats.single_dst = dst;
		} else if (stats.single_dst != dst) {
			stats.all_dst_equal = false;
		}
		distinct_srcs.InsertElement(Hash(src));
		distinct_dsts.InsertElement(Hash(dst));
		if (src == dst) {
			stats.self_pair_count++;
		}
	}
}

//! Merges the statistics of a pair subset into `into`
void MergePairStats(PathFindingPairStats &into, const PathFindingPairStats &other) {
	into.pair_count += other.pair_count;
	into.null_pair_count += other.null_pair_count;
	into.self_pair_count += other.self_pair_count;
	if (other.src_value_initialized) {
		if (!into.src_value_initialized) {
			into.src_value_initialized = true;
			into.single_src = other.single_src;
			into.all_src_equal = other.all_src_equal;
		} else {
			into.all_src_equal = into.all_src_equal && other.all_src_equal && into.single_src == other.single_src;
		}
	}
	if (other.dst_value_initialized) {
		if (!into.dst_value_initialized) {
			into.dst_value_initialized = true;
			into.single_dst = other.single_dst;
			into.all_dst_equal = other.all_dst_equal;
		} else {
			into.all_dst_equal = into.all_dst_equal && other.all_dst_equal && into.single_dst == other.single_dst;
		}
	}
}

void FinalizePairStats(PathFindingGlobalSinkState &gstate, PathFindingPairStats stats, const HyperLogLog &distinct_srcs,
                       const HyperLogLog &distinct_dsts) {
	stats.distinct_src_count = distinct_srcs.Count();
	stats.distinct_dst_count = distinct_dsts.Count();
	gstate.pair_stats = stats;
}

void ConfigureLocalCSRStateForMode(LocalCSRState &local_csr_state, PathFindingOperatorMode mode) {
	switch (mode) {
	case PathFindingOperatorMode::BIDIRECTIONAL_ITERATIVE_LENGTH:
		local_csr_state.build_reverse_csr = true;
		local_csr_state.finalize_sparse_rows = false;
		break;
	case PathFindingOperatorMode::PUSH_PULL_ITERATIVE_LENGTH:
		local_csr_state.build_pull_csr = true;
		break;
	default:
		break;
	}
}

//! Uses the CSR index snapshot when the query has one; otherwise the CSR is built for this query
bool TryLoadPartitionedCSR(PathFindingGlobalSinkState &gstate, LocalCSRState &local_csr_state, ClientContext &context) {
	if (gstate.index_snapshot) {
		local_csr_state.partition_csrs = gstate.index_snapshot->partitions;
		local_csr_state.partition_delta_csrs = gstate.index_snapshot->delta_partitions;
		local_csr_state.partition_suppressed = gstate.index_snapshot->suppressed;
		if (!gstate.index_snapshot->reverse_partitions.empty()) {
			// A stored reverse side (or the undirected index's alias of the forward side) with its own overlay
			local_csr_state.reverse_partition_csrs = gstate.index_snapshot->reverse_partitions;
			local_csr_state.reverse_partition_delta_csrs = gstate.index_snapshot->reverse_delta_partitions;
			local_csr_state.reverse_partition_suppressed = gstate.index_snapshot->reverse_suppressed;
		} else if (gstate.symmetric_edges) {
			local_csr_state.reverse_partition_csrs = local_csr_state.partition_csrs;
			local_csr_state.reverse_partition_delta_csrs = local_csr_state.partition_delta_csrs;
			local_csr_state.reverse_partition_suppressed = local_csr_state.partition_suppressed;
		}
		local_csr_state.loaded_from_cache = true;
		RecordStrategy(context, "csr", "index");
		return true;
	}
	local_csr_state.build_timing_started = true;
	local_csr_state.build_start_time = std::chrono::steady_clock::now();
	RecordStrategy(context, "csr", "built");
	return false;
}

//! Records how long this query spent building its CSR, once the build events have finished
void RecordPartitionedCSRBuild(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	auto &local_csr_state = *gstate.local_csr_state;
	if (local_csr_state.loaded_from_cache || !local_csr_state.build_timing_started) {
		return;
	}
	local_csr_state.build_timing_started = false;
	auto build_end_time = std::chrono::steady_clock::now();
	auto build_ms =
	    std::chrono::duration<double, std::milli>(build_end_time - local_csr_state.build_start_time).count();
	AppendOperatorPhaseTiming(context, "partitioned_csr_build", gstate.num_threads, gstate.pair_stats.pair_count,
	                          GetPathFindingEdgeCount(gstate), local_csr_state.partition_csrs.size(), build_ms, 0);
}

shared_ptr<BFSState> CreateBFSStateForMode(const PathFindingGlobalSinkState &gstate,
                                           const shared_ptr<PathFindingBatch> &batch, ClientContext &context) {
	auto &local_csr_state = *gstate.local_csr_state;
	auto num_threads = gstate.num_threads;
	auto vsize = GetPathFindingVSize(gstate);
	switch (gstate.mode) {
	case PathFindingOperatorMode::ITERATIVE_LENGTH:
		if (gstate.search_orientation == PathFindingSearchOrientation::REVERSE) {
			return make_shared_ptr<IterativeLengthState>(batch, local_csr_state.reverse_partition_csrs, num_threads,
			                                             context, vsize, gstate.settings);
		}
		return make_shared_ptr<IterativeLengthState>(batch, local_csr_state.partition_csrs, num_threads, context,
		                                             vsize, gstate.settings);
	case PathFindingOperatorMode::PUSH_PULL_ITERATIVE_LENGTH:
		return make_shared_ptr<PushPullIterativeLengthState>(
		    batch, local_csr_state.partition_csrs, local_csr_state.pull_partition_csrs, num_threads, context, vsize);
	case PathFindingOperatorMode::BIDIRECTIONAL_ITERATIVE_LENGTH:
		return make_shared_ptr<BidirectionalIterativeLengthState>(
		    batch, local_csr_state.partition_csrs, local_csr_state.reverse_partition_csrs, num_threads, context, vsize);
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
		shared_ptr<Event> complete_event = after;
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
//! events before it measured (the pairs trial of SourceGroupedScheduleEvent)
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

//! The grouped scheduler runs every MS-BFS query unless switched off (per-batch events, the microbenchmark
//! baseline); see AppendGroupedKernelEvents for its rule
bool ShouldUseGroupedIterativeLengthBatches(PathFindingGlobalSinkState &gstate, ClientContext &context,
                                            idx_t batch_count) {
	if (batch_count == 0 || gstate.mode != PathFindingOperatorMode::ITERATIVE_LENGTH ||
	    !GetPathFindingGroupedBatches(context)) {
		return false;
	}
	return true;
}

bool ShouldUseSourceGroupedIterativeLength(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	if (gstate.mode == PathFindingOperatorMode::SHORTEST_PATH ||
	    gstate.mode == PathFindingOperatorMode::REACH) {
		// Paths need parent pointers per vertex, which only the per-source kernel keeps; reach emits what each
		// source group reaches (per-source searches, or lane waves beyond the few-sources limit)
		return true;
	}
	auto ratio = GetPathFindingSourceGroupRatio(context);
	// Pairs with a NULL endpoint (a key absent from the graph) are answered NULL without joining a group
	if (gstate.mode != PathFindingOperatorMode::ITERATIVE_LENGTH || ratio <= 0) {
		return false;
	}
	auto distinct_search_sources = gstate.search_orientation == PathFindingSearchOrientation::REVERSE
	                                   ? gstate.pair_stats.distinct_dst_count
	                                   : gstate.pair_stats.distinct_src_count;
	if (distinct_search_sources == 0) {
		return false;
	}
	// Lengths always group by source (29 Oct): a few sources run the per-source frontier kernel, more run as MS-BFS
	// waves of one lane per source with its destination list (SourceGroupedScheduleEvent). A pair whose source is
	// unique is a lane with one destination, the same per-level work as the former lanes-per-pair batches. Those
	// batches remain behind source_group_ratio <= 0 (the microbenchmark switch no_source_grouping) and for the
	// push-pull and bidirectional variants.
	return true;
}

bool TryGetExactSingleSearchSource(const PathFindingGlobalSinkState &gstate, int64_t &source) {
	if (gstate.pair_stats.pair_count == 0 || gstate.pair_stats.null_pair_count != 0) {
		return false;
	}
	if (gstate.search_orientation == PathFindingSearchOrientation::REVERSE) {
		if (!gstate.pair_stats.dst_value_initialized || !gstate.pair_stats.all_dst_equal) {
			return false;
		}
		source = gstate.pair_stats.single_dst;
		return true;
	}
	if (!gstate.pair_stats.src_value_initialized || !gstate.pair_stats.all_src_equal) {
		return false;
	}
	source = gstate.pair_stats.single_src;
	return true;
}


//! One MS-BFS wave whose lanes are source groups (Then et al.): lane i starts at group i's source and carries that
//! group's destination list; after every check phase each lane records the level of the destinations it has newly
//! reached and a lane with none left stops propagating. BI19 at SF300 (1.4K sources x 1.7K destinations each) is
//! three waves instead of 1.4K single-source searches or 4.6K lane-per-pair waves.
class LaneWaveState : public IterativeLengthState {
public:
	LaneWaveState(vector<shared_ptr<SourceGroupedIterativeLengthState>> groups_p,
	              std::vector<shared_ptr<LocalCSR>> &local_csrs_p, idx_t num_threads_p, ClientContext &context_p,
	              int64_t vsize_p, const PathFindingSettings &settings)
	    : IterativeLengthState(MakeLaneBatch(groups_p, context_p), local_csrs_p, num_threads_p, context_p, vsize_p,
	                           settings),
	      groups(std::move(groups_p)) {
		SetTimingLabel("bfs_lane_wave");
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
			// The source reaches itself at distance 0
			auto self = std::find(pending.begin(), pending.end(), NumericCast<uint32_t>(group.source));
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
	static shared_ptr<PathFindingBatch> MakeLaneBatch(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &groups,
	                                                  ClientContext &context) {
		auto chunk = make_shared_ptr<DataChunk>();
		chunk->Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT});
		auto src = FlatVector::GetDataMutable<int64_t>(chunk->data[0]);
		auto dst = FlatVector::GetDataMutable<int64_t>(chunk->data[1]);
		for (idx_t i = 0; i < groups.size(); i++) {
			src[i] = groups[i]->source;
			dst[i] = groups[i]->source;
		}
		chunk->SetCardinality(groups.size());
		return make_shared_ptr<PathFindingBatch>(chunk, chunk, 0);
	}

	vector<shared_ptr<SourceGroupedIterativeLengthState>> groups;
};

//! The reach mode (sources x all) as one lane wave: lane i is source group i with no destination list; it stays
//! active until a level reaches nothing new or the depth bound is hit. The check phase records every newly reached
//! (vertex, level) of every lane into the worker's buffers (IterativeLengthState::reach_recorder), and the COLLECT
//! phase at the end of the wave hands every lane its entries in parallel: at SF300 1024 sources reach 530M vertices,
//! so nothing per entry runs in the serial step. The result equals the per-source route's: the source itself at
//! distance 0, levels 1..max_depth, an out-of-range source reaching nothing.
class ReachLaneWaveState : public LaneWaveState {
public:
	ReachLaneWaveState(vector<shared_ptr<SourceGroupedIterativeLengthState>> groups_p,
	                   std::vector<shared_ptr<LocalCSR>> &local_csrs_p, idx_t num_threads_p, ClientContext &context_p,
	                   int64_t vsize_p, const PathFindingSettings &settings, shared_ptr<ReachResultBudget> budget_p)
	    : LaneWaveState(std::move(groups_p), local_csrs_p, num_threads_p, context_p, vsize_p, settings) {
		reach_recorder = make_uniq<LaneReachRecorder>();
		reach_recorder->budget = std::move(budget_p);
		SetTimingLabel("bfs_reach_wave");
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
	void RunCollect(idx_t worker_id) override {
		auto workers = WorkerCount();
		for (idx_t lane = worker_id; lane < groups.size() && lane < LANE_LIMIT; lane += workers) {
			auto &group = *groups[lane];
			bool in_range = IsVertexInRange(group.source);
			group.SetReached(reach_recorder->Take(lane, in_range ? NumericCast<idx_t>(group.source) : 0, in_range));
		}
	}
};

//! Worker-group events (GroupedIterativeLengthKernel) over lane-kernel states: the MS-BFS batches of a pair list or
//! the lane waves of a source-grouped query (29 Oct: waves used to start all at once as independent events, each
//! with its own working set and a task per thread; through the controller their memory and tasks are bounded like
//! the batches'). prefix names the strategy keys ("" for batches, "wave_" for waves).
void AppendGroupedKernelEvents(PathFindingGlobalSinkState &gstate, vector<shared_ptr<IterativeLengthState>> states,
                               idx_t partitions, Pipeline &pipeline, const PhysicalPathFinding &op,
                               ClientContext &context, const string &prefix, vector<shared_ptr<Event>> &batch_events) {
	// Grouped scheduling (W31): min(batches, threads) worker groups, each running one batch at a time on a reusable
	// working set; a group's level runs on its share of the threads, each split into one task per task_edges edges
	// of the graph (at most the threads in all), so a large graph pools the tasks of all groups in the executor
	// while a small graph keeps one task per group (fixed windows of 8, 16 and 32 groups were within 2% at SF100
	// and SF300 and the former throughput ramp cost the remaining 5% against per-batch events, 27 Oct).
	// max_concurrent_batches > 0 fixes the window, threads_per_batch > 0 the tasks per group (microbenchmarks).
	auto threads = std::max<idx_t>(1, gstate.num_threads);
	// The working-set cap (a quarter of memory_limit unless set) bounds the live groups: on graph500-24 one working
	// set is 1.7 GB, so 32 groups would be 54 GB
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
	               std::to_string(static_cast<idx_t>(gstate.settings.working_set_cap / (1024 * 1024))));
	if (!grouped_batches->states.empty()) {
		auto &first = *grouped_batches->states.front();
		RecordStrategy(context, prefix + "bitmap_filter", first.bitmap_filter ? "on" : "off");
		RecordStrategy(context, prefix + "sparse_level_divisor", std::to_string(first.sparse_level_divisor));
		if (first.explore_variant != ExploreVariant::PARTITIONED) {
			RecordStrategy(context, prefix + "explore_variant", GetPathFindingExploreVariant(context));
		}
	}
	for (idx_t group = 0; group < groups; group++) {
		auto kernel = make_shared_ptr<GroupedIterativeLengthKernel>(grouped_batches);
		batch_events.push_back(make_shared_ptr<PhasedKernelEvent>(std::move(kernel), pipeline, op));
	}
}

//! Returns the batch events to register, or an empty vector when a single grouped event was inserted directly.
vector<shared_ptr<Event>> CreatePathFindingBatchEvents(PathFindingGlobalSinkState &gstate,
                                                       vector<shared_ptr<PathFindingBatch>> &batches,
                                                       Pipeline &pipeline, Event &event, const PhysicalPathFinding &op,
                                                       ClientContext &context) {
	vector<shared_ptr<Event>> batch_events;
	RecordStrategy(context, "batches", std::to_string(batches.size()));
	if (!ShouldUseGroupedIterativeLengthBatches(gstate, context, batches.size())) {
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
		iterative_states.push_back(state);
		gstate.bfs_states.push_back(state);
	}
	AppendGroupedKernelEvents(gstate, std::move(iterative_states), partition_csrs.size(), pipeline, op, context, "",
	                          batch_events);
	return batch_events;
}

//! The per-source searches of one query and how many run at once (29 Oct): a round kernel claims the next search
//! when its current one ends, so at most `in_flight` searches hold their per-vertex arrays, chosen so that the
//! arrays fit the working-set cap (at least one search, at most one per thread); the threads are divided
//! over the searches in flight (SourceGroupedIterativeLengthState::concurrent_groups).
class BothEndsLaneWave;

//! One side of a wave of lanes searched from both ends: an ordinary lane wave (sparse and dense levels, sparse check)
//! whose lane i starts at starts[i], the source of pair i on the forward side and its destination on the other.
//! What a lane looks for is not a destination list but the other side's reached set: after every level the wave
//! compares what this side newly reached with what the other side has seen (BothEndsLaneWave::AfterLevel).
class BothEndsSideState : public IterativeLengthState {
public:
	BothEndsSideState(vector<int64_t> starts_p, std::vector<shared_ptr<LocalCSR>> &local_csrs_p, idx_t num_threads_p,
	                  ClientContext &context_p, int64_t vsize_p, const PathFindingSettings &settings,
	                  BothEndsLaneWave &wave_p)
	    : IterativeLengthState(MakeBatch(starts_p, context_p), local_csrs_p, num_threads_p, context_p, vsize_p,
	                           settings),
	      starts(std::move(starts_p)), wave(wave_p) {
		SetTimingLabel("bfs_both_ends_side");
	}

	void AssignLanes() override {
		seen_mask.set();
		active = 0;
		for (idx_t lane = 0; lane < LANE_LIMIT; lane++) {
			lane_to_num[lane] = -1;
			lane_active[lane] = false;
		}
		for (idx_t lane = 0; lane < starts.size() && lane < LANE_LIMIT; lane++) {
			if (starts[lane] < 0) {
				continue; // a pair that needs no search
			}
			lane_to_num[lane] = NumericCast<int64_t>(lane);
			lane_active[lane] = true;
			active++;
			seen_mask[lane] = false;
		}
		started_searches = pairs->size();
	}

	void MarkLaneSources() override {
		for (idx_t lane = 0; lane < starts.size() && lane < LANE_LIMIT; lane++) {
			if (!lane_active[lane]) {
				continue;
			}
			auto start = starts[lane];
			visit1[start][lane] = true;
			// The other side meets this one at its start vertex as well
			seen[start][lane] = true;
			if (active_bitmap) {
				active_bitmap[start >> 6] |= uint64_t(1) << (start & 63);
			}
		}
	}

	void DetectReached() override;

	void MarkUnreachable() override {
	}

	bool HasNextWave() override {
		return false;
	}

	//! A lane is done on both sides (met, or one side has nothing new for it)
	void StopLane(idx_t lane) {
		if (lane_active[lane]) {
			lane_active[lane] = false;
			lane_to_num[lane] = -1;
			active--;
		}
	}

	//! Calls fn(vertex, lanes) for every vertex of the frontier the last check phase produced: next[v] holds the
	//! active lanes that newly reached v. Serial, between the phases.
	template <class FN>
	void ForEachNewVertex(FN &&fn) {
		auto next = iter & 1 ? visit2 : visit1;
		if (frontier_lists_valid) {
			for (auto &list : task_frontier) {
				for (auto vertex : list) {
					fn(vertex, next[vertex]);
				}
			}
			return;
		}
		auto vertices = NumericCast<idx_t>(v_size);
		if (active_bitmap && use_frontier_bitmap) {
			auto words = (vertices + 63) / 64;
			for (idx_t word_idx = 0; word_idx < words; word_idx++) {
				auto word = active_bitmap[word_idx];
				while (word) {
					auto vertex = word_idx * 64 + NumericCast<idx_t>(__builtin_ctzll(word));
					word &= word - 1;
					if (vertex < vertices && next[vertex].any()) {
						fn(vertex, next[vertex]);
					}
				}
			}
			return;
		}
		for (idx_t vertex = 0; vertex < vertices; vertex++) {
			if (next[vertex].any()) {
				fn(vertex, next[vertex]);
			}
		}
	}

	const std::bitset<LANE_LIMIT> &SeenAt(idx_t vertex) const {
		return seen[vertex];
	}
	const std::bitset<LANE_LIMIT> &ActiveLanes() const {
		return lane_active;
	}
	//! The wave is over: this side stops after the level it just checked
	void EndWave() {
		change = false;
	}

	//! Vertices of the frontier this side expands next
	idx_t frontier_size = 0;

private:
	static shared_ptr<PathFindingBatch> MakeBatch(const vector<int64_t> &starts, ClientContext &context) {
		auto chunk = make_shared_ptr<DataChunk>();
		chunk->Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT});
		auto src = FlatVector::GetDataMutable<int64_t>(chunk->data[0]);
		auto dst = FlatVector::GetDataMutable<int64_t>(chunk->data[1]);
		for (idx_t i = 0; i < starts.size(); i++) {
			src[i] = starts[i];
			dst[i] = starts[i];
		}
		chunk->SetCardinality(starts.size());
		return make_shared_ptr<PathFindingBatch>(chunk, chunk, 0);
	}

	vector<int64_t> starts;
	BothEndsLaneWave &wave;
};

//! A wave of up to LANE_LIMIT pairs searched from both ends on the lane kernel (experiment of 3 Dec,
//! experimental_path_finding_operator_both_ends_lanes). Lane i of the forward side starts at the source of pair i,
//! lane i of the backward side at its destination, over the other direction of the graph. One level at a time, on
//! the side whose frontier is smaller. After a level of side s, a lane whose newly reached vertices include one the
//! other side has seen is answered: the length is the number of levels both sides have run. (A vertex reached at
//! depth a by s and seen by the other side lies at the other side's current depth b exactly: at a smaller depth,
//! its parent on side s would have been seen by both sides before this level and the lane answered then. So every
//! meeting of a level has length a + b, the levels run, and no shorter path was missed.) A lane for which the level
//! reached nothing new has no path. One-directional lanes run to the destination's depth and sweep most of a dense
//! graph two or three times per wave; from both ends the last, largest level of either side is not run.
//! Two working sets (2 x 96 B per vertex at 256 lanes) per running wave.
class BothEndsLaneWave : public PhasedKernel {
public:
	BothEndsLaneWave(vector<shared_ptr<SourceGroupedIterativeLengthState>> groups_p, SearchGraphSide forward_side_p,
	                 SearchGraphSide backward_side_p, idx_t num_threads_p, ClientContext &context_p, int64_t v_size_p,
	                 const PathFindingSettings &settings_p, idx_t max_depth_p)
	    : groups(std::move(groups_p)), forward_side(std::move(forward_side_p)),
	      backward_side(std::move(backward_side_p)), num_threads(num_threads_p), context(context_p),
	      v_size(v_size_p), settings(settings_p), max_depth(max_depth_p) {
	}

	//! Workers of each side's phases, and the working sets of an earlier wave to reuse (set before Start)
	idx_t workers = 0;
	shared_ptr<BFSWorkingSet> forward_set;
	shared_ptr<BFSWorkingSet> backward_set;

	bool Start() override {
		vector<int64_t> sources(groups.size(), -1);
		vector<int64_t> destinations(groups.size(), -1);
		targets.assign(groups.size(), 0);
		idx_t searching = 0;
		for (idx_t lane = 0; lane < groups.size(); lane++) {
			auto &group = *groups[lane];
			group.DeduplicatePendingTargets();
			auto &pending = group.PendingTargets();
			if (pending.size() != 1 || group.source < 0 || group.source >= v_size) {
				// No destination in the graph, or a source outside it: nothing to find (Distance() answers -1)
				continue;
			}
			targets[lane] = pending[0];
			if (NumericCast<int64_t>(pending[0]) == group.source) {
				group.SetTargetDistance(pending[0], 0);
				continue;
			}
			sources[lane] = group.source;
			destinations[lane] = NumericCast<int64_t>(pending[0]);
			searching++;
		}
		if (searching == 0) {
			return false;
		}
		forward = MakeSide(std::move(sources), forward_side, forward_set);
		backward = MakeSide(std::move(destinations), backward_side, backward_set);
		if (!forward->Start() || !backward->Start()) {
			return false;
		}
		forward->frontier_size = searching;
		backward->frontier_size = searching;
		preparing = true;
		return true;
	}

	idx_t WorkerCount() const override {
		if (preparing) {
			return std::max(forward->WorkerCount(), backward->WorkerCount());
		}
		return current->WorkerCount();
	}

	void RunPhase(idx_t worker_id) override {
		if (!preparing) {
			current->RunPhase(worker_id);
			return;
		}
		if (worker_id < forward->WorkerCount()) {
			forward->RunPhase(worker_id);
		}
		if (worker_id < backward->WorkerCount()) {
			backward->RunPhase(worker_id);
		}
	}

	bool AdvancePhase() override {
		if (preparing) {
			// Both sides leave their PREPARE phase with the first level ready to explore
			forward->AdvancePhase();
			backward->AdvancePhase();
			preparing = false;
			current = forward.get();
			checking = false;
			return true;
		}
		if (!current->AdvancePhase()) {
			return false; // AfterLevel ended the wave, or the side reached nothing new for any lane
		}
		if (!checking) {
			checking = true; // the level's check phase follows on the same side
			return true;
		}
		checking = false;
		current = backward->frontier_size < forward->frontier_size ? backward.get() : forward.get();
		return true;
	}

	void Finished() override {
		if (forward) {
			forward->Finished();
		}
		if (backward) {
			backward->Finished();
		}
		for (auto &group : groups) {
			group->SealTargetDistances();
		}
		if (levels_run > 0) {
			levels_total.fetch_add(levels_run, std::memory_order_relaxed);
		}
	}

	//! Called by a side after the check phase of its level (serial)
	void AfterLevel(BothEndsSideState &side) {
		auto &other = &side == forward.get() ? *backward : *forward;
		levels_run++;
		std::bitset<LANE_LIMIT> alive;
		std::bitset<LANE_LIMIT> met;
		idx_t frontier = 0;
		side.ForEachNewVertex([&](idx_t vertex, const std::bitset<LANE_LIMIT> &lanes) {
			frontier++;
			alive |= lanes;
			met |= lanes & other.SeenAt(vertex);
		});
		side.frontier_size = frontier;
		auto active_lanes = side.ActiveLanes();
		bool bound = max_depth > 0 && levels_run >= max_depth;
		for (idx_t lane = 0; lane < groups.size(); lane++) {
			if (!active_lanes[lane]) {
				continue;
			}
			if (met[lane]) {
				groups[lane]->SetTargetDistance(targets[lane], NumericCast<int64_t>(levels_run));
			} else if (alive[lane] && !bound) {
				continue;
			}
			// Answered, exhausted on this side (no path), or the depth bound is reached
			forward->StopLane(lane);
			backward->StopLane(lane);
		}
		if (side.ActiveLanes().none()) {
			side.EndWave();
		}
	}

	//! Levels of every wave of the process's last queries (the strategy reports the query's sum)
	static std::atomic<idx_t> levels_total;

private:
	unique_ptr<BothEndsSideState> MakeSide(vector<int64_t> starts, SearchGraphSide &graph,
	                                       shared_ptr<BFSWorkingSet> &set) {
		auto side = make_uniq<BothEndsSideState>(std::move(starts), graph.csrs, num_threads, context, v_size, settings,
		                                         *this);
		side->delta_csrs = graph.delta_csrs;
		side->suppressed = graph.suppressed;
		if (workers > 0) {
			side->SetWorkerCount(workers);
		}
		if (set) {
			side->AttachWorkingSet(set);
		}
		return side;
	}

	vector<shared_ptr<SourceGroupedIterativeLengthState>> groups;
	SearchGraphSide forward_side;
	SearchGraphSide backward_side;
	idx_t num_threads;
	ClientContext &context;
	int64_t v_size;
	const PathFindingSettings &settings;
	idx_t max_depth;
	vector<uint32_t> targets;
	unique_ptr<BothEndsSideState> forward;
	unique_ptr<BothEndsSideState> backward;
	BothEndsSideState *current = nullptr;
	bool preparing = false;
	bool checking = false;
	idx_t levels_run = 0;
};

std::atomic<idx_t> BothEndsLaneWave::levels_total {0};

void BothEndsSideState::DetectReached() {
	wave.AfterLevel(*this);
	iter++;
}

//! The waves of a both-ends query, claimed one at a time by the round kernels
struct BothEndsWaveQueue {
	vector<shared_ptr<BothEndsLaneWave>> waves;
	atomic<idx_t> next {0};
	idx_t workers = 1;
	ClientContext *context = nullptr;
	idx_t v_size = 0;
	shared_ptr<BothEndsLaneWave> Claim() {
		auto idx = next.fetch_add(1);
		return idx < waves.size() ? waves[idx] : nullptr;
	}
};

//! Runs the waves of a both-ends query one after another on one pair of working sets: as many of these kernels run
//! side by side as pairs of working sets fit the working-set cap, at most one per thread
class BothEndsRoundKernel : public PhasedKernel {
public:
	explicit BothEndsRoundKernel(shared_ptr<BothEndsWaveQueue> queue_p) : queue(std::move(queue_p)) {
	}

	bool Start() override {
		forward_set = make_shared_ptr<BFSWorkingSet>(*queue->context, queue->v_size);
		backward_set = make_shared_ptr<BFSWorkingSet>(*queue->context, queue->v_size);
		return StartNextWave();
	}
	idx_t WorkerCount() const override {
		return current ? current->WorkerCount() : 1;
	}
	void RunPhase(idx_t worker_id) override {
		current->RunPhase(worker_id);
	}
	bool AdvancePhase() override {
		if (current->AdvancePhase()) {
			return true;
		}
		current->Finished();
		current.reset();
		return StartNextWave();
	}
	void Finished() override {
		if (current) {
			current->Finished();
			current.reset();
		}
		forward_set.reset();
		backward_set.reset();
	}

private:
	bool StartNextWave() {
		while (true) {
			current = queue->Claim();
			if (!current) {
				return false;
			}
			current->workers = queue->workers;
			current->forward_set = forward_set;
			current->backward_set = backward_set;
			if (current->Start()) {
				return true;
			}
			current->Finished();
			current.reset();
		}
	}

	shared_ptr<BothEndsWaveQueue> queue;
	shared_ptr<BothEndsLaneWave> current;
	shared_ptr<BFSWorkingSet> forward_set;
	shared_ptr<BFSWorkingSet> backward_set;
};

struct SourceSearchQueue {
	explicit SourceSearchQueue(vector<shared_ptr<SourceGroupedIterativeLengthState>> searches_p)
	    : searches(std::move(searches_p)) {
	}
	shared_ptr<SourceGroupedIterativeLengthState> Claim() {
		auto idx = next.fetch_add(1);
		return idx < searches.size() ? searches[idx] : nullptr;
	}
	vector<shared_ptr<SourceGroupedIterativeLengthState>> searches;
	atomic<idx_t> next {0};
};

class SourceSearchRoundKernel : public PhasedKernel {
public:
	explicit SourceSearchRoundKernel(shared_ptr<SourceSearchQueue> queue_p) : queue(std::move(queue_p)) {
	}

	bool Start() override {
		return StartNextSearch();
	}
	idx_t WorkerCount() const override {
		return current ? current->WorkerCount() : 1;
	}
	void RunPhase(idx_t worker_id) override {
		current->RunPhase(worker_id);
	}
	bool AdvancePhase() override {
		if (current->AdvancePhase()) {
			return true;
		}
		current->Finished();
		current.reset();
		return StartNextSearch();
	}
	void Finished() override {
		if (current) {
			current->Finished();
			current.reset();
		}
	}

private:
	//! Claims searches until one has levels to run; false when none is left
	bool StartNextSearch() {
		while (true) {
			current = queue->Claim();
			if (!current) {
				return false;
			}
			if (current->Start()) {
				return true;
			}
			// Nothing to search (source outside the graph, or exhausted at once): its results are still extracted
			current->Finished();
			current.reset();
		}
	}

	shared_ptr<SourceSearchQueue> queue;
	shared_ptr<SourceGroupedIterativeLengthState> current;
};

class SourceGroupedScheduleEvent : public PathFindingBatchSchedulerEvent {
public:
	SourceGroupedScheduleEvent(PathFindingGlobalSinkState &gstate_p, Pipeline &pipeline_p,
	                           const PhysicalPathFinding &op_p, ClientContext &context_p)
	    : PathFindingBatchSchedulerEvent(pipeline_p), gstate(gstate_p), op(op_p), context(context_p) {
	}

	void FinishEvent() override {
		RecordPartitionedCSRBuild(gstate, context);
		vector<shared_ptr<Event>> batch_events;
		batch_events.reserve(gstate.source_group_sources.size());
		auto &partition_csrs = gstate.search_orientation == PathFindingSearchOrientation::REVERSE
		                           ? gstate.local_csr_state->reverse_partition_csrs
		                           : gstate.local_csr_state->partition_csrs;
		RecordStrategy(context, "source_groups", std::to_string(gstate.source_group_sources.size()));
		auto group_count = gstate.source_group_sources.size();
		bool reach = gstate.mode == PathFindingOperatorMode::REACH;
		// Many sources run as MS-BFS waves of one lane per source instead of one single-source search per group:
		// lengths with destination lists (LaneWaveState) and reach (ReachLaneWaveState, each lane recording every
		// vertex it reaches), each behind its switch, more groups than the few-sources limit; paths keep the
		// per-source kernel for its parent pointers
		// The limit depends on the query's shape unless _few_sources_limit fixes it: a group searched from both
		// ends costs far less than a search to a destination list or to every vertex, so pairs stay with the
		// per-source kernel to many more sources
		auto few_sources_limit = GetPathFindingFewSourcesLimit(context);
		const char *limit_shape = "explicit";
		if (few_sources_limit < 0) {
			if (reach) {
				few_sources_limit = GetPathFindingFewSourcesLimitReach(context);
				limit_shape = "reach";
			} else if (AllGroupsFromBothEnds()) {
				few_sources_limit = PairsLimit();
				limit_shape = "pairs";
			} else {
				few_sources_limit = GetPathFindingFewSourcesLimitLengths(context);
				limit_shape = "lengths";
			}
		}
		RecordStrategy(context, "few_sources_limit", std::to_string(few_sources_limit));
		RecordStrategy(context, "few_sources_shape", limit_shape);
		bool lane_kernel = false;
		if (gstate.mode == PathFindingOperatorMode::ITERATIVE_LENGTH) {
			lane_kernel = GetPathFindingLaneWaves(context);
		} else if (reach) {
			lane_kernel = gstate.settings.reach_lanes;
		}
		bool lane_waves = lane_kernel && group_count > 1 &&
		                  (few_sources_limit <= 0 || group_count > NumericCast<idx_t>(few_sources_limit));
		// A lengths query with both kinds of source group, pairs (one destination, searched from both ends) and
		// groups with several destinations, is split: each kind follows its own rule (ScheduleByGroupShape). Until
		// 3 Dec one group with two destinations made the whole query a "lengths" query: dota-league, 65,536 random
		// pairs over 61,170 sources, ran on the lanes in 2.15 s where the per-source kernel takes 0.31 s
		bool by_group = false;
		if (string(limit_shape) == "lengths" && lane_kernel && group_count > 1 &&
		    gstate.mode == PathFindingOperatorMode::ITERATIVE_LENGTH && BothEndsAvailable()) {
			// With the cost rule also a query whose groups all have several destinations: the rule decides which
			// of them run as searches from both ends (ScheduleSplitRule)
			auto pair_groups = PairGroupCount();
			by_group = pair_groups < group_count && (pair_groups > 0 || GetPathFindingPairsCostSplit(context));
		}
		if (by_group) {
			lane_waves = true; // every group is built as a lane; those that run per source leave lane mode
		}
		// Lanes from both ends (experiment): the pairs shape on the lanes runs BothEndsLaneWave
		bool both_ends = lane_waves && string(limit_shape) == "pairs" && GetPathFindingBothEndsLanes(context) &&
		                 gstate.mode == PathFindingOperatorMode::ITERATIVE_LENGTH;
		// Pairs cost rule (experiment): what a sample of the query's searches read decides, see
		// SchedulePairsCostRule; every group is built as a lane and the groups that run per source leave lane mode
		bool cost_rule = lane_waves && !both_ends && string(limit_shape) == "pairs" &&
		                 GetPathFindingPairsCostRule(context) && group_count >= PairsCostSample() + LANE_LIMIT;
		// Pairs trial (experiment): the query's own searches and one wave decide, see SchedulePairsTrial
		bool pairs_trial = lane_waves && !both_ends && !cost_rule && string(limit_shape) == "pairs" &&
		                   GetPathFindingPairsTrial(context) && group_count >= PairsTrialSample() + 2 * LANE_LIMIT;
		if (lane_waves && !pairs_trial && !both_ends && !cost_rule && !by_group) {
			lane_waves = !ProbeDeepGraph(partition_csrs);
		}
		RecordStrategy(context, "source_group_kernel",
		               by_group ? "by_group_shape"
		                        : (both_ends ? "both_ends_lanes"
		                                     : (cost_rule ? "pairs_cost_rule"
		                                                  : (pairs_trial ? "pairs_trial"
		                                                                 : (lane_waves ? "lane_waves"
		                                                                               : "per_source")))));
		if (reach) {
			// The materialized reach result is bounded by memory_limit minus the working-set cap (ReachResultBudget)
			gstate.reach_budget = make_shared_ptr<ReachResultBudget>(gstate.settings.reach_result_cap);
			RecordStrategy(context, "reach_result_cap_mb",
			               std::to_string(gstate.settings.reach_result_cap / (1024 * 1024)));
		}
		// The per-group arrays (distances, seen, frontier stamps, parents) are sized by the vertex count; with
		// many groups their allocation is spread over the threads
		vector<shared_ptr<SourceGroupedIterativeLengthState>> states(group_count);
		pair_own_side = make_shared_ptr<SearchGraphSide>(
		    SearchGraphSide {partition_csrs, SearchDeltaCSRs(gstate), SearchSuppressed(gstate)});
		// The sparse levels of a search from the source look a vertex up by the index's directory as well
		pair_own_side->FillDeltaIndices();
		RecordStrategy(context, "source_search_directory", AttachDirectory(*pair_own_side) ? "index" : "none");
		auto &group_side = pair_own_side;
		ParallelFor(group_count, gstate.num_threads, [&](idx_t begin, idx_t end, idx_t) {
			for (idx_t group_idx = begin; group_idx < end; group_idx++) {
				auto state = make_shared_ptr<SourceGroupedIterativeLengthState>(
				    context, gstate.source_group_sources[group_idx], group_side, gstate.num_threads,
				    GetPathFindingVSize(gstate), gstate.settings, lane_waves);
				state->max_depth = gstate.max_depth;
				state->reach_mode = reach;
				state->reach_budget = gstate.reach_budget;
				if (gstate.mode == PathFindingOperatorMode::SHORTEST_PATH) {
					state->EnableParentTracking();
				}
				if (group_idx < gstate.source_group_row_counts.size()) {
					state->ReserveTargets(gstate.source_group_row_counts[group_idx]);
				}
				states[group_idx] = std::move(state);
			}
		});
		for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
			auto state = std::move(states[group_idx]);
			state->output_chunks = std::move(gstate.source_group_output_chunks[group_idx]);
			if (reach && !gstate.source_group_preserve_output_order) {
				// Single group: every input row belongs to it
				gstate.source_group_rows.resize(group_count);
				for (auto &chunk : state->output_chunks) {
					for (idx_t row = 0; row < chunk->size(); row++) {
						gstate.source_group_rows[group_idx].emplace_back(chunk.get(), row);
					}
				}
			} else if (!gstate.source_group_preserve_output_order) {
				// Single group: every row of its chunks is a destination of this source
				for (auto &chunk : state->output_chunks) {
					RegisterTargets(*chunk, [&](idx_t) { return state.get(); });
				}
			}
			auto state_idx = gstate.source_group_states.size();
			if (!gstate.source_group_preserve_output_order) {
				for (idx_t chunk_idx = 0; chunk_idx < state->output_chunks.size(); chunk_idx++) {
					gstate.source_group_output_refs.emplace_back(state_idx, chunk_idx);
				}
			}
			gstate.source_group_states.push_back(state);
		}
		if (gstate.mode == PathFindingOperatorMode::REACH) {
			gstate.source_group_rows.resize(group_count);
			gstate.reach_slices_done.clear();
			for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
				gstate.reach_slices_done.push_back(make_uniq<std::atomic<idx_t>>(0));
			}
		} else if (gstate.source_group_preserve_output_order) {
			// Several groups: the output rows stay in input order and are mapped to their group per row
			for (idx_t chunk_idx = 0; chunk_idx < gstate.global_output_batches.size(); chunk_idx++) {
				auto &row_groups = gstate.source_group_output_states[chunk_idx];
				RegisterTargets(
				    *gstate.global_output_batches[chunk_idx], [&](idx_t row) -> SourceGroupedIterativeLengthState * {
					    auto group_idx = row_groups[row];
					    return group_idx == DConstants::INVALID_INDEX ? nullptr
					                                                  : gstate.source_group_states[group_idx].get();
				    });
				gstate.source_group_output_refs.emplace_back(DConstants::INVALID_INDEX, chunk_idx);
			}
		}
		// The groups in the order of the waves (by source id), or in their own order
		auto &wave_order = gstate.source_group_wave_order;
		D_ASSERT(wave_order.empty() || wave_order.size() == gstate.source_group_states.size());
		vector<shared_ptr<SourceGroupedIterativeLengthState>> ordered_groups;
		ordered_groups.reserve(gstate.source_group_states.size());
		for (idx_t position = 0; position < gstate.source_group_states.size(); position++) {
			ordered_groups.push_back(gstate.source_group_states[wave_order.empty() ? position : wave_order[position]]);
		}
		if (by_group) {
			ScheduleByGroupShape(std::move(ordered_groups));
			return;
		}
		if (cost_rule) {
			SchedulePairsCostRule(std::move(ordered_groups), {}, {});
			return;
		}
		if (pairs_trial) {
			SchedulePairsTrial(std::move(ordered_groups));
			return;
		}
		if (both_ends) {
			ScheduleBothEndsWaves(ordered_groups, batch_events);
			ScheduleBatchEvents(std::move(batch_events));
			return;
		}
		if (!lane_waves) {
			EnableBidirectionalSearches(gstate.source_group_states, "");
			ScheduleSourceSearches(gstate.source_group_states, batch_events, "");
		}
		if (lane_waves) {
			// Targets are registered now: pack the groups into waves of LANE_LIMIT lanes
			ScheduleLaneWaves(ordered_groups, batch_events, "");
		}
		ScheduleBatchEvents(std::move(batch_events));
	}

private:
	//! Groups of the pairs trial that run per source first
	//! Rounded up to a multiple of the threads: the sample's wall time is the budget's measure, so its rounds have
	//! to keep every thread busy (16 searches on 32 threads made the budget three times too large)
	idx_t PairsTrialSample() const {
		auto wanted = NumericCast<idx_t>(std::max<int32_t>(1, GetPathFindingPairsTrialSample(context)));
		auto threads = std::max<idx_t>(1, gstate.num_threads);
		return (wanted + threads - 1) / threads * threads;
	}

	std::vector<shared_ptr<LocalCSR>> &SearchPartitionCSRs() const {
		return gstate.search_orientation == PathFindingSearchOrientation::REVERSE
		           ? gstate.local_csr_state->reverse_partition_csrs
		           : gstate.local_csr_state->partition_csrs;
	}

	shared_ptr<LaneWaveState> MakeLaneWave(vector<shared_ptr<SourceGroupedIterativeLengthState>> wave_groups) const {
		auto &partition_csrs = SearchPartitionCSRs();
		shared_ptr<LaneWaveState> wave;
		if (gstate.mode == PathFindingOperatorMode::REACH) {
			wave = make_shared_ptr<ReachLaneWaveState>(std::move(wave_groups), partition_csrs, gstate.num_threads,
			                                           context, GetPathFindingVSize(gstate), gstate.settings,
			                                           gstate.reach_budget);
		} else {
			wave = make_shared_ptr<LaneWaveState>(std::move(wave_groups), partition_csrs, gstate.num_threads, context,
			                                      GetPathFindingVSize(gstate), gstate.settings);
		}
		wave->delta_csrs = SearchDeltaCSRs(gstate);
		wave->suppressed = SearchSuppressed(gstate);
		wave->max_depth = gstate.max_depth;
		gstate.bfs_states.push_back(wave);
		return wave;
	}

	//! Events for the lanes: the groups, in the order given, packed into waves of LANE_LIMIT lanes
	void ScheduleLaneWaves(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &ordered_groups,
	                       vector<shared_ptr<Event>> &batch_events, const string &label) const {
		vector<shared_ptr<IterativeLengthState>> waves;
		for (idx_t begin = 0; begin < ordered_groups.size(); begin += LANE_LIMIT) {
			auto end = std::min<idx_t>(ordered_groups.size(), begin + LANE_LIMIT);
			vector<shared_ptr<SourceGroupedIterativeLengthState>> wave_groups(ordered_groups.begin() + begin,
			                                                                  ordered_groups.begin() + end);
			waves.push_back(MakeLaneWave(std::move(wave_groups)));
		}
		RecordStrategy(context, label + "lane_waves", std::to_string(waves.size()));
		RecordStrategy(context, label + "lane_limit", std::to_string(LANE_LIMIT));
		if (waves.empty()) {
			return;
		}
		if (GetPathFindingGroupedBatches(context)) {
			// The waves run as batches of the grouped scheduler: its window bounds how many working sets
			// (96 B per vertex each at 256 lanes) are live and its workers per group the tasks, as for a pair
			// list's batches
			AppendGroupedKernelEvents(gstate, std::move(waves), SearchPartitionCSRs().size(), *pipeline, op, context,
			                          label + "wave_", batch_events);
		} else {
			// Microbenchmark baseline (grouped_batches off): one independent event per wave
			for (auto &wave : waves) {
				batch_events.push_back(make_shared_ptr<PhasedKernelEvent>(wave, *pipeline, op));
			}
		}
	}

	//! The other direction of the graph, as the per-source kernel's search from both ends takes it
	SearchGraphSide OppositeSide() const {
		auto &csr_state = *gstate.local_csr_state;
		if (gstate.search_orientation == PathFindingSearchOrientation::REVERSE) {
			return {csr_state.partition_csrs, csr_state.partition_delta_csrs, csr_state.partition_suppressed};
		}
		return {csr_state.reverse_partition_csrs, csr_state.reverse_partition_delta_csrs,
		        csr_state.reverse_partition_suppressed};
	}

	//! Events for the lanes from both ends: the groups, in the order given, in waves of LANE_LIMIT pairs; as many
	//! waves side by side as pairs of working sets fit the working-set cap
	void ScheduleBothEndsWaves(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &ordered_groups,
	                           vector<shared_ptr<Event>> &batch_events) const {
		auto queue = make_shared_ptr<BothEndsWaveQueue>();
		SearchGraphSide forward_side {SearchPartitionCSRs(), SearchDeltaCSRs(gstate), SearchSuppressed(gstate)};
		auto backward_side = OppositeSide();
		for (idx_t begin = 0; begin < ordered_groups.size(); begin += LANE_LIMIT) {
			auto end = std::min<idx_t>(ordered_groups.size(), begin + LANE_LIMIT);
			vector<shared_ptr<SourceGroupedIterativeLengthState>> wave_groups(ordered_groups.begin() + begin,
			                                                                  ordered_groups.begin() + end);
			queue->waves.push_back(make_shared_ptr<BothEndsLaneWave>(
			    std::move(wave_groups), forward_side, backward_side, gstate.num_threads, context,
			    GetPathFindingVSize(gstate), gstate.settings, gstate.max_depth));
		}
		auto threads = std::max<idx_t>(1, gstate.num_threads);
		auto bytes_per_wave = 2.0 * static_cast<double>(BFSWorkingSet::BytesFor(GetPathFindingVSize(gstate)));
		auto in_flight = gstate.settings.CappedCount(bytes_per_wave, std::min<idx_t>(threads, queue->waves.size()));
		queue->workers = (threads + in_flight - 1) / in_flight;
		queue->context = &context;
		queue->v_size = NumericCast<idx_t>(GetPathFindingVSize(gstate));
		RecordStrategy(context, "both_ends_waves", std::to_string(queue->waves.size()));
		RecordStrategy(context, "both_ends_in_flight", std::to_string(in_flight));
		RecordStrategy(context, "both_ends_workers", std::to_string(queue->workers));
		RecordStrategy(context, "both_ends_wave_mb", std::to_string(static_cast<idx_t>(bytes_per_wave / (1024 * 1024))));
		for (idx_t i = 0; i < in_flight; i++) {
			batch_events.push_back(
			    make_shared_ptr<PhasedKernelEvent>(make_shared_ptr<BothEndsRoundKernel>(queue), *pipeline, op));
		}
	}

	struct PairsTrial;

	//! Edges (with the delta's) plus vertices of the search direction: what one level of a batch passes over
	double SearchGraphSize() const {
		double edges = 0;
		for (auto &csr : SearchPartitionCSRs()) {
			edges += static_cast<double>(csr->GetEdgeSize());
		}
		for (auto &delta : SearchDeltaCSRs(gstate)) {
			if (delta) {
				edges += static_cast<double>(delta->GetEdgeSize());
			}
		}
		return edges + static_cast<double>(GetPathFindingVSize(gstate));
	}

	//! Up to this many pairs run per source without asking. With the cost rule that is one less than the rule
	//! needs, its sample and one full batch (287): below it the lanes could not fill a batch and there is nothing
	//! to choose; from there the rule decides. Without the rule it is the setting _few_sources_limit_pairs (512,
	//! read off measurements on LDBC: the limit before 8 Dec).
	int32_t PairsLimit() const {
		if (GetPathFindingPairsCostRule(context)) {
			return NumericCast<int32_t>(PairsCostSample() + LANE_LIMIT - 1);
		}
		return GetPathFindingFewSourcesLimitPairs(context);
	}

	idx_t PairsCostSample() const {
		return NumericCast<idx_t>(std::max<int32_t>(1, GetPathFindingPairsCostSample(context)));
	}

	//! The pairs cost rule (experimental_path_finding_operator_pairs_cost_rule). The two kernels follow different
	//! cost laws. A per-source search from both ends stops at the first vertex its sides share: it costs what the
	//! pair's two neighbourhoods hold, whatever the size of the graph. A wave of lanes runs every level in full
	//! for all its lanes: it costs the graph, once for every level at which vertices are reached, whatever the
	//! distance of the pairs. Stage 1 runs a sample of the groups per source and keeps their results; each search
	//! counts what it read and its levels. Stage 2 compares, for one wave's worth of pairs,
	//!     per source:  LANE_LIMIT x mean work of a search
	//!     lanes:       (edges + vertices) x min(mean levels of a search, LANE_LIMIT) x ratio
	//! and runs the remaining groups on the cheaper kernel. Counts only: no wave is run to decide and no clock is
	//! read, so the choice does not depend on the threads or on the machine's load.
	//! The source groups of a query with pairs and with groups of several destinations, each kind by its own rule.
	//! Pairs: per source up to _few_sources_limit_pairs; above it the cost rule when it is on and there are enough
	//! of them for a sample and a wave, otherwise the lanes unless the probe finds a deep graph. The other groups:
	//! per source up to _few_sources_limit_lengths, above it the lanes unless the probe finds a deep graph.
	void ScheduleByGroupShape(vector<shared_ptr<SourceGroupedIterativeLengthState>> ordered_groups) {
		if (GetPathFindingPairsCostSplit(context) && PreparePairSides()) {
			ScheduleSplitRule(std::move(ordered_groups));
			return;
		}
		auto &wave_order = gstate.source_group_wave_order;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> pairs;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> others;
		for (idx_t position = 0; position < ordered_groups.size(); position++) {
			auto group_idx = wave_order.empty() ? position : wave_order[position];
			auto &list = gstate.source_group_row_counts[group_idx] == 1 ? pairs : others;
			list.push_back(std::move(ordered_groups[position]));
		}
		auto pairs_limit = PairsLimit();
		auto others_limit = GetPathFindingFewSourcesLimitLengths(context);
		bool pairs_above = pairs_limit <= 0 || pairs.size() > NumericCast<idx_t>(pairs_limit);
		bool others_above = others_limit <= 0 || others.size() > NumericCast<idx_t>(others_limit);
		bool cost_rule =
		    pairs_above && GetPathFindingPairsCostRule(context) && pairs.size() >= PairsCostSample() + LANE_LIMIT;
		// The probe is asked once, and only when some groups would run on the lanes by their count
		bool deep = false;
		if (others_above || (pairs_above && !cost_rule)) {
			deep = ProbeDeepGraph(SearchPartitionCSRs());
		}
		bool others_lanes = others_above && !deep;
		bool pairs_lanes = pairs_above && !cost_rule && !deep;
		RecordStrategy(context, "pair_groups", std::to_string(pairs.size()));
		RecordStrategy(context, "other_groups", std::to_string(others.size()));
		RecordStrategy(context, "pair_groups_kernel",
		               cost_rule ? "pairs_cost_rule" : (pairs_lanes ? "lane_waves" : "per_source"));
		RecordStrategy(context, "other_groups_kernel", others_lanes ? "lane_waves" : "per_source");
		vector<shared_ptr<SourceGroupedIterativeLengthState>> per_source;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> lanes;
		auto &others_list = others_lanes ? lanes : per_source;
		others_list.insert(others_list.end(), others.begin(), others.end());
		if (cost_rule) {
			SchedulePairsCostRule(std::move(pairs), std::move(per_source), std::move(lanes));
			return;
		}
		auto &pairs_list = pairs_lanes ? lanes : per_source;
		pairs_list.insert(pairs_list.end(), pairs.begin(), pairs.end());
		vector<shared_ptr<Event>> batch_events;
		ScheduleGroupLists(per_source, lanes, batch_events, "");
		ScheduleBatchEvents(std::move(batch_events));
	}

	//! What the stages of ScheduleSplitRule share: the groups in the order of the waves, their destination counts,
	//! which of them the sample ran, and the sample's counts
	struct SplitRun {
		vector<shared_ptr<SourceGroupedIterativeLengthState>> groups;
		vector<idx_t> destinations;
		vector<bool> sampled;
		shared_ptr<PairSampleCounts> counts;
	};

	//! The pairs cost rule for a query that has source groups with several destinations (8 Dec;
	//! experimental_path_finding_operator_pairs_cost_split, on by default). Such a group was
	//! one search from its source (a lane from two sources on). A search from both ends per destination is far
	//! cheaper where the pairs cost rule chooses the per-source kernel: 16,384 pairs over 8192 sources on
	//! graph500-24 take 0.21 s as pairs and 20.6 s as lanes; on LDBC the lanes win. The rule's sample is taken
	//! over the destinations of the query (up to _pairs_cost_sample searches from both ends, spread over the
	//! groups); a group with d > 1 destinations then runs as d searches from both ends when
	//!     SPLIT_MARGIN x d x mean work x min(groups, LANE_LIMIT) <= (edges + vertices) x ratio
	//! that is, when the groups of a batch would together read less than half of what the graph holds (the margin
	//! is 2: at an equal count the split was twice as slow as the lanes on datagen-8_4-fb and dota-league, 256
	//! sources x 200 destinations, and the choice flipped between repeats; at twice the count the two ways were
	//! level on graph500-22 and kgs: a search from both ends reads by row lookup, a batch by a sweep). A batch reads the
	//! graph at least once whatever its levels; with the levels in the comparison, as for pairs, a batch is
	//! overrated several times on dense graphs, which decides wrongly where the margin is thin (256 sources x 200
	//! destinations: up to 2.5 times slower than the lanes). The bound also covers one search from the source,
	//! which reads at most the graph. The other groups run as before: a lane, or per source from the source on a
	//! deep graph (the probe) or within _few_sources_limit_lengths. Groups with one destination follow the rule
	//! of SchedulePairsCostRule (with the levels).
	void ScheduleSplitRule(vector<shared_ptr<SourceGroupedIterativeLengthState>> ordered_groups) {
		auto &wave_order = gstate.source_group_wave_order;
		auto run = make_shared_ptr<SplitRun>();
		run->groups = std::move(ordered_groups);
		auto group_count = run->groups.size();
		idx_t total = 0;
		idx_t fewest = NumericLimits<idx_t>::Maximum();
		for (idx_t position = 0; position < group_count; position++) {
			auto group_idx = wave_order.empty() ? position : wave_order[position];
			auto destinations = std::max<idx_t>(1, gstate.source_group_row_counts[group_idx]);
			run->destinations.push_back(destinations);
			total += destinations;
			fewest = std::min(fewest, destinations);
		}
		// At most half of the query's searches, spread over the groups
		auto wanted = std::max<idx_t>(1, std::min<idx_t>(PairsCostSample(), (total + 1) / 2));
		auto sampled_groups = std::min<idx_t>(group_count, wanted);
		auto quota = (wanted + sampled_groups - 1) / sampled_groups;
		run->sampled.assign(group_count, false);
		run->counts = make_shared_ptr<PairSampleCounts>();
		vector<shared_ptr<SourceGroupedIterativeLengthState>> sample;
		idx_t searches = 0;
		for (idx_t s = 0; s < sampled_groups; s++) {
			auto position = s * group_count / sampled_groups;
			auto &group = run->groups[position];
			group->LeaveLaneMode();
			auto limit = std::min<idx_t>(run->destinations[position], quota);
			if (!group->EnableSplit(pair_own_side, pair_opposite_side, pair_scratch_pool, limit)) {
				group->ReturnToLaneMode();
				continue;
			}
			group->sample_counts = run->counts;
			run->sampled[position] = true;
			searches += limit;
			sample.push_back(group);
		}
		// The sample stops once even the groups with the fewest destinations would run on the lanes
		run->counts->one_level = fewest > 1;
		run->counts->graph =
		    SearchGraphSize() * static_cast<double>(GetPathFindingPairsCostRatioPercent(context)) / 100.0;
		run->counts->searches = static_cast<double>(std::max<idx_t>(1, searches));
		run->counts->lane_limit = static_cast<double>(std::min<idx_t>(group_count, LANE_LIMIT) * fewest) *
		                          (fewest > 1 ? SPLIT_MARGIN : 1.0);
		vector<shared_ptr<Event>> sample_events;
		ScheduleSourceSearches(sample, sample_events, "pairs_cost_sample_");
		auto self = shared_from_this();
		auto choice_stage = make_shared_ptr<PathFindingStageEvent>(
		    *pipeline, [this, self, run](PathFindingStageEvent &stage) { FinishSplitRule(run, stage); });
		ScheduleBatchEvents(std::move(sample_events), choice_stage);
	}

	//! How much less than the graph the split groups of a batch must read (ScheduleSplitRule)
	static constexpr double SPLIT_MARGIN = 2.0;

	void FinishSplitRule(const shared_ptr<SplitRun> &run, PathFindingStageEvent &stage) {
		auto group_count = run->groups.size();
		double work = 0;
		double levels = 0;
		idx_t stopped = 0;
		for (idx_t position = 0; position < group_count; position++) {
			if (run->sampled[position]) {
				auto &group = run->groups[position];
				work += static_cast<double>(group->search_work);
				levels += static_cast<double>(group->search_levels);
				stopped += group->SampleAbandoned();
			}
		}
		auto searches = run->counts->searches;
		auto mean_work = work / searches;
		auto mean_levels = std::max(1.0, std::min(static_cast<double>(LANE_LIMIT), levels / searches));
		auto graph = SearchGraphSize();
		auto ratio = static_cast<double>(GetPathFindingPairsCostRatioPercent(context)) / 100.0;
		auto batch = static_cast<double>(std::min<idx_t>(group_count, LANE_LIMIT));
		// Pairs: a batch counted once per level. Several destinations: the most a group may have and still run as
		// searches from both ends, a batch counted as one pass
		bool pairs_per_source = false;
		double split_limit = 0;
		if (stopped == 0) {
			auto unbounded = static_cast<double>(NumericLimits<int32_t>::Maximum());
			pairs_per_source = mean_work * batch <= graph * ratio * mean_levels;
			split_limit =
			    mean_work > 0 ? std::min(unbounded, graph * ratio / (SPLIT_MARGIN * mean_work * batch)) : unbounded;
		}
		auto runs_as_pairs = [&](idx_t destinations) {
			return destinations == 1 ? pairs_per_source : static_cast<double>(destinations) <= split_limit;
		};
		idx_t pair_groups = 0;
		idx_t other_groups = 0;
		idx_t split_groups = 0;
		idx_t unsplit_groups = 0;
		for (idx_t position = 0; position < group_count; position++) {
			auto destinations = run->destinations[position];
			if (destinations == 1) {
				pair_groups++;
				continue;
			}
			other_groups++;
			if (runs_as_pairs(destinations)) {
				split_groups++;
			} else {
				unsplit_groups++;
			}
		}
		// The groups that stay one search from the source: lanes, or per source within the limit or on a deep graph
		auto others_limit = GetPathFindingFewSourcesLimitLengths(context);
		bool others_above = others_limit <= 0 || unsplit_groups > NumericCast<idx_t>(others_limit);
		bool deep = unsplit_groups > 0 && others_above && ProbeDeepGraph(SearchPartitionCSRs());
		bool others_lanes = others_above && !deep;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> pair_searches;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> from_source;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> lanes;
		for (idx_t position = 0; position < group_count; position++) {
			auto &group = run->groups[position];
			auto destinations = run->destinations[position];
			bool sampled = run->sampled[position];
			if (sampled && group->SplitDone() && !group->SampleAbandoned()) {
				continue; // the sample answered the group
			}
			if (runs_as_pairs(destinations)) {
				if (sampled) {
					group->ContinueSplit();
				} else {
					group->LeaveLaneMode();
					if (!group->EnableSplit(pair_own_side, pair_opposite_side, pair_scratch_pool, 0)) {
						from_source.push_back(group); // no destination in the graph: a search that ends at once
						continue;
					}
				}
				pair_searches.push_back(group);
				continue;
			}
			if (sampled) {
				group->ReturnToLaneMode();
			}
			if (destinations == 1 || others_lanes) {
				lanes.push_back(group);
			} else {
				group->LeaveLaneMode();
				from_source.push_back(group);
			}
		}
		RecordStrategy(context, "pair_groups", std::to_string(pair_groups));
		RecordStrategy(context, "other_groups", std::to_string(other_groups));
		RecordStrategy(context, "pair_groups_kernel", "pairs_cost_rule");
		RecordStrategy(context, "other_groups_kernel",
		               unsplit_groups == 0 ? "pair_searches"
		                                   : (string(split_groups > 0 ? "pair_searches+" : "") +
		                                      (others_lanes ? "lane_waves" : "per_source")));
		RecordStrategy(context, "pairs_cost_sample", std::to_string(static_cast<idx_t>(searches)));
		RecordStrategy(context, "pairs_cost_sample_stopped", std::to_string(stopped));
		RecordStrategy(context, "pairs_cost_sample_work", std::to_string(static_cast<idx_t>(work)));
		RecordStrategy(context, "pairs_cost_sample_levels", std::to_string(static_cast<idx_t>(levels)));
		RecordStrategy(context, "pairs_cost_choice", runs_as_pairs(1) ? "per_source" : "lane_waves");
		RecordStrategy(context, "pairs_cost_split_limit", std::to_string(static_cast<idx_t>(split_limit)));
		RecordStrategy(context, "pairs_cost_split_groups", std::to_string(split_groups));
		vector<shared_ptr<Event>> batch_events;
		ScheduleSourceSearches(pair_searches, batch_events, "pairs_cost_");
		ScheduleSourceSearches(from_source, batch_events, "other_groups_");
		if (!lanes.empty()) {
			ScheduleLaneWaves(lanes, batch_events, "pairs_cost_");
		}
		stage.ScheduleNext(std::move(batch_events));
	}

	//! Events for groups built as lanes: `per_source` leave lane mode and run on the per-source kernel (from both
	//! ends where a group has one destination), `lanes` run as waves
	void ScheduleGroupLists(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &per_source,
	                        const vector<shared_ptr<SourceGroupedIterativeLengthState>> &lanes,
	                        vector<shared_ptr<Event>> &batch_events, const string &label) const {
		if (!per_source.empty()) {
			for (auto &group : per_source) {
				group->LeaveLaneMode();
			}
			EnableBidirectionalSearches(per_source, label);
			ScheduleSourceSearches(per_source, batch_events, label);
		}
		if (!lanes.empty()) {
			ScheduleLaneWaves(lanes, batch_events, label);
		}
	}

	//! other_per_source, other_lanes: groups of the query the rule does not decide (ScheduleByGroupShape); they run
	//! beside the sample, which is counted and not timed
	void SchedulePairsCostRule(vector<shared_ptr<SourceGroupedIterativeLengthState>> ordered_groups,
	                           vector<shared_ptr<SourceGroupedIterativeLengthState>> other_per_source,
	                           vector<shared_ptr<SourceGroupedIterativeLengthState>> other_lanes) {
		auto trial = make_shared_ptr<PairsTrial>();
		auto count = ordered_groups.size();
		auto sample_size = PairsCostSample();
		idx_t next_sample = 0;
		for (idx_t position = 0; position < count; position++) {
			if (next_sample < sample_size && position == next_sample * count / sample_size) {
				trial->sample.push_back(std::move(ordered_groups[position]));
				next_sample++;
			} else {
				trial->rest.push_back(std::move(ordered_groups[position]));
			}
		}
		// The sample counts while it runs and stops once the counts say "lanes" (PairSampleCounts)
		auto counts = make_shared_ptr<PairSampleCounts>();
		counts->graph = SearchGraphSize() * static_cast<double>(GetPathFindingPairsCostRatioPercent(context)) / 100.0;
		counts->searches = static_cast<double>(trial->sample.size());
		counts->lane_limit = static_cast<double>(LANE_LIMIT);
		for (auto &group : trial->sample) {
			group->LeaveLaneMode();
			group->sample_counts = counts;
		}
		vector<shared_ptr<Event>> sample_events;
		EnableBidirectionalSearches(trial->sample, "pairs_cost_sample_");
		ScheduleSourceSearches(trial->sample, sample_events, "pairs_cost_sample_");
		ScheduleGroupLists(other_per_source, other_lanes, sample_events, "other_groups_");
		auto self = shared_from_this();
		auto choice_stage = make_shared_ptr<PathFindingStageEvent>(
		    *pipeline, [this, self, trial](PathFindingStageEvent &stage) { FinishPairsCostRule(trial, stage); });
		ScheduleBatchEvents(std::move(sample_events), choice_stage);
	}

	void FinishPairsCostRule(const shared_ptr<PairsTrial> &trial, PathFindingStageEvent &stage) {
		// The mean is over the whole sample: a pair that needs no search (a source with itself, an endpoint outside
		// the graph) costs the per-source kernel nothing and counts as that
		double work = 0;
		double levels = 0;
		idx_t searched = 0;
		for (auto &group : trial->sample) {
			work += static_cast<double>(group->search_work);
			levels += static_cast<double>(group->search_levels);
			searched += group->search_work > 0;
		}
		auto sample = static_cast<double>(trial->sample.size());
		RecordStrategy(context, "pairs_cost_sample_searched", std::to_string(searched));
		// The groups whose search the stopped sample abandoned are lanes again and run with the rest
		idx_t stopped = 0;
		for (auto &group : trial->sample) {
			if (group->SampleAbandoned()) {
				group->ReturnToLaneMode();
				trial->rest.push_back(group);
				stopped++;
			}
		}
		RecordStrategy(context, "pairs_cost_sample_stopped", std::to_string(stopped));
		auto vertices = static_cast<double>(GetPathFindingVSize(gstate));
		auto edges = SearchGraphSize() - vertices;
		auto wave_levels = std::max(1.0, std::min(static_cast<double>(LANE_LIMIT), levels / sample));
		auto per_source_work = static_cast<double>(LANE_LIMIT) * work / sample;
		auto lane_work = (edges + vertices) * wave_levels *
		                 static_cast<double>(GetPathFindingPairsCostRatioPercent(context)) / 100.0;
		// A stopped sample has decided for the lanes: its sums at that moment said so
		bool lanes = lane_work < per_source_work || stopped > 0;
		RecordStrategy(context, "pairs_cost_sample", std::to_string(trial->sample.size()));
		RecordStrategy(context, "pairs_cost_sample_work", std::to_string(static_cast<idx_t>(work)));
		RecordStrategy(context, "pairs_cost_sample_levels", std::to_string(static_cast<idx_t>(levels)));
		RecordStrategy(context, "pairs_cost_edges", std::to_string(static_cast<idx_t>(edges)));
		RecordStrategy(context, "pairs_cost_vertices", std::to_string(static_cast<idx_t>(vertices)));
		RecordStrategy(context, "pairs_cost_per_source_work", std::to_string(static_cast<idx_t>(per_source_work)));
		RecordStrategy(context, "pairs_cost_lane_work", std::to_string(static_cast<idx_t>(lane_work)));
		RecordStrategy(context, "pairs_cost_choice", lanes ? "lane_waves" : "per_source");
		vector<shared_ptr<Event>> batch_events;
		if (lanes) {
			ScheduleLaneWaves(trial->rest, batch_events, "pairs_cost_");
		} else {
			for (auto &group : trial->rest) {
				group->LeaveLaneMode();
			}
			EnableBidirectionalSearches(trial->rest, "pairs_cost_");
			ScheduleSourceSearches(trial->rest, batch_events, "pairs_cost_");
		}
		stage.ScheduleNext(std::move(batch_events));
	}

	//! What the stages of the pairs trial share
	struct PairsTrial {
		vector<shared_ptr<SourceGroupedIterativeLengthState>> sample;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> wave_groups;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> rest;
		shared_ptr<LaneWaveState> wave;
		std::chrono::steady_clock::time_point stage_start;
		double sample_seconds = 0;
		double budget_seconds = 0;
	};

	//! The pairs trial (experimental_path_finding_operator_pairs_trial): no fixed pair count separates the graphs
	//! on which a search from both ends beats a lane (the dense graphs, at every count measured) from those on
	//! which the lanes win (LDBC from 256 to 1024 pairs), so the query measures both on its own pairs. Stage 1:
	//! a sample of groups (_pairs_trial_sample), spread over the order of the waves, run per source. Stage 2: the first
	//! LANE_LIMIT of the other groups run as one wave of lanes whose budget is the sample's time scaled to the
	//! wave's group count. Stage 3: within the budget, the remaining groups run as lanes; over it, the wave was
	//! abandoned and its unfinished groups and the remaining ones run per source. Nothing a stage finished is
	//! searched twice; an abandoned wave costs at most its budget, the per-source time of its groups.
	void SchedulePairsTrial(vector<shared_ptr<SourceGroupedIterativeLengthState>> ordered_groups) {
		auto trial = make_shared_ptr<PairsTrial>();
		auto count = ordered_groups.size();
		auto sample_size = PairsTrialSample();
		idx_t next_sample = 0;
		for (idx_t position = 0; position < count; position++) {
			if (next_sample < sample_size && position == next_sample * count / sample_size) {
				trial->sample.push_back(std::move(ordered_groups[position]));
				next_sample++;
			} else if (trial->wave_groups.size() < LANE_LIMIT) {
				trial->wave_groups.push_back(std::move(ordered_groups[position]));
			} else {
				trial->rest.push_back(std::move(ordered_groups[position]));
			}
		}
		for (auto &group : trial->sample) {
			group->LeaveLaneMode();
		}
		RecordStrategy(context, "pairs_trial_sample", std::to_string(trial->sample.size()));
		vector<shared_ptr<Event>> sample_events;
		EnableBidirectionalSearches(trial->sample, "pairs_trial_sample_");
		ScheduleSourceSearches(trial->sample, sample_events, "pairs_trial_sample_");
		auto self = shared_from_this();
		auto wave_stage = make_shared_ptr<PathFindingStageEvent>(
		    *pipeline, [this, self, trial](PathFindingStageEvent &stage) { StartTrialWave(trial, stage); });
		trial->stage_start = std::chrono::steady_clock::now();
		ScheduleBatchEvents(std::move(sample_events), wave_stage);
	}

	void StartTrialWave(const shared_ptr<PairsTrial> &trial, PathFindingStageEvent &stage) {
		auto now = std::chrono::steady_clock::now();
		trial->sample_seconds = std::chrono::duration<double>(now - trial->stage_start).count();
		// The budget is the wall time the per-source kernel would take for the wave's groups with the whole
		// machine: that of the sample, which runs in full rounds of one search per thread (PairsTrialSample), scaled
		// to the wave's group count. The wave has the whole machine as well. Thread times on both sides were tried
		// and misjudge LDBC (IterativeLengthState::SetAbandonDeadline); they are reported
		double sample_thread_seconds = 0;
		for (auto &group : trial->sample) {
			sample_thread_seconds += group->thread_seconds;
		}
		trial->budget_seconds = trial->sample_seconds * static_cast<double>(trial->wave_groups.size()) /
		                        static_cast<double>(trial->sample.size()) *
		                        static_cast<double>(GetPathFindingPairsTrialMarginPercent(context)) / 100.0;
		RecordStrategy(context, "pairs_trial_sample_us",
		               std::to_string(static_cast<int64_t>(trial->sample_seconds * 1e6)));
		RecordStrategy(context, "pairs_trial_sample_thread_us",
		               std::to_string(static_cast<int64_t>(sample_thread_seconds * 1e6)));
		RecordStrategy(context, "pairs_trial_budget_us",
		               std::to_string(static_cast<int64_t>(trial->budget_seconds * 1e6)));
		trial->wave = MakeLaneWave(trial->wave_groups);
		vector<shared_ptr<Event>> wave_events;
		wave_events.push_back(make_shared_ptr<PhasedKernelEvent>(trial->wave, *pipeline, op));
		auto self = shared_from_this();
		auto choice_stage = make_shared_ptr<PathFindingStageEvent>(
		    *pipeline, [this, self, trial](PathFindingStageEvent &next) { FinishPairsTrial(trial, next); });
		trial->stage_start = std::chrono::steady_clock::now();
		trial->wave->SetAbandonDeadline(
		    trial->stage_start + std::chrono::duration_cast<std::chrono::steady_clock::duration>(
		                             std::chrono::duration<double>(trial->budget_seconds)));
		stage.ScheduleNext(std::move(wave_events), choice_stage);
	}

	void FinishPairsTrial(const shared_ptr<PairsTrial> &trial, PathFindingStageEvent &stage) {
		auto wave_seconds =
		    std::chrono::duration<double>(std::chrono::steady_clock::now() - trial->stage_start).count();
		bool abandoned = trial->wave->Abandoned();
		RecordStrategy(context, "pairs_trial_wave_us", std::to_string(static_cast<int64_t>(wave_seconds * 1e6)));
		RecordStrategy(context, "pairs_trial_wave_thread_us",
		               std::to_string(static_cast<int64_t>(trial->wave->BusyThreadSeconds() * 1e6)));
		RecordStrategy(context, "pairs_trial_choice", abandoned ? "per_source" : "lane_waves");
		vector<shared_ptr<Event>> batch_events;
		if (!abandoned) {
			ScheduleLaneWaves(trial->rest, batch_events, "pairs_trial_");
			stage.ScheduleNext(std::move(batch_events));
			return;
		}
		// The lanes that found their destination before the wave was abandoned keep their result
		vector<shared_ptr<SourceGroupedIterativeLengthState>> searches;
		searches.reserve(trial->wave_groups.size() + trial->rest.size());
		idx_t kept = 0;
		for (auto &group : trial->wave_groups) {
			if (group->PendingTargets().empty()) {
				group->SealTargetDistances();
				kept++;
			} else {
				searches.push_back(group);
			}
		}
		RecordStrategy(context, "pairs_trial_wave_kept", std::to_string(kept));
		for (auto &group : trial->rest) {
			searches.push_back(group);
		}
		for (auto &group : searches) {
			group->LeaveLaneMode();
		}
		EnableBidirectionalSearches(searches, "pairs_trial_");
		ScheduleSourceSearches(searches, batch_events, "pairs_trial_");
		stage.ScheduleNext(std::move(batch_events));
	}

	//! True when the graph around the sources is deep and sparse (GraphShapeProbe): lanes would run hundreds of
	//! levels with a pass over all vertices each, so the sources are searched one by one
	bool ProbeDeepGraph(const std::vector<shared_ptr<LocalCSR>> &partition_csrs) const {
		auto level_limit = GetPathFindingDeepGraphLevels(context);
		if (level_limit <= 0) {
			return false;
		}
		// A single-source search pays one row lookup per partition for every frontier vertex: beyond a few dozen
		// partitions the lanes are the cheaper kernel again, also on a deep graph
		auto partition_limit = GetPathFindingDeepGraphPartitions(context);
		if (partition_limit > 0 && partition_csrs.size() > NumericCast<idx_t>(partition_limit)) {
			RecordStrategy(context, "shape_probe", "too_many_partitions");
			return false;
		}
		SearchGraphSide side {partition_csrs, SearchDeltaCSRs(gstate), SearchSuppressed(gstate)};
		if (!side.HasRowLookup()) {
			RecordStrategy(context, "shape_probe", "unavailable");
			return false;
		}
		auto start = std::chrono::steady_clock::now();
		// The probe spreads its searches over the sources in the order of the waves
		vector<int64_t> ordered_sources;
		if (!gstate.source_group_wave_order.empty()) {
			ordered_sources.reserve(gstate.source_group_wave_order.size());
			for (auto group_idx : gstate.source_group_wave_order) {
				ordered_sources.push_back(gstate.source_group_sources[group_idx]);
			}
		}
		auto shape = GraphShapeProbe::Run(side, NumericCast<idx_t>(GetPathFindingVSize(gstate)),
		                                  ordered_sources.empty() ? gstate.source_group_sources : ordered_sources,
		                                  NumericCast<idx_t>(level_limit));
		auto micros = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start);
		RecordStrategy(context, "shape_probe", shape.Deep() ? "deep" : "not_deep");
		// No commas in a strategy value: the CLI's CSV mode would quote the line and the harness reads it by prefix
		RecordStrategy(context, "shape_probe_outcomes",
		               "deep:" + std::to_string(shape.deep) + "/wide:" + std::to_string(shape.wide) +
		                   "/exhausted:" + std::to_string(shape.exhausted));
		RecordStrategy(context, "shape_probe_max_levels", std::to_string(shape.max_levels));
		if (shape.deep > 0) {
			RecordStrategy(context, "shape_probe_deep_discovered", std::to_string(shape.max_deep_discovered));
		}
		RecordStrategy(context, "shape_probe_us", std::to_string(micros.count()));
		return shape.Deep();
	}

	//! Whether the per-source kernel would search every group from both ends: what EnableBidirectionalSearches and
	//! TryEnableBidirectional accept, asked before the groups' states exist (the states are built for one kernel).
	//! One input row per group stands for one destination.
	bool AllGroupsFromBothEnds() const {
		return BothEndsAvailable() && PairGroupCount() == gstate.source_group_sources.size();
	}

	//! Source groups with one input row: one destination, a pair
	idx_t PairGroupCount() const {
		idx_t pairs = 0;
		for (auto rows : gstate.source_group_row_counts) {
			pairs += rows == 1;
		}
		return pairs;
	}

	//! Whether a group with one destination would be searched from both ends: the switches, the mode, and the other
	//! direction of the graph at hand with row lookup on both sides
	bool BothEndsAvailable() const {
		if (!gstate.settings.bidirectional_pair || !gstate.settings.target_early_termination ||
		    gstate.mode == PathFindingOperatorMode::REACH) {
			return false;
		}
		auto group_count = gstate.source_group_sources.size();
		if (group_count == 0 || gstate.source_group_row_counts.size() != group_count) {
			return false;
		}
		auto &csr_state = *gstate.local_csr_state;
		bool reverse = gstate.search_orientation == PathFindingSearchOrientation::REVERSE;
		SearchGraphSide own {reverse ? csr_state.reverse_partition_csrs : csr_state.partition_csrs,
		                     SearchDeltaCSRs(gstate), SearchSuppressed(gstate)};
		SearchGraphSide opposite;
		if (reverse) {
			opposite = {csr_state.partition_csrs, csr_state.partition_delta_csrs, csr_state.partition_suppressed};
		} else {
			opposite = {csr_state.reverse_partition_csrs, csr_state.reverse_partition_delta_csrs,
			            csr_state.reverse_partition_suppressed};
		}
		return !opposite.csrs.empty() && opposite.HasRowLookup() && own.HasRowLookup();
	}

	//! Groups with one destination are searched from both ends when the other direction of the graph is at hand:
	//! the reverse side of the index (stored, or the forward partitions of an undirected one), or the forward
	//! partitions when the search runs in reverse orientation
	void EnableBidirectionalSearches(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &searches,
	                                 const string &label) const {
		if (!gstate.settings.bidirectional_pair || gstate.mode == PathFindingOperatorMode::REACH) {
			return;
		}
		idx_t enabled = 0;
		if (PreparePairSides()) {
			for (auto &state : searches) {
				enabled += state->TryEnableBidirectional(pair_own_side, pair_opposite_side, pair_scratch_pool);
			}
		}
		RecordStrategy(context, label + "bidirectional_searches", std::to_string(enabled));
	}

	//! The two directions of the graph and the pool of seen bitmaps for the searches from both ends of the query;
	//! false when the other direction is not at hand with row lookup
	bool PreparePairSides() const {
		if (!gstate.settings.bidirectional_pair || gstate.mode == PathFindingOperatorMode::REACH) {
			return false;
		}
		// One copy of each direction and one pool of seen bitmaps for all searches of the query
		if (!pair_opposite_side) {
			if (!pair_own_side) {
				pair_own_side = make_shared_ptr<SearchGraphSide>(
				    SearchGraphSide {SearchPartitionCSRs(), SearchDeltaCSRs(gstate), SearchSuppressed(gstate)});
			}
			pair_opposite_side = make_shared_ptr<SearchGraphSide>(OppositeSide());
			pair_own_side->FillDeltaIndices();
			pair_opposite_side->FillDeltaIndices();
			AttachDirectories();
			pair_scratch_pool = make_shared_ptr<PairSearchScratchPool>();
			pair_sides_usable = !pair_opposite_side->csrs.empty() && pair_opposite_side->HasRowLookup() &&
			                    pair_own_side->HasRowLookup();
		}
		return pair_sides_usable;
	}

	//! The directories of the index for the two sides: a search then asks only the partitions that hold edges of a
	//! vertex. A query without an index (partitions built for the query) has none.
	void AttachDirectories() const {
		if (!GetPathFindingPairSearchDirectory(context) || !gstate.index_snapshot) {
			return;
		}
		idx_t attached = 0;
		for (auto side : {pair_own_side.get(), pair_opposite_side.get()}) {
			attached += AttachDirectory(*side);
		}
		RecordStrategy(context, "pair_directory", attached == 2 ? "index" : (attached == 1 ? "one_side" : "none"));
	}

	//! The index's directory for one direction of the graph; false when there is none for these partitions or the
	//! setting is off
	bool AttachDirectory(SearchGraphSide &side) const {
		if (side.directory) {
			return true;
		}
		if (!GetPathFindingPairSearchDirectory(context) || !gstate.index_snapshot) {
			return false;
		}
		auto &snapshot = *gstate.index_snapshot;
		for (auto &directory : {snapshot.directory, snapshot.reverse_directory}) {
			if (directory && directory->BuiltFor(side.csrs)) {
				side.directory = directory;
				return true;
			}
		}
		return false;
	}

	//! Events for the per-source searches: in rounds bounded by the working-set cap (default), or every
	//! search at once (the former behaviour, experimental_path_finding_operator_source_search_rounds = false)
	void ScheduleSourceSearches(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &searches,
	                            vector<shared_ptr<Event>> &batch_events, const string &label) const {
		if (searches.empty()) {
			return;
		}
		auto threads = std::max<idx_t>(1, gstate.num_threads);
		bool paths = gstate.mode == PathFindingOperatorMode::SHORTEST_PATH;
		auto bytes_per_search = static_cast<double>(GetPathFindingVSize(gstate)) *
		                        static_cast<double>(SourceGroupedIterativeLengthState::BytesPerVertex(paths));
		RecordStrategy(context, label + "source_search_mb",
		               std::to_string(static_cast<idx_t>(bytes_per_search / (1024 * 1024))));
		bool rounds = GetPathFindingSourceSearchRounds(context) && searches.size() > 1;
		if (!rounds) {
			RecordStrategy(context, label + "source_search_rounds", "off");
			for (auto &state : searches) {
				state->concurrent_groups = searches.size();
				batch_events.push_back(make_shared_ptr<PhasedKernelEvent>(state, *pipeline, op));
			}
			return;
		}
		// Searches in flight per round: as many as fit the working-set cap, at most one per thread
		auto in_flight = gstate.settings.CappedCount(bytes_per_search, std::min<idx_t>(threads, searches.size()));
		// The threads divided over the searches in flight, rounded up so that every core has a task (18 searches of
		// one worker each left 14 of 32 cores idle: BI19 paths at SF300 took 63 s instead of 38 s)
		auto workers = (threads + in_flight - 1) / in_flight;
		RecordStrategy(context, label + "source_search_rounds", std::to_string(in_flight));
		RecordStrategy(context, label + "source_search_workers", std::to_string(workers));
		for (auto &state : searches) {
			state->concurrent_groups = std::max<idx_t>(1, threads / workers);
		}
		auto queue = make_shared_ptr<SourceSearchQueue>(searches);
		for (idx_t i = 0; i < in_flight; i++) {
			batch_events.push_back(
			    make_shared_ptr<PhasedKernelEvent>(make_shared_ptr<SourceSearchRoundKernel>(queue), *pipeline, op));
		}
	}

	//! Registers the search endpoint of every row of an output chunk with the group state that searches it, so
	//! that group can stop once all of its destinations are found
	template <class GROUP_OF_ROW>
	void RegisterTargets(DataChunk &chunk, GROUP_OF_ROW group_of_row) const {
		auto &target_column = chunk.data[gstate.search_orientation == PathFindingSearchOrientation::REVERSE ? 0 : 1];
		UnifiedVectorFormat target_format;
		target_column.ToUnifiedFormat(chunk.size(), target_format);
		auto target_data = UnifiedVectorFormat::GetData<int64_t>(target_format);
		for (idx_t row = 0; row < chunk.size(); row++) {
			auto target_idx = target_format.sel->get_index(row);
			auto group = target_format.validity.RowIsValid(target_idx) ? group_of_row(row) : nullptr;
			if (group) {
				group->AddTarget(target_data[target_idx]);
			}
		}
	}

	PathFindingGlobalSinkState &gstate;
	const PhysicalPathFinding &op;
	ClientContext &context;
	//! What the searches from both ends of this query share (EnableBidirectionalSearches)
	mutable shared_ptr<SearchGraphSide> pair_own_side;
	mutable shared_ptr<SearchGraphSide> pair_opposite_side;
	mutable shared_ptr<PairSearchScratchPool> pair_scratch_pool;
	mutable bool pair_sides_usable = false;
};

class PathFindingScheduleEvent : public PathFindingBatchSchedulerEvent {
public:
	PathFindingScheduleEvent(vector<shared_ptr<PathFindingBatch>> batches_p, PathFindingGlobalSinkState &gstate_p,
	                         Pipeline &pipeline_p, const PhysicalPathFinding &op_p, ClientContext &context_p)
	    : PathFindingBatchSchedulerEvent(pipeline_p), batches(std::move(batches_p)), gstate(gstate_p), op(op_p),
	      context(context_p) {
	}

	void FinishEvent() override {
		RecordPartitionedCSRBuild(gstate, context);
		auto batch_events = CreatePathFindingBatchEvents(gstate, batches, *pipeline, *this, op, context);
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

struct EndpointBuildEntry {
	uint32_t src;
	uint16_t local_dst;
};

//! Endpoint with its edge-table row id, used when the query returns paths
struct EndpointBuildEntryWithRow {
	uint32_t src;
	uint16_t local_dst;
	row_t row;
};

static inline EndpointBuildEntry MakeEndpointEntry(uint32_t src, uint16_t local_dst, row_t, EndpointBuildEntry *) {
	return {src, local_dst};
}

static inline EndpointBuildEntryWithRow MakeEndpointEntry(uint32_t src, uint16_t local_dst, row_t row,
                                                          EndpointBuildEntryWithRow *) {
	return {src, local_dst, row};
}

static inline void StoreEntryRow(vector<row_t> &, idx_t, const EndpointBuildEntry &) {
}

static inline void StoreEntryRow(vector<row_t> &rows, idx_t position, const EndpointBuildEntryWithRow &entry) {
	rows[position] = entry.row;
}

//! Builds one destination-range partition from its radix-partitioned endpoints: one scan into an edge array,
//! a radix sort by source in cache, and the sparse rows emitted in one sweep. No per-vertex counter array.
//! With row tracking the entries carry the edge row ids and the partition keeps them per edge position.
template <class ENTRY>
static idx_t BuildCSRFromEndpointPartitionEntries(PathFindingGlobalSinkState &gstate, idx_t partition_idx) {
	auto &endpoint_partitions = gstate.endpoint_partition_data->GetPartitions();
	auto &endpoint_partition = endpoint_partitions[partition_idx];
	auto start_vertex = partition_idx * gstate.endpoint_partition_width;
	auto end_vertex = std::min(start_vertex + gstate.endpoint_partition_width, gstate.vertex_count + 2);
	bool with_rows = gstate.track_edge_rows;

	vector<ENTRY> edges;
	if (endpoint_partition) {
		edges.reserve(endpoint_partition->Count());
		ColumnDataScanState scan;
		DataChunk input;
		endpoint_partition->InitializeScan(scan);
		endpoint_partition->InitializeScanChunk(scan, input);
		while (endpoint_partition->Scan(scan, input)) {
			UnifiedVectorFormat endpoint_format;
			input.data[0].ToUnifiedFormat(endpoint_format);
			auto endpoint_data = UnifiedVectorFormat::GetData<hash_t>(endpoint_format);
			UnifiedVectorFormat row_format;
			const int64_t *row_data = nullptr;
			if (with_rows) {
				input.data[1].ToUnifiedFormat(row_format);
				row_data = UnifiedVectorFormat::GetData<int64_t>(row_format);
			}
			for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
				auto endpoint = endpoint_data[endpoint_format.sel->get_index(row_idx)];
				auto source = UnpackPartitionedEndpointSource(endpoint, gstate.endpoint_radix_bits);
				auto local_destination = endpoint & UINT16_MAX;
				if (static_cast<idx_t>(source) >= gstate.vertex_count ||
				    RadixPartitioning::ApplyMask(endpoint, gstate.endpoint_radix_bits) != partition_idx ||
				    local_destination >= gstate.endpoint_partition_width) {
					throw InternalException(
					    "Packed partitioned endpoint does not match its source or destination partition");
				}
				row_t row = with_rows ? row_data[row_format.sel->get_index(row_idx)] : 0;
				edges.push_back(MakeEndpointEntry(source, NumericCast<uint16_t>(local_destination), row,
				                                  static_cast<ENTRY *>(nullptr)));
			}
		}
	}
	auto endpoint_count = edges.size();
	SampleCSRBuildMemory(gstate);

	vector<ENTRY> scratch;
	vector<idx_t> histogram;
	CSRRadixSortBySource(edges, scratch, histogram, CSRSourceBits(gstate.vertex_count));
	vector<row_t> rows(with_rows ? edges.size() : 0);
	auto partition = CSREmitSparsePartition(
	    start_vertex, end_vertex, gstate.vertex_count, edges,
	    [&](idx_t position, const ENTRY &entry) { StoreEntryRow(rows, position, entry); }, gstate.settings.row_bucket_rows);
	if (with_rows) {
		partition->owned_row_ids = std::move(rows);
		partition->row_ids = partition->owned_row_ids.data();
	}
	gstate.endpoint_partition_csrs[partition_idx] = std::move(partition);
	endpoint_partition.reset();
	SampleCSRBuildMemory(gstate);
	return endpoint_count;
}

static idx_t BuildCSRFromEndpointPartition(PathFindingGlobalSinkState &gstate, idx_t partition_idx) {
	if (gstate.track_edge_rows) {
		return BuildCSRFromEndpointPartitionEntries<EndpointBuildEntryWithRow>(gstate, partition_idx);
	}
	return BuildCSRFromEndpointPartitionEntries<EndpointBuildEntry>(gstate, partition_idx);
}

class PartitionedEndpointBuildTask : public ExecutorTask {
public:
	PartitionedEndpointBuildTask(shared_ptr<Event> event_p, ClientContext &context,
	                             PathFindingGlobalSinkState &gstate_p, const PhysicalPathFinding &op_p)
	    : ExecutorTask(context, std::move(event_p), op_p), gstate(gstate_p) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		idx_t built_count = 0;
		while (true) {
			auto build_order_idx = gstate.next_endpoint_partition.fetch_add(1, std::memory_order_relaxed);
			if (build_order_idx >= gstate.endpoint_partition_build_order.size()) {
				break;
			}
			auto partition_idx = gstate.endpoint_partition_build_order[build_order_idx];
			built_count += BuildCSRFromEndpointPartition(gstate, partition_idx);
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
		idx_t memory_bytes = 0;
		for (auto &partition : gstate.endpoint_partition_csrs) {
			if (!partition) {
				throw InternalException("Partitioned endpoint build did not create all CSR partitions");
			}
			memory_bytes += partition->source_vertices.capacity() * sizeof(uint32_t);
			memory_bytes += partition->row_offsets.capacity() * sizeof(uint32_t);
			memory_bytes += partition->e.capacity() * sizeof(uint16_t);
		}
		auto end_time = std::chrono::steady_clock::now();
		AppendOperatorPhaseTiming(
		    gstate.context_, "endpoint_partition_build", gstate.num_threads, gstate.pair_stats.pair_count,
		    gstate.endpoint_count, gstate.endpoint_partition_csrs.size(),
		    std::chrono::duration<double, std::milli>(end_time - gstate.endpoint_fill_start).count(), memory_bytes);
		AppendOperatorPhaseTiming(
		    gstate.context_, "local_csr_forward", gstate.num_threads, gstate.pair_stats.pair_count,
		    gstate.endpoint_count, gstate.endpoint_partition_csrs.size(),
		    std::chrono::duration<double, std::milli>(end_time - gstate.endpoint_build_start).count(), memory_bytes);
		gstate.local_csr_state->partition_csrs = gstate.endpoint_partition_csrs;
		if (gstate.symmetric_edges) {
			gstate.local_csr_state->reverse_partition_csrs = gstate.local_csr_state->partition_csrs;
		}
		gstate.endpoint_partition_data.reset();
		SampleCSRBuildMemory(gstate);
		auto buffer_peak = gstate.csr_build_buffer_peak_bytes.load(std::memory_order_relaxed);
		auto swap_peak = gstate.csr_build_swap_peak_bytes.load(std::memory_order_relaxed);
		AppendOperatorPhaseTiming(gstate.context_, "csr_build_buffer_manager_baseline", gstate.num_threads,
		                          gstate.pair_stats.pair_count, gstate.endpoint_count,
		                          gstate.endpoint_partition_csrs.size(), 0, gstate.csr_build_buffer_baseline_bytes);
		AppendOperatorPhaseTiming(gstate.context_, "csr_build_buffer_manager_peak", gstate.num_threads,
		                          gstate.pair_stats.pair_count, gstate.endpoint_count,
		                          gstate.endpoint_partition_csrs.size(), 0, buffer_peak);
		AppendOperatorPhaseTiming(
		    gstate.context_, "csr_build_buffer_manager_peak_delta", gstate.num_threads, gstate.pair_stats.pair_count,
		    gstate.endpoint_count, gstate.endpoint_partition_csrs.size(), 0,
		    buffer_peak > gstate.csr_build_buffer_baseline_bytes ? buffer_peak - gstate.csr_build_buffer_baseline_bytes
		                                                         : 0);
		AppendOperatorPhaseTiming(gstate.context_, "csr_build_buffer_manager_swap_peak", gstate.num_threads,
		                          gstate.pair_stats.pair_count, gstate.endpoint_count,
		                          gstate.endpoint_partition_csrs.size(), 0, swap_peak);
		AppendOperatorPhaseTiming(gstate.context_, "csr_build_buffer_manager_swap_baseline", gstate.num_threads,
		                          gstate.pair_stats.pair_count, gstate.endpoint_count,
		                          gstate.endpoint_partition_csrs.size(), 0, gstate.csr_build_swap_baseline_bytes);
		AppendOperatorPhaseTiming(
		    gstate.context_, "csr_build_buffer_manager_swap_peak_delta", gstate.num_threads,
		    gstate.pair_stats.pair_count, gstate.endpoint_count, gstate.endpoint_partition_csrs.size(), 0,
		    swap_peak > gstate.csr_build_swap_baseline_bytes ? swap_peak - gstate.csr_build_swap_baseline_bytes : 0);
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
	bool endpoint_input = route == PathFindingInputRoute::BUFFERED_ENDPOINTS ||
	                      route == PathFindingInputRoute::PRECOUNTED_ENDPOINTS;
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
		std::vector<std::vector<LocalCSRBuildPartition>> empty_buffers;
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

void ScheduleLocalCSRBuildThenPathFinding(PathFindingGlobalSinkState &gstate,
                                          vector<shared_ptr<PathFindingBatch>> batches, Pipeline &pipeline,
                                          Event &event, const PhysicalPathFinding &op, ClientContext &context) {
	ScheduleLocalCSRBuildThen(gstate, pipeline, event, op, context, [&]() {
		return make_shared_ptr<PathFindingScheduleEvent>(std::move(batches), gstate, pipeline, op, context);
	});
}

void ScheduleLocalCSRBuildThenSourceGrouped(PathFindingGlobalSinkState &gstate, Pipeline &pipeline, Event &event,
                                            const PhysicalPathFinding &op, ClientContext &context) {
	ScheduleLocalCSRBuildThen(gstate, pipeline, event, op, context, [&]() {
		return make_shared_ptr<SourceGroupedScheduleEvent>(gstate, pipeline, op, context);
	});
}

struct SourceGroupBuildState {
	int64_t source;
	idx_t row_count = 0;
};

//! single_source: the source every pair searches from, when TryGetExactSingleSearchSource found one
SinkFinalizeType FinalizeSourceGroupedPathFindingPhase(PathFindingGlobalSinkState &gstate, Pipeline &pipeline,
                                                       Event &event, const PhysicalPathFinding &op,
                                                       ClientContext &context, optional_idx single_source) {
	auto start_time = std::chrono::steady_clock::now();
	RecordStrategy(context, "scheduling", "source_grouped");
	if (single_source.IsValid()) {
		auto output_chunk_count = gstate.global_output_batches.size();
		gstate.source_group_sources.push_back(NumericCast<int64_t>(single_source.GetIndex()));
		gstate.source_group_row_counts.push_back(gstate.pair_stats.pair_count);
		gstate.source_group_output_chunks.push_back(std::move(gstate.global_output_batches));
		gstate.source_group_zero_copy = true;
		gstate.use_source_grouping = true;
		auto end_time = std::chrono::steady_clock::now();
		auto build_ms = std::chrono::duration<double, std::milli>(end_time - start_time).count();
		AppendOperatorPhaseTiming(context, "source_group_zero_copy", gstate.num_threads, gstate.pair_stats.pair_count,
		                          1, output_chunk_count, build_ms, 0);
		ScheduleLocalCSRBuildThenSourceGrouped(gstate, pipeline, event, op, context);
		return FinishPathFindingChild(gstate, context);
	}

	std::unordered_map<int64_t, idx_t> source_to_group;
	vector<SourceGroupBuildState> groups;
	bool reach = gstate.mode == PathFindingOperatorMode::REACH;

	for (auto &chunk : gstate.global_output_batches) {
		vector<idx_t> output_states;
		output_states.reserve(chunk->size());
		UnifiedVectorFormat src_format;
		UnifiedVectorFormat dst_format;
		chunk->data[0].ToUnifiedFormat(src_format);
		chunk->data[1].ToUnifiedFormat(dst_format);
		auto src_data = UnifiedVectorFormat::GetData<int64_t>(src_format);
		auto dst_data = UnifiedVectorFormat::GetData<int64_t>(dst_format);

		for (idx_t row = 0; row < chunk->size(); row++) {
			auto src_idx = src_format.sel->get_index(row);
			auto dst_idx = dst_format.sel->get_index(row);
			if (!src_format.validity.RowIsValid(src_idx) || !dst_format.validity.RowIsValid(dst_idx)) {
				// No group searches this row; the scatter emits NULL for it (reach: the row reaches only itself)
				output_states.push_back(DConstants::INVALID_INDEX);
				if (reach) {
					gstate.reach_ungrouped_rows.emplace_back(chunk.get(), row);
				}
				continue;
			}
			auto source = gstate.search_orientation == PathFindingSearchOrientation::REVERSE ? dst_data[dst_idx]
			                                                                                 : src_data[src_idx];
			auto entry = source_to_group.find(source);
			if (entry == source_to_group.end()) {
				auto group_idx = groups.size();
				source_to_group.emplace(source, group_idx);
				SourceGroupBuildState group;
				group.source = source;
				groups.push_back(std::move(group));
				entry = source_to_group.find(source);
			}
			groups[entry->second].row_count++;
			if (reach) {
				gstate.source_group_rows.resize(groups.size());
				gstate.source_group_rows[entry->second].emplace_back(chunk.get(), row);
			}
			output_states.push_back(entry->second);
		}
		gstate.source_group_output_states.push_back(std::move(output_states));
	}

	// The waves take the groups 256 at a time. Ordered by the id of their source, the sources of a wave are
	// neighbours in the id space: where the ids follow the graph's structure their searches cover the same vertices
	// and a level has fewer vertices with an active lane (LDBC knows, whose edges all point to the larger id: 65,536
	// pairs at SF300 in 6.8 s instead of 10.2 s); where they do not, the order of the groups is free. The pairs'
	// order of first appearance remains behind the switch (microbench configuration arrival_group_order).
	bool sort_groups = GetPathFindingSortSourceGroups(context) && groups.size() > 1;
	RecordStrategy(context, "source_group_order", sort_groups ? "source_id" : "arrival");
	if (sort_groups && !std::is_sorted(groups.begin(), groups.end(),
	                                   [](const SourceGroupBuildState &left, const SourceGroupBuildState &right) {
		                                   return left.source < right.source;
	                                   })) {
		// Only the order of the waves: the groups keep their numbers (the order of first appearance), so the
		// rows of the input still meet their groups in memory order when the destinations are registered and
		// when the results are read
		auto &order = gstate.source_group_wave_order;
		order.resize(groups.size());
		std::iota(order.begin(), order.end(), idx_t(0));
		std::sort(order.begin(), order.end(),
		          [&](idx_t left, idx_t right) { return groups[left].source < groups[right].source; });
	}

	idx_t output_chunk_count = gstate.global_output_batches.size();
	for (auto &group : groups) {
		gstate.source_group_sources.push_back(group.source);
		gstate.source_group_row_counts.push_back(group.row_count);
		gstate.source_group_output_chunks.emplace_back();
	}

	auto end_time = std::chrono::steady_clock::now();
	auto build_ms = std::chrono::duration<double, std::milli>(end_time - start_time).count();
	AppendOperatorPhaseTiming(context, "source_group_build", gstate.num_threads, gstate.pair_stats.pair_count,
	                          groups.size(), output_chunk_count, build_ms, 0);

	gstate.source_group_preserve_output_order = true;
	gstate.use_source_grouping = true;
	ScheduleLocalCSRBuildThenSourceGrouped(gstate, pipeline, event, op, context);
	return FinishPathFindingChild(gstate, context);
}

SinkFinalizeType FinalizeCSRIdPhase(PathFindingGlobalSinkState &gstate) {
	++gstate.child;
	return SinkFinalizeType::READY;
}

SinkFinalizeType FinalizeEndpointPairPhase(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	// The pairs are analysed once the edges are in (FinalizePathFindingPhase); endpoint inputs are forward-only,
	// so nothing about the pairs has to be known before the CSR build
	gstate.search_orientation = PathFindingSearchOrientation::FORWARD;
	++gstate.child;
	return SinkFinalizeType::READY;
}

SinkFinalizeType FinalizeGlobalDeduplicatedPathFindingPhase(PathFindingGlobalSinkState &gstate, Pipeline &pipeline,
                                                            Event &event, const PhysicalPathFinding &op,
                                                            ClientContext &context) {
	auto start_time = std::chrono::steady_clock::now();
	auto pair_types = gstate.global_pairs->Types();
	std::unordered_map<PairKey, idx_t, PairKeyHash> unique_pair_to_row;
	unique_pair_to_row.reserve(gstate.global_pairs->Count());
	vector<std::pair<idx_t, idx_t>> unique_source_rows;
	unique_source_rows.reserve(gstate.global_pairs->Count());
	PathFindingPairStats pair_stats;
	HyperLogLog distinct_srcs;
	HyperLogLog distinct_dsts;

	bool has_duplicates = false;
	idx_t input_count = 0;
	while (gstate.global_scan_state.next_row_index < gstate.global_pairs->Count()) {
		auto current_chunk = make_shared_ptr<DataChunk>();
		current_chunk->Initialize(context, pair_types);
		gstate.global_pairs->Scan(gstate.global_scan_state, *current_chunk);
		AccumulatePairStats(*current_chunk, pair_stats, distinct_srcs, distinct_dsts);

		auto output_batch_idx = gstate.global_output_batches.size();
		vector<idx_t> output_to_search;
		output_to_search.reserve(current_chunk->size());

		UnifiedVectorFormat src_format;
		UnifiedVectorFormat dst_format;
		current_chunk->data[0].ToUnifiedFormat(src_format);
		current_chunk->data[1].ToUnifiedFormat(dst_format);
		auto src_data = UnifiedVectorFormat::GetData<int64_t>(src_format);
		auto dst_data = UnifiedVectorFormat::GetData<int64_t>(dst_format);

		for (idx_t row = 0; row < current_chunk->size(); row++) {
			auto key = GetPairKey(src_format, dst_format, src_data, dst_data, row);
			auto entry = unique_pair_to_row.find(key);
			if (entry != unique_pair_to_row.end()) {
				output_to_search.push_back(entry->second);
				has_duplicates = true;
			} else {
				auto unique_row = unique_source_rows.size();
				unique_pair_to_row.emplace(key, unique_row);
				unique_source_rows.emplace_back(output_batch_idx, row);
				output_to_search.push_back(unique_row);
			}
			input_count++;
		}

		gstate.global_output_batches.push_back(current_chunk);
		gstate.global_output_to_search.push_back(std::move(output_to_search));
	}
	FinalizePairStats(gstate, pair_stats, distinct_srcs, distinct_dsts);
	gstate.search_orientation = ChooseSupportedSearchOrientation(gstate, context);

	auto duplicate_count = input_count - unique_source_rows.size();
	RecordStrategy(context, "orientation", OrientationName(gstate.search_orientation));
	RecordStrategy(context, "dedupe", "true");
	RecordStrategy(context, "duplicate_pairs", std::to_string(duplicate_count));
	idx_t remap_memory = 0;
	if (has_duplicates) {
		for (auto &mapping : gstate.global_output_to_search) {
			remap_memory += mapping.capacity() * sizeof(idx_t);
		}
	}
	auto build_end_time = std::chrono::steady_clock::now();
	auto build_ms = std::chrono::duration<double, std::milli>(build_end_time - start_time).count();
	AppendOperatorPhaseTiming(context, "dedupe_build", gstate.num_threads, input_count, unique_source_rows.size(),
	                          duplicate_count, build_ms, remap_memory);

	if (!has_duplicates) {
		vector<shared_ptr<PathFindingBatch>> batches;
		batches.reserve(gstate.global_output_batches.size());
		for (auto &output_batch : gstate.global_output_batches) {
			batches.push_back(CreateOrientedPathFindingBatch(context, gstate.search_orientation, output_batch,
			                                                 gstate.next_batch_index++));
		}
		ScheduleLocalCSRBuildThenPathFinding(gstate, std::move(batches), pipeline, event, op, context);
		gstate.global_output_batches.clear();
		gstate.global_output_to_search.clear();
		gstate.use_global_deduplication = false;
		return FinishPathFindingChild(gstate, context);
	}

	gstate.use_global_deduplication = true;
	idx_t unique_row = 0;
	vector<shared_ptr<PathFindingBatch>> batches;
	while (unique_row < unique_source_rows.size()) {
		auto search_chunk = make_shared_ptr<DataChunk>();
		search_chunk->Initialize(context, pair_types);
		idx_t chunk_count = 0;
		while (unique_row < unique_source_rows.size() && chunk_count < STANDARD_VECTOR_SIZE) {
			auto source = unique_source_rows[unique_row];
			auto &output_batch = *gstate.global_output_batches[source.first];
			if (gstate.search_orientation == PathFindingSearchOrientation::REVERSE) {
				search_chunk->data[0].SetValue(chunk_count, output_batch.GetValue(1, source.second));
				search_chunk->data[1].SetValue(chunk_count, output_batch.GetValue(0, source.second));
			} else {
				search_chunk->data[0].SetValue(chunk_count, output_batch.GetValue(0, source.second));
				search_chunk->data[1].SetValue(chunk_count, output_batch.GetValue(1, source.second));
			}
			unique_row++;
			chunk_count++;
		}
		search_chunk->SetChildCardinality(chunk_count);
		auto batch = make_shared_ptr<PathFindingBatch>(search_chunk, search_chunk, gstate.next_batch_index++);
		batches.push_back(std::move(batch));
	}
	ScheduleLocalCSRBuildThenPathFinding(gstate, std::move(batches), pipeline, event, op, context);
	return FinishPathFindingChild(gstate, context);
}

SinkFinalizeType FinalizePathFindingPhase(PathFindingGlobalSinkState &gstate, Pipeline &pipeline, Event &event,
                                          const PhysicalPathFinding &op, ClientContext &context) {
	if (gstate.global_pairs->Count() == 0) {
		return SinkFinalizeType::READY;
	}

	auto analysis_start = std::chrono::steady_clock::now();
	// The pairs are materialised into the output chunks by several threads sharing one scan (the order of the
	// chunks is free), each translating keys and accumulating statistics for its chunks; the statistics are
	// merged below. The chunks remain live until BFS finishes and cannot reference the scan state's buffer
	// handles: under memory pressure, a zero-copy scan can evict or reuse an earlier chunk's backing block,
	// silently corrupting the retained source/destination pairs.
	auto pair_types = gstate.global_pairs->Types();
	idx_t thread_count = std::max<idx_t>(1, std::min<idx_t>(gstate.num_threads, gstate.global_pairs->ChunkCount()));
	vector<vector<shared_ptr<DataChunk>>> thread_batches(thread_count);
	vector<PathFindingPairStats> thread_stats(thread_count);
	vector<HyperLogLog> thread_distinct_srcs(thread_count);
	vector<HyperLogLog> thread_distinct_dsts(thread_count);
	ColumnDataParallelScanState parallel_scan;
	gstate.global_pairs->InitializeScan(parallel_scan, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
	ParallelFor(thread_count, thread_count, [&](idx_t thread_idx, idx_t, idx_t) {
		ColumnDataLocalScanState local_scan;
		while (true) {
			auto current_chunk = make_shared_ptr<DataChunk>();
			current_chunk->Initialize(context, pair_types);
			if (!gstate.global_pairs->Scan(parallel_scan, local_scan, *current_chunk)) {
				break;
			}
			if (gstate.index_snapshot) {
				TranslatePairKeysInPlace(*gstate.index_snapshot, *current_chunk);
			}
			AccumulatePairStats(*current_chunk, thread_stats[thread_idx], thread_distinct_srcs[thread_idx],
			                    thread_distinct_dsts[thread_idx]);
			thread_batches[thread_idx].push_back(std::move(current_chunk));
		}
	});
	PathFindingPairStats pair_stats;
	HyperLogLog distinct_srcs;
	HyperLogLog distinct_dsts;
	for (idx_t thread_idx = 0; thread_idx < thread_count; thread_idx++) {
		MergePairStats(pair_stats, thread_stats[thread_idx]);
		distinct_srcs.Merge(thread_distinct_srcs[thread_idx]);
		distinct_dsts.Merge(thread_distinct_dsts[thread_idx]);
		for (auto &chunk : thread_batches[thread_idx]) {
			gstate.global_output_batches.push_back(std::move(chunk));
		}
	}
	FinalizePairStats(gstate, pair_stats, distinct_srcs, distinct_dsts);
	auto analysis_end = std::chrono::steady_clock::now();
	AppendOperatorPhaseTiming(context, "pair_analysis", gstate.num_threads, gstate.pair_stats.pair_count,
	                          gstate.pair_stats.distinct_src_count, gstate.pair_stats.distinct_dst_count,
	                          std::chrono::duration<double, std::milli>(analysis_end - analysis_start).count(), 0);
	gstate.search_orientation = ChooseSupportedSearchOrientation(gstate, context);
	RecordStrategy(context, "mode", PathFindingModeName(gstate.mode));
	RecordStrategy(context, "pairs", std::to_string(gstate.pair_stats.pair_count));
	RecordStrategy(context, "distinct_src", std::to_string(gstate.pair_stats.distinct_src_count));
	RecordStrategy(context, "distinct_dst", std::to_string(gstate.pair_stats.distinct_dst_count));
	RecordStrategy(context, "orientation", OrientationName(gstate.search_orientation));
	bool source_grouped = ShouldUseSourceGroupedIterativeLength(gstate, context);
	int64_t single_source_value;
	optional_idx single_source;
	if (TryGetExactSingleSearchSource(gstate, single_source_value)) {
		single_source = NumericCast<idx_t>(single_source_value);
	}
	// Every pair from one source: the pairs are the group's destination list as they are, no rescan
	if (source_grouped && single_source.IsValid()) {
		return FinalizeSourceGroupedPathFindingPhase(gstate, pipeline, event, op, context, single_source);
	}

	// The dedupe path rescans the raw pairs, which for an index-backed query are keys rather than ids
	if (GetPathFindingDeduplicatePairs(context) && !gstate.index_snapshot &&
	    gstate.mode == PathFindingOperatorMode::ITERATIVE_LENGTH) {
		gstate.global_output_batches.clear();
		gstate.global_pairs->InitializeScan(gstate.global_scan_state, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
		return FinalizeGlobalDeduplicatedPathFindingPhase(gstate, pipeline, event, op, context);
	}

	if (source_grouped) {
		return FinalizeSourceGroupedPathFindingPhase(gstate, pipeline, event, op, context, single_source);
	}

	vector<shared_ptr<PathFindingBatch>> oriented_batches;
	oriented_batches.reserve(gstate.global_output_batches.size());
	for (auto &output_batch : gstate.global_output_batches) {
		oriented_batches.push_back(CreateOrientedPathFindingBatch(context, gstate.search_orientation, output_batch,
		                                                          gstate.next_batch_index++));
	}
	ScheduleLocalCSRBuildThenPathFinding(gstate, std::move(oriented_batches), pipeline, event, op, context);
	return FinishPathFindingChild(gstate, context);
}

} // namespace

PhysicalPathFinding::PhysicalPathFinding(PhysicalPlan &physical_plan, LogicalExtensionOperator &op,
                                         PhysicalOperator &pairs, PhysicalOperator *csr, PhysicalOperator *counts)
    : PhysicalComparisonJoin(physical_plan, op, TYPE, {}, JoinType::INNER, op.estimated_cardinality) {
	children.push_back(pairs);
	if (counts) {
		children.push_back(*counts);
	}
	if (csr) {
		children.push_back(*csr);
	}
	expressions = std::move(op.expressions);
	estimated_cardinality = op.estimated_cardinality;
	auto &path_finding_op = op.Cast<LogicalPathFindingOperator>();
	mode = path_finding_op.mode;
	input = path_finding_op.input;
}

vector<LogicalType> PhysicalPathFinding::PairTypes() const {
	vector<LogicalType> types(PAIR_PREFIX_COLUMNS, LogicalType::BIGINT);
	auto &input_types = children[0].get().GetTypes();
	types.insert(types.end(), input_types.begin(), input_types.end());
	return types;
}

static bool IsPathFindingFunction(const Expression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	       IsPathFindingMarkerName(expr.Cast<BoundFunctionExpression>().Function().GetName().GetIdentifierName());
}

static BoundFunctionExpression *FindPathFindingFunction(Expression &expr) {
	if (IsPathFindingFunction(expr)) {
		return &expr.Cast<BoundFunctionExpression>();
	}
	BoundFunctionExpression *result = nullptr;
	ExpressionIterator::EnumerateChildren(expr, [&](unique_ptr<Expression> &child) {
		if (!result) {
			result = FindPathFindingFunction(*child);
		}
	});
	return result;
}

BoundFunctionExpression &PhysicalPathFinding::PathFindingFunction(Expression &expr) {
	auto result = FindPathFindingFunction(expr);
	if (!result) {
		throw InternalException("Path-finding operator expression does not contain a path-finding function");
	}
	return *result;
}

const BoundFunctionExpression &PhysicalPathFinding::PathFindingFunction(const Expression &expr) {
	return PathFindingFunction(const_cast<Expression &>(expr));
}

//! Assembles an output chunk: the pair input's columns followed by the result column. A pair with equal non-NULL
//! endpoints has distance 0 and the path [endpoint] on every route, whether or not the vertex has edges; a
//! kernel reports NULL for it when the vertex is unknown to an index snapshot.
static void EmitPathFindingOutput(DataChunk &result, DataChunk &pairs, Vector &results) {
	auto count = pairs.size();
	auto pass_through = pairs.ColumnCount() - PhysicalPathFinding::PAIR_PREFIX_COLUMNS;
	D_ASSERT(result.ColumnCount() == pass_through + 1);

	results.Flatten();
	auto &result_validity = FlatVector::ValidityMutable(results);
	{
		UnifiedVectorFormat src_format;
		UnifiedVectorFormat dst_format;
		pairs.data[2].ToUnifiedFormat(src_format);
		pairs.data[3].ToUnifiedFormat(dst_format);
		auto src_keys = UnifiedVectorFormat::GetData<int64_t>(src_format);
		auto dst_keys = UnifiedVectorFormat::GetData<int64_t>(dst_format);
		bool return_paths = results.GetType().id() == LogicalTypeId::LIST;
		for (idx_t row = 0; row < count; row++) {
			if (result_validity.RowIsValid(row)) {
				continue;
			}
			auto src_idx = src_format.sel->get_index(row);
			auto dst_idx = dst_format.sel->get_index(row);
			if (!src_format.validity.RowIsValid(src_idx) || !dst_format.validity.RowIsValid(dst_idx) ||
			    src_keys[src_idx] != dst_keys[dst_idx]) {
				continue;
			}
			result_validity.SetValid(row);
			if (return_paths) {
				auto offset = ListVector::GetListSize(results);
				ListVector::PushBack(results, Value::BIGINT(src_keys[src_idx]));
				FlatVector::GetDataMutable<list_entry_t>(results)[row] = list_entry_t(offset, 1);
			} else {
				FlatVector::GetDataMutable<int64_t>(results)[row] = 0;
			}
		}
	}

	for (idx_t i = 0; i < pass_through; i++) {
		result.data[i].Reference(pairs.data[PhysicalPathFinding::PAIR_PREFIX_COLUMNS + i]);
	}
	result.data[pass_through].Reference(results);
	result.SetChildCardinality(count);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
PathFindingLocalSinkState::PathFindingLocalSinkState(ClientContext &context, const PhysicalPathFinding &op)
    : local_pairs(context, op.PairTypes()), pair_executor(context), context(context) {
	auto &arguments = PhysicalPathFinding::PathFindingFunction(*op.expressions[0]).GetChildren();
	pair_executor.AddExpression(*arguments[0]);
	pair_executor.AddExpression(*arguments[1]);
	pair_keys.Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT});
	pair_chunk.InitializeEmpty(op.PairTypes());
}

void PathFindingLocalSinkState::SinkPairs(DataChunk &input) {
	pair_keys.Reset();
	pair_executor.Execute(input, pair_keys);
	// Search columns and key columns start out identical; an index snapshot translates the search columns in place
	pair_chunk.data[0].Reference(pair_keys.data[0]);
	pair_chunk.data[1].Reference(pair_keys.data[1]);
	pair_chunk.data[2].Reference(pair_keys.data[0]);
	pair_chunk.data[3].Reference(pair_keys.data[1]);
	for (idx_t i = 0; i < input.ColumnCount(); i++) {
		pair_chunk.data[PhysicalPathFinding::PAIR_PREFIX_COLUMNS + i].Reference(input.data[i]);
	}
	pair_chunk.SetChildCardinality(input.size());
	local_pairs.Append(pair_chunk);
}

static void InitializePrecountedEndpointState(PathFindingGlobalSinkState &gstate) {
	lock_guard<mutex> initialize_lock(gstate.endpoint_init_lock);
	if (gstate.endpoint_counts_initialized) {
		return;
	}
	gstate.endpoint_build_start = std::chrono::steady_clock::now();
	gstate.endpoint_build_started = true;
	gstate.endpoint_partition_width =
	    GetBufferedPartitionedCSRWidth(gstate.vertex_count, gstate.num_threads, gstate.context_);
	auto partition_count =
	    (gstate.vertex_count + 2 + gstate.endpoint_partition_width - 1) / gstate.endpoint_partition_width;
	gstate.endpoint_partition_csrs.reserve(partition_count);
	for (idx_t partition_idx = 0; partition_idx < partition_count; partition_idx++) {
		auto start_vertex = partition_idx * gstate.endpoint_partition_width;
		auto end_vertex = std::min(start_vertex + gstate.endpoint_partition_width, gstate.vertex_count + 2);
		gstate.endpoint_partition_csrs.push_back(
		    make_shared_ptr<LocalCSR>(start_vertex, end_vertex, gstate.vertex_count, true));
	}
	gstate.endpoint_counts_initialized = true;
}

static void SinkPrecountEndpoints(PathFindingGlobalSinkState &gstate, PathFindingLocalSinkState &lstate,
                                  DataChunk &input) {
	if (input.size() == 0) {
		return;
	}
	if (input.data.size() != 2) {
		throw InternalException("Pre-counted endpoint scan expected src and dst columns");
	}
	InitializePrecountedEndpointState(gstate);
	UnifiedVectorFormat src_format;
	UnifiedVectorFormat dst_format;
	input.data[0].ToUnifiedFormat(src_format);
	input.data[1].ToUnifiedFormat(dst_format);
	auto src_data = UnifiedVectorFormat::GetData<int64_t>(src_format);
	auto dst_data = UnifiedVectorFormat::GetData<int64_t>(dst_format);
	for (idx_t row = 0; row < input.size(); row++) {
		auto src_idx = src_format.sel->get_index(row);
		auto dst_idx = dst_format.sel->get_index(row);
		if (!src_format.validity.RowIsValid(src_idx) || !dst_format.validity.RowIsValid(dst_idx)) {
			throw ConstraintException("Path-finding graph endpoints cannot be NULL");
		}
		auto src = src_data[src_idx];
		auto dst = dst_data[dst_idx];
		if (src < 0 || dst < 0 || static_cast<idx_t>(src) >= gstate.vertex_count ||
		    static_cast<idx_t>(dst) >= gstate.vertex_count) {
			throw ConstraintException("Path-finding graph endpoint is outside the vertex rowid range");
		}
		auto partition_idx = static_cast<idx_t>(dst) / gstate.endpoint_partition_width;
		gstate.endpoint_partition_csrs[partition_idx]->v[static_cast<idx_t>(src) + 1].fetch_add(
		    1, std::memory_order_relaxed);
	}
	lstate.local_counted_endpoint_count += input.size();
}

void PathFindingLocalSinkState::SinkBufferedEndpoints(PathFindingGlobalSinkState &gstate, DataChunk &input) {
	if (input.size() == 0) {
		return;
	}
	if (input.data.size() != 2 && input.data.size() != 3) {
		throw InternalException("Partitioned endpoint input expected src and dst columns");
	}
	if (gstate.track_edge_rows && input.data.size() != 3) {
		throw InvalidInputException("shortestpathoperator over an endpoint input needs the edge row id: "
		                            "struct_pack(src := ..., dst := ..., id := <edge rowid>)");
	}
	if (!gstate.endpoint_build_started) {
		lock_guard<mutex> initialize_lock(gstate.endpoint_init_lock);
		if (!gstate.endpoint_build_started) {
			gstate.endpoint_build_start = std::chrono::steady_clock::now();
			gstate.endpoint_build_started = true;
		}
	}
	if (!local_endpoint_partition_data) {
		local_endpoint_partition_data = gstate.endpoint_partition_data->CreateShared();
		endpoint_partition_append_state = make_uniq<PartitionedColumnDataAppendState>();
		local_endpoint_partition_data->InitializeAppendState(*endpoint_partition_append_state);
		vector<LogicalType> endpoint_types {LogicalType::HASH};
		if (gstate.track_edge_rows) {
			endpoint_types.push_back(LogicalType::BIGINT);
		}
		endpoint_partition_chunk.Initialize(context, endpoint_types);
	}

	UnifiedVectorFormat src_format;
	UnifiedVectorFormat dst_format;
	UnifiedVectorFormat id_format;
	input.data[0].ToUnifiedFormat(src_format);
	input.data[1].ToUnifiedFormat(dst_format);
	auto src_data = UnifiedVectorFormat::GetData<int64_t>(src_format);
	auto dst_data = UnifiedVectorFormat::GetData<int64_t>(dst_format);
	const int64_t *id_data = nullptr;
	if (gstate.track_edge_rows) {
		input.data[2].ToUnifiedFormat(id_format);
		id_data = UnifiedVectorFormat::GetData<int64_t>(id_format);
	}
	endpoint_partition_chunk.Reset();
	endpoint_partition_chunk.SetChildCardinality(input.size());
	auto output_endpoint = FlatVector::Writer<hash_t>(endpoint_partition_chunk.data[0], input.size());
	auto output_rows = gstate.track_edge_rows ? FlatVector::GetDataMutable<int64_t>(endpoint_partition_chunk.data[1]) : nullptr;
	for (idx_t row = 0; row < input.size(); row++) {
		auto src_idx = src_format.sel->get_index(row);
		auto dst_idx = dst_format.sel->get_index(row);
		if (!src_format.validity.RowIsValid(src_idx) || !dst_format.validity.RowIsValid(dst_idx)) {
			throw ConstraintException("Path-finding graph endpoints cannot be NULL");
		}
		if (output_rows) {
			auto id_idx = id_format.sel->get_index(row);
			if (!id_format.validity.RowIsValid(id_idx)) {
				throw ConstraintException("Path-finding edge row ids cannot be NULL");
			}
			output_rows[row] = id_data[id_idx];
		}
		auto src = src_data[src_idx];
		auto dst = dst_data[dst_idx];
		if (src < 0 || dst < 0 || static_cast<idx_t>(src) >= gstate.vertex_count ||
		    static_cast<idx_t>(dst) >= gstate.vertex_count) {
			throw ConstraintException("Path-finding graph endpoint is outside the vertex rowid range");
		}
		auto partition_idx = static_cast<idx_t>(dst) / gstate.endpoint_partition_width;
		auto local_dst = static_cast<idx_t>(dst) - partition_idx * gstate.endpoint_partition_width;
		if (partition_idx >= gstate.endpoint_logical_partition_count || local_dst > UINT16_MAX) {
			throw InternalException("Partitioned endpoint is outside the logical destination partition range");
		}
		output_endpoint.WriteValue(PackPartitionedEndpoint(
		    NumericCast<uint32_t>(src), partition_idx, NumericCast<uint16_t>(local_dst), gstate.endpoint_radix_bits));
	}
	local_endpoint_partition_data->Append(*endpoint_partition_append_state, endpoint_partition_chunk);
	local_counted_endpoint_count += input.size();
}

static void SinkPreallocatedEndpoints(PathFindingGlobalSinkState &gstate, PathFindingLocalSinkState &lstate,
                                      DataChunk &input) {
	if (input.size() == 0) {
		return;
	}
	if (input.data.size() != 2) {
		throw InternalException("Pre-counted endpoint fill expected src and dst columns");
	}
	if (!gstate.endpoint_counts_initialized || !gstate.endpoint_counts_finalized) {
		throw InternalException("Endpoint fill started before count finalization");
	}
	UnifiedVectorFormat src_format;
	UnifiedVectorFormat dst_format;
	input.data[0].ToUnifiedFormat(src_format);
	input.data[1].ToUnifiedFormat(dst_format);
	auto src_data = UnifiedVectorFormat::GetData<int64_t>(src_format);
	auto dst_data = UnifiedVectorFormat::GetData<int64_t>(dst_format);
	for (idx_t row = 0; row < input.size(); row++) {
		auto src_idx = src_format.sel->get_index(row);
		auto dst_idx = dst_format.sel->get_index(row);
		if (!src_format.validity.RowIsValid(src_idx) || !dst_format.validity.RowIsValid(dst_idx)) {
			throw ConstraintException("Path-finding graph endpoints cannot be NULL");
		}
		auto src = src_data[src_idx];
		auto dst = dst_data[dst_idx];
		if (src < 0 || dst < 0 || static_cast<idx_t>(src) >= gstate.vertex_count ||
		    static_cast<idx_t>(dst) >= gstate.vertex_count) {
			throw ConstraintException("Path-finding graph endpoint is outside the vertex rowid range");
		}
		auto partition_idx = static_cast<idx_t>(dst) / gstate.endpoint_partition_width;
		auto &partition = *gstate.endpoint_partition_csrs[partition_idx];
		auto position = partition.v[static_cast<idx_t>(src) + 1].fetch_add(1, std::memory_order_relaxed);
		if (position >= partition.e.size()) {
			throw InternalException("Pre-counted endpoint cursor exceeded its allocated partition");
		}
		partition.e[position] = NumericCast<uint16_t>(static_cast<idx_t>(dst) - partition.start_vertex);
	}
	lstate.local_filled_endpoint_count += input.size();
}

PathFindingGlobalSinkState::PathFindingGlobalSinkState(ClientContext &context, const PhysicalPathFinding &op)
    : settings(context), context_(context) {
	global_pairs = make_uniq<ColumnDataCollection>(context, op.PairTypes());

	global_pairs->InitializeScan(global_scan_state);
	route = op.input.route;
	vertex_count = op.input.vertex_count;
	expected_edge_count = op.input.edge_count;
	max_depth = op.input.max_depth;
	if (route == PathFindingInputRoute::CSR_INDEX && CSRIndex::IsCacheKey(op.input.cache_key)) {
		index_snapshot = CSRIndex::ResolveCacheKey(context, op.input.cache_key);
		if (!index_snapshot) {
			throw InvalidInputException(
			    "The CSR index behind '%s' has no snapshot for this transaction; rerun the query", op.input.cache_key);
		}
		vertex_count = index_snapshot->vertex_count;
		expected_edge_count = index_snapshot->edge_count;
		endpoint_partition_width = index_snapshot->partition_width;
	}
	symmetric_edges = (index_snapshot && index_snapshot->undirected) || op.input.undirected;
	auto &scheduler = TaskScheduler::GetScheduler(context);
	num_threads = scheduler.NumberOfThreads();
	mode = op.mode;
	// Paths report edges by row id, so the endpoint input of a path query carries them through the build
	bool buffered_endpoints = route == PathFindingInputRoute::BUFFERED_ENDPOINTS;
	track_edge_rows = buffered_endpoints && mode == PathFindingOperatorMode::SHORTEST_PATH;
	if (buffered_endpoints) {
		endpoint_radix_bits = GetBufferedPartitionedCSRRadixBits(vertex_count, num_threads, context);
		endpoint_partition_width = GetBufferedPartitionedCSRWidth(vertex_count, num_threads, context);
		endpoint_logical_partition_count =
		    GetBufferedPartitionedCSRLogicalPartitionCount(vertex_count, num_threads, context);
		vector<LogicalType> endpoint_types {LogicalType::HASH};
		if (track_edge_rows) {
			endpoint_types.push_back(LogicalType::BIGINT);
		}
		endpoint_partition_data =
		    make_uniq<RadixPartitionedColumnData>(context, std::move(endpoint_types), endpoint_radix_bits, 0);
		// Ensure that an empty graph also has all destination partitions.
		auto empty_partitions = endpoint_partition_data->CreateShared();
		endpoint_partition_data->Combine(*empty_partitions);
		if (settings.benchmark_enabled) {
			auto &buffer_manager = BufferManager::GetBufferManager(context);
			csr_build_buffer_baseline_bytes = buffer_manager.GetUsedMemory();
			csr_build_swap_baseline_bytes = buffer_manager.GetUsedSwap();
			csr_build_buffer_peak_bytes.store(csr_build_buffer_baseline_bytes, std::memory_order_relaxed);
			csr_build_swap_peak_bytes.store(csr_build_swap_baseline_bytes, std::memory_order_relaxed);
		}
	}
}

//! The children sink one after the other (`child` counts them): the global CSR id comes before the pairs, the
//! endpoint inputs after them, and the index route has only the pairs
void PathFindingGlobalSinkState::Sink(DataChunk &input, PathFindingLocalSinkState &lstate) {
	switch (route) {
	case PathFindingInputRoute::CSR_INDEX:
		lstate.SinkPairs(input);
		return;
	case PathFindingInputRoute::GLOBAL_CSR:
		if (child == 0) {
			csr_id = input.GetValue(0, 0).GetValue<int64_t>();
			csr = GetDuckPGQState(context_)->GetCSR(NumericCast<int32_t>(csr_id));
		} else {
			lstate.SinkPairs(input);
		}
		return;
	case PathFindingInputRoute::BUFFERED_ENDPOINTS:
		if (child == 0) {
			lstate.SinkPairs(input);
		} else {
			lstate.SinkBufferedEndpoints(*this, input);
		}
		return;
	case PathFindingInputRoute::PRECOUNTED_ENDPOINTS:
		if (child == 0) {
			lstate.SinkPairs(input);
		} else if (child == 1) {
			SinkPrecountEndpoints(*this, lstate, input);
		} else {
			SinkPreallocatedEndpoints(*this, lstate, input);
		}
		return;
	}
}

unique_ptr<GlobalSinkState> PhysicalPathFinding::GetGlobalSinkState(ClientContext &context) const {
	D_ASSERT(!sink_state);
	GetDuckPGQState(context)->ResetPathFindingStrategy();
	return make_uniq<PathFindingGlobalSinkState>(context, *this);
}

unique_ptr<LocalSinkState> PhysicalPathFinding::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<PathFindingLocalSinkState>(context.client, *this);
}

SinkResultType PhysicalPathFinding::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<PathFindingGlobalSinkState>();
	auto &lstate = input.local_state.Cast<PathFindingLocalSinkState>();
	gstate.Sink(chunk, lstate);
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalPathFinding::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<PathFindingGlobalSinkState>();
	auto &lstate = input.local_state.Cast<PathFindingLocalSinkState>();
	bool pairs_child = gstate.route == PathFindingInputRoute::CSR_INDEX ||
	                   (gstate.route == PathFindingInputRoute::GLOBAL_CSR ? gstate.child == 1 : gstate.child == 0);
	if (pairs_child) {
		if (lstate.local_pairs.Count() > 0) {
			lock_guard<mutex> pair_lock(gstate.global_pairs_lock);
			gstate.global_pairs->Combine(lstate.local_pairs);
		}
		return SinkCombineResultType::FINISHED;
	}
	switch (gstate.route) {
	case PathFindingInputRoute::PRECOUNTED_ENDPOINTS: {
		lock_guard<mutex> endpoint_lock(gstate.global_endpoints_lock);
		if (gstate.child == 1) {
			gstate.counted_endpoint_count += lstate.local_counted_endpoint_count;
		} else {
			gstate.endpoint_count += lstate.local_filled_endpoint_count;
		}
		return SinkCombineResultType::FINISHED;
	}
	case PathFindingInputRoute::BUFFERED_ENDPOINTS: {
		lock_guard<mutex> endpoint_lock(gstate.global_endpoints_lock);
		gstate.counted_endpoint_count += lstate.local_counted_endpoint_count;
		if (lstate.local_endpoint_partition_data) {
			lstate.local_endpoint_partition_data->FlushAppendState(*lstate.endpoint_partition_append_state);
			gstate.endpoint_partition_data->Combine(*lstate.local_endpoint_partition_data);
			lstate.local_endpoint_partition_data.reset();
			lstate.endpoint_partition_append_state.reset();
		}
		SampleCSRBuildMemory(gstate);
		return SinkCombineResultType::FINISHED;
	}
	default:
		// The global CSR id child has nothing to combine
		return SinkCombineResultType::FINISHED;
	}
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//

static SinkFinalizeType FinalizePrecountedEndpointCounts(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	InitializePrecountedEndpointState(gstate);
	if (gstate.counted_endpoint_count != gstate.expected_edge_count) {
		throw ConstraintException("Endpoint count scan expected %llu graph edges but received %llu",
		                          gstate.expected_edge_count, gstate.counted_endpoint_count);
	}

	auto start_time = std::chrono::steady_clock::now();
	AppendOperatorPhaseTiming(
	    context, "precount_scan", gstate.num_threads, gstate.pair_stats.pair_count, gstate.counted_endpoint_count,
	    gstate.endpoint_partition_csrs.size(),
	    std::chrono::duration<double, std::milli>(start_time - gstate.endpoint_build_start).count(), 0);
	for (auto &partition_ptr : gstate.endpoint_partition_csrs) {
		auto &partition = *partition_ptr;
		uint64_t running_sum = 0;
		idx_t sparse_row_count = 0;
		for (idx_t source = 0; source < partition.v_array_size; source++) {
			auto count = partition.v[source].load(std::memory_order_relaxed);
			partition.v[source].store(NumericCast<uint32_t>(running_sum), std::memory_order_relaxed);
			running_sum += count;
			sparse_row_count += count > 0;
		}
		partition.expected_sparse_row_count = sparse_row_count;
		partition.e.resize(NumericCast<idx_t>(running_sum));
		partition.initialized_e = true;
	}
	gstate.endpoint_counts_finalized = true;
	auto end_time = std::chrono::steady_clock::now();
	AppendOperatorPhaseTiming(context, "precount_allocate", gstate.num_threads, gstate.pair_stats.pair_count,
	                          gstate.counted_endpoint_count, gstate.endpoint_partition_csrs.size(),
	                          std::chrono::duration<double, std::milli>(end_time - start_time).count(), 0);
	gstate.endpoint_fill_start = end_time;
	++gstate.child;
	return SinkFinalizeType::READY;
}

static void FinalizePartitionedEndpointInput(PathFindingGlobalSinkState &gstate, ClientContext &context) {
	if (gstate.counted_endpoint_count > gstate.expected_edge_count) {
		throw ConstraintException("Partitioned endpoint input expected at most %llu graph edges but received %llu; "
		                          "check vertex uniqueness",
		                          gstate.expected_edge_count, gstate.counted_endpoint_count);
	}
	if (!gstate.endpoint_build_started) {
		gstate.endpoint_build_start = std::chrono::steady_clock::now();
		gstate.endpoint_build_started = true;
	}
	auto partition_end = std::chrono::steady_clock::now();
	auto &endpoint_partitions = gstate.endpoint_partition_data->GetPartitions();
	if (endpoint_partitions.size() < gstate.endpoint_logical_partition_count) {
		throw InternalException("Radix endpoint input has fewer buckets than logical CSR partitions");
	}
	// ColumnDataCollection::SizeInBytes counts a shared allocator once per segment.
	// Report the logical endpoint payload so the metric does not multiply shared DuckDB blocks.
	gstate.endpoint_partition_bytes = gstate.counted_endpoint_count * sizeof(hash_t);
	gstate.endpoint_partition_csrs.clear();
	gstate.endpoint_partition_csrs.resize(gstate.endpoint_logical_partition_count);
	gstate.endpoint_partition_build_order.resize(gstate.endpoint_logical_partition_count);
	std::iota(gstate.endpoint_partition_build_order.begin(), gstate.endpoint_partition_build_order.end(), 0);
	std::stable_sort(gstate.endpoint_partition_build_order.begin(), gstate.endpoint_partition_build_order.end(),
	                 [&](idx_t left, idx_t right) {
		                 auto left_count = endpoint_partitions[left] ? endpoint_partitions[left]->Count() : 0;
		                 auto right_count = endpoint_partitions[right] ? endpoint_partitions[right]->Count() : 0;
		                 return left_count > right_count;
	                 });
	gstate.next_endpoint_partition.store(0, std::memory_order_relaxed);
	gstate.endpoint_count = gstate.counted_endpoint_count;
	SampleCSRBuildMemory(gstate);
	AppendOperatorPhaseTiming(
	    context, "endpoint_radix_partition", gstate.num_threads, gstate.pair_stats.pair_count, gstate.endpoint_count,
	    gstate.endpoint_logical_partition_count,
	    std::chrono::duration<double, std::milli>(partition_end - gstate.endpoint_build_start).count(),
	    gstate.endpoint_partition_bytes);
	gstate.endpoint_fill_start = partition_end;
}

static void FinalizePrecountedEndpointRows(PathFindingGlobalSinkState &gstate) {
	auto finalize_start = std::chrono::steady_clock::now();
	AppendOperatorPhaseTiming(
	    gstate.context_, "precount_fill", gstate.num_threads, gstate.pair_stats.pair_count, gstate.endpoint_count,
	    gstate.endpoint_partition_csrs.size(),
	    std::chrono::duration<double, std::milli>(finalize_start - gstate.endpoint_fill_start).count(), 0);
	idx_t memory_bytes = 0;
	for (auto &partition : gstate.endpoint_partition_csrs) {
		partition->FinalizeSparseRows();
		memory_bytes += partition->source_vertices.capacity() * sizeof(uint32_t);
		memory_bytes += partition->row_offsets.capacity() * sizeof(uint32_t);
		memory_bytes += partition->e.capacity() * sizeof(uint16_t);
	}
	if (gstate.endpoint_build_started) {
		auto end_time = std::chrono::steady_clock::now();
		AppendOperatorPhaseTiming(
		    gstate.context_, "precount_sparse_finalize", gstate.num_threads, gstate.pair_stats.pair_count,
		    gstate.endpoint_count, gstate.endpoint_partition_csrs.size(),
		    std::chrono::duration<double, std::milli>(end_time - finalize_start).count(), memory_bytes);
		AppendOperatorPhaseTiming(
		    gstate.context_, "local_csr_forward", gstate.num_threads, gstate.pair_stats.pair_count,
		    gstate.endpoint_count, gstate.endpoint_partition_csrs.size(),
		    std::chrono::duration<double, std::milli>(end_time - gstate.endpoint_build_start).count(), memory_bytes);
	}
}

SinkFinalizeType PhysicalPathFinding::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                               OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<PathFindingGlobalSinkState>();
	switch (gstate.route) {
	case PathFindingInputRoute::CSR_INDEX:
		return FinalizePathFindingPhase(gstate, pipeline, event, *this, context);
	case PathFindingInputRoute::GLOBAL_CSR:
		if (gstate.csr == nullptr) {
			throw InternalException("CSR not initialized");
		}
		if (gstate.child == 0) {
			return FinalizeCSRIdPhase(gstate);
		}
		return FinalizePathFindingPhase(gstate, pipeline, event, *this, context);
	case PathFindingInputRoute::BUFFERED_ENDPOINTS:
		if (gstate.child == 0) {
			return FinalizeEndpointPairPhase(gstate, context);
		}
		FinalizePartitionedEndpointInput(gstate, context);
		return FinalizePathFindingPhase(gstate, pipeline, event, *this, context);
	case PathFindingInputRoute::PRECOUNTED_ENDPOINTS:
		if (gstate.child == 0) {
			return FinalizeEndpointPairPhase(gstate, context);
		}
		if (gstate.child == 1) {
			return FinalizePrecountedEndpointCounts(gstate, context);
		}
		if (gstate.endpoint_count != gstate.expected_edge_count) {
			throw ConstraintException("Pre-counted endpoint fill expected %llu graph edges but received %llu; check "
			                          "vertex uniqueness and references",
			                          gstate.expected_edge_count, gstate.endpoint_count);
		}
		FinalizePrecountedEndpointRows(gstate);
		return FinalizePathFindingPhase(gstate, pipeline, event, *this, context);
	}
	throw InternalException("Unhandled path-finding input route");
}

InsertionOrderPreservingMap<string> PhysicalPathFinding::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Mode"] = PathFindingModeName(mode);
	if (input.route == PathFindingInputRoute::BUFFERED_ENDPOINTS) {
		result["CSR Input"] = "radix-partitioned endpoints";
	}
	if (input.route == PathFindingInputRoute::CSR_INDEX) {
		result["CSR Input"] = "cached PartitionCSR";
	}
	if (!input.cache_key.empty()) {
		result["CSR Cache Key"] = input.cache_key;
	}
	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
OperatorResultType PhysicalPathFinding::ExecuteInternal(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                                        GlobalOperatorState &gstate, OperatorState &state) const {
	return OperatorResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//

class PathFindingLocalSourceState : public LocalSourceState {
public:
	//! REACH mode cursor: the slice this thread is emitting, the input row of its group and the vertex position
	idx_t reach_slice = DConstants::INVALID_INDEX;
	idx_t reach_row_idx = 0;
	idx_t reach_vertex_pos = 0;
};

class PathFindingGlobalSourceState : public GlobalSourceState {
public:
	explicit PathFindingGlobalSourceState(idx_t max_threads_p) : max_threads(max_threads_p) {
	}

	idx_t MaxThreads() override {
		return max_threads;
	}

	idx_t max_threads;
};

unique_ptr<GlobalSourceState> PhysicalPathFinding::GetGlobalSourceState(ClientContext &context) const {
	// Every mode's result scan is parallel: reach hands out slices of a group's distance array, the pair modes hand
	// out output chunks (result_scan_idx is claimed with fetch_add)
	idx_t max_threads = std::max<idx_t>(1, TaskScheduler::GetScheduler(context).NumberOfThreads());
	return make_uniq<PathFindingGlobalSourceState>(max_threads);
}

//! Vertices per slice of a group's distance array handed to one GetData call sequence
static constexpr idx_t REACH_SLICE = 1 << 16;

//! REACH output: the threads claim slices (group, vertex range); a slice emits, for every input row of the group
//! and every vertex in the range the source reached, the input row's columns and [vertex, distance]. One output
//! chunk holds rows of one input row, so its pass-through columns are constant references.
static SourceResultType GetReachData(ExecutionContext &context, DataChunk &result, PathFindingGlobalSinkState &pf_sink,
                                     PathFindingLocalSourceState &lstate) {
	auto group_count = pf_sink.source_group_states.size();
	auto v_size = static_cast<idx_t>(pf_sink.vertex_count + 2);
	auto slices_per_group = std::max<idx_t>(1, (v_size + REACH_SLICE - 1) / REACH_SLICE);
	auto total_slices = group_count * slices_per_group;
	auto snapshot = pf_sink.index_snapshot.get();
	auto pass_through = result.ColumnCount() - 1;
	auto &list_vector = result.data[pass_through];
	ListVector::Reserve(list_vector, 2 * STANDARD_VECTOR_SIZE);
	auto list_entries = FlatVector::GetDataMutable<list_entry_t>(list_vector);
	auto list_child = FlatVector::GetDataMutable<int64_t>(ListVector::GetChildMutable(list_vector));
	idx_t out = 0;
	DataChunk *chunk_of_output = nullptr;
	idx_t row_of_output = 0;
	while (out < STANDARD_VECTOR_SIZE) {
		if (lstate.reach_slice == DConstants::INVALID_INDEX) {
			auto slice = pf_sink.reach_next_slice.fetch_add(1);
			if (slice >= total_slices) {
				break;
			}
			lstate.reach_slice = slice;
			lstate.reach_row_idx = 0;
			lstate.reach_vertex_pos = (slice % slices_per_group) * REACH_SLICE;
		}
		auto group_idx = lstate.reach_slice / slices_per_group;
		auto range_end = std::min<idx_t>(v_size, ((lstate.reach_slice % slices_per_group) + 1) * REACH_SLICE);
		auto &rows = pf_sink.source_group_rows[group_idx];
		auto &group = *pf_sink.source_group_states[group_idx];
		// The slice covers positions of the group's result: entries of a sparse result, vertices of a dense one
		// (ReachResult); slices past its end are empty
		auto &reached = group.Reached();
		range_end = std::min<idx_t>(range_end, reached.Positions());
		bool slice_done = rows.empty() || reached.count == 0 || lstate.reach_vertex_pos >= range_end;
		if (!slice_done) {
			auto &row = rows[lstate.reach_row_idx];
			if (out > 0 && (row.first != chunk_of_output || row.second != row_of_output)) {
				break; // the chunk is bound to one input row; continue with the next call
			}
			chunk_of_output = row.first;
			row_of_output = row.second;
			auto vertex = lstate.reach_vertex_pos;
			if (reached.IsDense()) {
				// Vertices ascend within the slice: the index route resolves keys with a forward cursor
				auto bytes = reached.distances.data;
				unique_ptr<CSRIndexDictionary::KeyCursor> cursor;
				if (snapshot) {
					cursor = make_uniq<CSRIndexDictionary::KeyCursor>(*snapshot->epoch->dictionary);
				}
				for (; vertex < range_end && out < STANDARD_VECTOR_SIZE; vertex++) {
					auto byte = bytes[vertex];
					if (!byte) {
						continue;
					}
					list_entries[out] = list_entry_t(2 * out, 2);
					list_child[2 * out] = snapshot ? snapshot->KeyOf(vertex, *cursor) : static_cast<int64_t>(vertex);
					list_child[2 * out + 1] = static_cast<int64_t>(byte) - 1;
					out++;
				}
			} else {
				auto &entries = reached.entries;
				for (; vertex < range_end && out < STANDARD_VECTOR_SIZE; vertex++) {
					auto &entry = entries[vertex];
					list_entries[out] = list_entry_t(2 * out, 2);
					list_child[2 * out] =
					    snapshot ? snapshot->KeyOf(entry.vertex) : static_cast<int64_t>(entry.vertex);
					list_child[2 * out + 1] = entry.distance;
					out++;
				}
			}
			lstate.reach_vertex_pos = vertex;
			if (vertex >= range_end) {
				lstate.reach_row_idx++;
				lstate.reach_vertex_pos = (lstate.reach_slice % slices_per_group) * REACH_SLICE;
				slice_done = lstate.reach_row_idx >= rows.size();
			}
		}
		if (slice_done) {
			lstate.reach_slice = DConstants::INVALID_INDEX;
			auto done = pf_sink.reach_slices_done[group_idx]->fetch_add(1) + 1;
			if (done == slices_per_group) {
				group.ReleaseResults();
			}
		}
	}
	if (out == 0) {
		// Rows whose source key is not in the graph: one row each, the source at distance 0 (the pair mode answers
		// a self pair of such a vertex with 0 as well)
		auto &ungrouped = pf_sink.reach_ungrouped_rows;
		auto begin = pf_sink.reach_next_ungrouped.fetch_add(STANDARD_VECTOR_SIZE);
		if (begin >= ungrouped.size()) {
			result.SetChildCardinality(0);
			return SourceResultType::FINISHED;
		}
		auto end = std::min<idx_t>(ungrouped.size(), begin + STANDARD_VECTOR_SIZE);
		for (idx_t idx = begin; idx < end; idx++) {
			auto &row = ungrouped[idx];
			for (idx_t column = 0; column < pass_through; column++) {
				result.data[column].SetValue(out, row.first->GetValue(PhysicalPathFinding::PAIR_PREFIX_COLUMNS + column,
				                                                     row.second));
			}
			list_entries[out] = list_entry_t(2 * out, 2);
			list_child[2 * out] = row.first->GetValue(2, row.second).GetValue<int64_t>();
			list_child[2 * out + 1] = 0;
			out++;
		}
		ListVector::SetListSize(list_vector, 2 * out);
		result.SetChildCardinality(out);
		return SourceResultType::HAVE_MORE_OUTPUT;
	}
	ListVector::SetListSize(list_vector, 2 * out);
	for (idx_t column = 0; column < pass_through; column++) {
		ConstantVector::Reference(result.data[column], count_t(out),
		                          chunk_of_output->data[PhysicalPathFinding::PAIR_PREFIX_COLUMNS + column],
		                          row_of_output, chunk_of_output->size());
	}
	result.SetChildCardinality(out);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

//! Source-grouped output: the threads claim output chunks; every row's length (or path) is read from the group of
//! its search source. With output order preserved the rows of a chunk map to groups through the per-row group list;
//! otherwise every chunk belongs to one group.
static SourceResultType GetSourceGroupedData(ExecutionContext &context, DataChunk &result,
                                             PathFindingGlobalSinkState &pf_sink) {
	PhaseTimer scatter_timer(pf_sink.settings.benchmark_enabled);
	auto scan_idx = pf_sink.result_scan_idx.fetch_add(1);
	if (scan_idx >= pf_sink.source_group_output_refs.size()) {
		return SourceResultType::FINISHED;
	}
	auto output_ref = pf_sink.source_group_output_refs[scan_idx];
	shared_ptr<DataChunk> output_pairs;
	optional_ptr<vector<idx_t>> output_states;
	optional_ptr<SourceGroupedIterativeLengthState> single_source_group;
	if (pf_sink.source_group_preserve_output_order) {
		output_pairs = pf_sink.global_output_batches[output_ref.second];
		output_states = pf_sink.source_group_output_states[output_ref.second];
		D_ASSERT(output_states->size() == output_pairs->size());
	} else {
		single_source_group = pf_sink.source_group_states[output_ref.first].get();
		output_pairs = single_source_group->output_chunks[output_ref.second];
	}

	auto output_size = output_pairs->size();
	bool return_paths = pf_sink.mode == PathFindingOperatorMode::SHORTEST_PATH;
	auto output_results = make_shared_ptr<DataChunk>();
	output_results->Initialize(
	    context.client, {return_paths ? LogicalType::LIST(LogicalType::BIGINT) : LogicalType::BIGINT}, output_size);
	output_results->SetChildCardinality(output_size);
	auto &result_vector = output_results->data[0];
	auto result_data = return_paths ? nullptr : FlatVector::GetDataMutable<int64_t>(result_vector);
	auto list_data = return_paths ? FlatVector::GetDataMutable<list_entry_t>(result_vector) : nullptr;
	auto &result_validity = FlatVector::ValidityMutable(result_vector);
	// Path elements of this chunk, flattened; vertices are keys with an index and row ids otherwise
	vector<int64_t> path_values;
	vector<bool> path_valid;
	auto snapshot = pf_sink.index_snapshot.get();
	auto vertex_value = [snapshot](uint32_t id) -> int64_t {
		return snapshot ? snapshot->KeyOf(id) : static_cast<int64_t>(id);
	};

	UnifiedVectorFormat src_format;
	UnifiedVectorFormat dst_format;
	output_pairs->data[0].ToUnifiedFormat(src_format);
	output_pairs->data[1].ToUnifiedFormat(dst_format);
	auto src_data = UnifiedVectorFormat::GetData<int64_t>(src_format);
	auto dst_data = UnifiedVectorFormat::GetData<int64_t>(dst_format);

	for (idx_t row = 0; row < output_size; row++) {
		auto src_idx = src_format.sel->get_index(row);
		auto dst_idx = dst_format.sel->get_index(row);
		auto target =
		    pf_sink.search_orientation == PathFindingSearchOrientation::REVERSE ? src_data[src_idx] : dst_data[dst_idx];
		optional_ptr<SourceGroupedIterativeLengthState> source_group = single_source_group;
		if (pf_sink.source_group_preserve_output_order) {
			auto group_idx = (*output_states)[row];
			source_group =
			    group_idx == DConstants::INVALID_INDEX ? nullptr : pf_sink.source_group_states[group_idx].get();
		}
		// Rows without a group have a NULL endpoint and no path
		auto distance = source_group ? source_group->Distance(target) : -1;
		if (distance < 0) {
			result_validity.SetInvalid(row);
			if (return_paths) {
				list_data[row] = list_entry_t(path_values.size(), 0);
			} else {
				result_data[row] = -1;
			}
		} else if (return_paths) {
			auto offset = path_values.size();
			source_group->AppendPath(target, vertex_value, path_values, path_valid);
			list_data[row] = list_entry_t(offset, path_values.size() - offset);
		} else {
			result_data[row] = distance;
		}
	}
	if (return_paths) {
		ListVector::Reserve(result_vector, path_values.size());
		ListVector::SetListSize(result_vector, path_values.size());
		auto &child = ListVector::GetChildMutable(result_vector);
		auto child_data = FlatVector::GetDataMutable<int64_t>(child);
		auto &child_validity = FlatVector::ValidityMutable(child);
		for (idx_t i = 0; i < path_values.size(); i++) {
			child_data[i] = path_values[i];
			if (!path_valid[i]) {
				child_validity.SetInvalid(i);
			}
		}
	}

	EmitPathFindingOutput(result, *output_pairs, output_results->data[0]);
	if (pf_sink.settings.benchmark_enabled) {
		lock_guard<mutex> guard(pf_sink.scatter_lock);
		pf_sink.source_group_scatter_ms += scatter_timer.ElapsedMs();
		pf_sink.source_group_scatter_rows += output_size;
		pf_sink.source_group_scatter_chunks++;
		if (pf_sink.source_group_scatter_chunks == pf_sink.source_group_output_refs.size()) {
			// Summed over the threads (CPU time of the scatter, not its wall time)
			AppendOperatorPhaseTiming(context.client, "source_group_scatter", pf_sink.num_threads,
			                          pf_sink.source_group_scatter_rows, pf_sink.source_group_scatter_chunks,
			                          pf_sink.source_group_zero_copy ? 1 : 0, pf_sink.source_group_scatter_ms, 0);
		}
	}
	return SourceResultType::HAVE_MORE_OUTPUT;
}

//! Deduplicated output: every output row reads the result of the unique pair it maps to (global_output_to_search)
static SourceResultType GetDeduplicatedData(ExecutionContext &context, DataChunk &result,
                                            PathFindingGlobalSinkState &pf_sink) {
	{
		lock_guard<mutex> guard(pf_sink.scatter_lock);
		if (!pf_sink.global_dedupe_results_initialized) {
			for (auto &state : pf_sink.bfs_states) {
				state->pf_results->SetChildCardinality(state->pairs->size());
			}
			pf_sink.global_dedupe_results_initialized = true;
		}
	}
	auto scan_idx = pf_sink.result_scan_idx.fetch_add(1);
	if (scan_idx >= pf_sink.global_output_batches.size()) {
		return SourceResultType::FINISHED;
	}
	auto output_pairs = pf_sink.global_output_batches[scan_idx];
	auto &output_to_search = pf_sink.global_output_to_search[scan_idx];
	D_ASSERT(output_to_search.size() == output_pairs->size());

	PhaseTimer scatter_timer(pf_sink.settings.benchmark_enabled);
	auto output_results = make_shared_ptr<DataChunk>();
	output_results->Initialize(context.client, {pf_sink.bfs_states[0]->bfs_type}, output_pairs->size());
	output_results->SetChildCardinality(output_pairs->size());
	for (idx_t output_row = 0; output_row < output_pairs->size(); output_row++) {
		auto global_search_row = output_to_search[output_row];
		auto search_batch_idx = global_search_row / STANDARD_VECTOR_SIZE;
		auto search_row = global_search_row - search_batch_idx * STANDARD_VECTOR_SIZE;
		D_ASSERT(search_batch_idx < pf_sink.bfs_states.size());
		auto &search_state = pf_sink.bfs_states[search_batch_idx];
		D_ASSERT(search_row < search_state->pf_results->size());
		output_results->data[0].SetValue(output_row, search_state->pf_results->GetValue(0, search_row));
	}
	EmitPathFindingOutput(result, *output_pairs, output_results->data[0]);
	AppendOperatorPhaseTiming(context.client, "dedupe_scatter", pf_sink.num_threads, output_to_search.size(), 0, 0,
	                          scatter_timer.ElapsedMs(), output_to_search.capacity() * sizeof(idx_t));
	return SourceResultType::HAVE_MORE_OUTPUT;
}

unique_ptr<LocalSourceState> PhysicalPathFinding::GetLocalSourceState(ExecutionContext &context,
                                                                      GlobalSourceState &gstate) const {
	return make_uniq<PathFindingLocalSourceState>();
}

SourceResultType PhysicalPathFinding::GetDataInternal(ExecutionContext &context, DataChunk &result,
                                                      OperatorSourceInput &input) const {
	auto &pf_sink = sink_state->Cast<PathFindingGlobalSinkState>();
	// If there are no pairs, we're done
	if (pf_sink.global_pairs->Count() == 0) {
		return SourceResultType::FINISHED;
	}
	if (pf_sink.mode == PathFindingOperatorMode::REACH) {
		return GetReachData(context, result, pf_sink, input.local_state.Cast<PathFindingLocalSourceState>());
	}
	if (pf_sink.use_source_grouping) {
		return GetSourceGroupedData(context, result, pf_sink);
	}
	if (pf_sink.use_global_deduplication) {
		return GetDeduplicatedData(context, result, pf_sink);
	}
	// One batch per output chunk: the results are in the batch's order
	auto scan_idx = pf_sink.result_scan_idx.fetch_add(1);
	if (scan_idx >= pf_sink.bfs_states.size()) {
		return SourceResultType::FINISHED;
	}
	auto current_state = pf_sink.bfs_states[scan_idx];
	D_ASSERT(current_state->batch->output_index == scan_idx);
	current_state->pf_results->SetChildCardinality(current_state->pairs->size());
	EmitPathFindingOutput(result, *current_state->batch->output_pairs, current_state->pf_results->data[0]);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
void PhysicalPathFinding::BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) {
	D_ASSERT(children.size() == 1 || children.size() == 2 || children.size() == 3);
	if (meta_pipeline.HasRecursiveCTE()) {
		throw NotImplementedException("Path Finding is not supported in recursive CTEs yet");
	}

	// becomes a source after both children fully sink their data
	meta_pipeline.GetState().SetPipelineSource(current, *this);

	// Create one child meta pipeline that will hold the LHS and RHS pipelines
	auto &child_meta_pipeline = meta_pipeline.CreateChildMetaPipeline(current, *this);
	switch (input.route) {
	case PathFindingInputRoute::CSR_INDEX: {
		D_ASSERT(children.size() == 1);
		auto pair_pipeline = child_meta_pipeline.GetBasePipeline();
		children[0].get().BuildPipelines(*pair_pipeline, child_meta_pipeline);
		return;
	}
	case PathFindingInputRoute::PRECOUNTED_ENDPOINTS: {
		// Nest the phases in reverse dependency order. Each meta-pipeline has its own finalize event, so the
		// count prefix sums and exact allocation complete before the fill scan starts.
		auto fill_pipeline = child_meta_pipeline.GetBasePipeline();
		children[2].get().BuildPipelines(*fill_pipeline, child_meta_pipeline);

		auto &count_meta_pipeline = child_meta_pipeline.CreateChildMetaPipeline(*fill_pipeline, *this);
		auto count_pipeline = count_meta_pipeline.GetBasePipeline();
		children[1].get().BuildPipelines(*count_pipeline, count_meta_pipeline);

		auto &pair_meta_pipeline = count_meta_pipeline.CreateChildMetaPipeline(*count_pipeline, *this);
		auto pair_pipeline = pair_meta_pipeline.GetBasePipeline();
		children[0].get().BuildPipelines(*pair_pipeline, pair_meta_pipeline);
		return;
	}
	default: {
		// The global CSR is sunk before the pairs; an endpoint input after them
		idx_t first = input.route == PathFindingInputRoute::GLOBAL_CSR ? 1 : 0;
		auto first_pipeline = child_meta_pipeline.GetBasePipeline();
		children[first].get().BuildPipelines(*first_pipeline, child_meta_pipeline);
		auto &second_pipeline = child_meta_pipeline.CreatePipeline();
		children[1 - first].get().BuildPipelines(second_pipeline, child_meta_pipeline);
		child_meta_pipeline.AddFinishEvent(second_pipeline);
		return;
	}
	}
}

} // namespace duckdb
