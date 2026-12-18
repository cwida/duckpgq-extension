#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/interrupt_checker.hpp"

namespace duckdb {

//! The partitions of one direction of the graph with the index snapshot's overlay (empty for a plain CSR)
//! For every vertex, the partitions of one direction of the graph that hold edges of it. A search that expands a
//! vertex by row lookup asks every partition for the vertex's row; the partitions are destination ranges of 65,536
//! vertices, so a graph of 13 M vertices has 201 of them and a vertex with five edges costs 201 lookups
//! (datagen-7_7-zf, 16,384 random pairs: 69% of the CPU time in ExpandVertex, 26% reading edges; 8 Dec). With the
//! directory the search visits the partitions listed for the vertex. Two bytes per (vertex, partition) that has a
//! row and four per vertex; built in one pass over the partitions' row lists, in parallel over vertex ranges. The
//! index epoch owns one per direction and builds it with its partitions (BuildEpochDirectories).
struct VertexPartitionDirectory {
	//! offsets[v] .. offsets[v + 1]: the entries of vertex v in `partitions`, ascending
	vector<uint32_t> offsets;
	vector<uint16_t> partitions;
	//! The partitions it was built over (an epoch made by a fold shares unchanged partitions with its predecessor)
	vector<const LocalCSR *> built_for;

	//! Rows of the partitions: what one pass to build the directory reads
	static idx_t Rows(const std::vector<shared_ptr<LocalCSR>> &csrs);
	//! Null when the partitions cannot be listed (streaming segments, more than 65,535 partitions, 2^32 rows)
	static shared_ptr<VertexPartitionDirectory> Build(const std::vector<shared_ptr<LocalCSR>> &csrs, idx_t v_size,
	                                                  idx_t threads);
	bool BuiltFor(const std::vector<shared_ptr<LocalCSR>> &csrs) const;
	idx_t Bytes() const {
		return offsets.size() * sizeof(uint32_t) + partitions.size() * sizeof(uint16_t);
	}
};

struct SearchGraphSide {
	std::vector<shared_ptr<LocalCSR>> csrs;
	std::vector<shared_ptr<LocalCSR>> delta_csrs;
	std::vector<shared_ptr<vector<uint64_t>>> suppressed;
	//! Null: a vertex is looked up in every partition
	shared_ptr<VertexPartitionDirectory> directory;
	//! The partitions that have a delta, for the lookups beside the directory (FillDeltaIndices)
	vector<uint32_t> delta_indices;

	void FillDeltaIndices() {
		delta_indices.clear();
		for (idx_t partition_idx = 0; partition_idx < delta_csrs.size(); partition_idx++) {
			if (delta_csrs[partition_idx]) {
				delta_indices.push_back(NumericCast<uint32_t>(partition_idx));
			}
		}
	}

	//! Whether a vertex's edges can be looked up in every partition (not on streaming segments)
	bool HasRowLookup() const;
};

//! The seen bitmaps of one running search from both ends: one bit per vertex and side. A query of many pairs runs
//! one search after another on each thread; with a pool the bitmaps pass from search to search, and a search clears
//! the bits it set when it ends instead of every search allocating and zeroing two bitmaps over all vertices
//! (wiki-Talk, 2.4 M vertices, 65,536 pairs of about a thousand edges read each: a quarter of the CPU time was that
//! zeroing, and a third of the query's time the kernel's work for the fresh pages; 3 Dec).
struct PairSearchScratch {
	vector<atomic<uint64_t>> seen[2];
	//! The bytes of both bitmaps, counted against memory_limit for as long as the pool keeps them
	DuckPGQMemoryReservation memory;
};

class PairSearchScratchPool {
public:
	explicit PairSearchScratchPool(ClientContext &context_p) : context(context_p) {
	}

	//! Bitmaps of `words` words each, all zero; new ones are reserved before they are allocated
	unique_ptr<PairSearchScratch> Acquire(idx_t words);
	//! The bitmaps must be all zero again
	void Release(unique_ptr<PairSearchScratch> scratch);

private:
	ClientContext &context;
	mutex lock;
	vector<unique_ptr<PairSearchScratch>> free;
};

//! What the sampled searches of the pairs cost rule have read and the levels they have run, counted while they run.
//! The rule compares LANE_LIMIT x mean work with graph x min(mean levels, LANE_LIMIT); both sums only grow, so the
//! comparison is made after every level of every sampled search, and once it says "lanes" the sample stops: the
//! searches still running are abandoned and their pairs run on the lanes with the rest. Without this the sample
//! ran to its end: at SF300 its 32 searches read 294 M edges, five times the graph, and 512 pairs took 0.26 s where
//! the lanes alone take 0.105 s (8 Dec).
struct PairSampleCounts {
	atomic<idx_t> work {0};
	atomic<idx_t> levels {0};
	atomic<bool> stop {false};
	//! (edges + vertices) x the rule's ratio; the searches of the sample; the lanes of a batch
	double graph = 0;
	double searches = 1;
	double lane_limit = 256;
	//! The lanes are counted as one pass over the graph, whatever the levels (groups with several destinations)
	bool one_level = false;

	bool SaysLanes(double work_sum, double level_sum) const {
		auto mean_levels = one_level ? 1.0 : std::max(1.0, std::min(lane_limit, level_sum / searches));
		return lane_limit * work_sum / searches > graph * mean_levels;
	}
	void Add(idx_t work_delta, idx_t level_delta) {
		auto work_sum = work.fetch_add(work_delta, std::memory_order_relaxed) + work_delta;
		auto level_sum = levels.fetch_add(level_delta, std::memory_order_relaxed) + level_delta;
		if (SaysLanes(static_cast<double>(work_sum), static_cast<double>(level_sum))) {
			stop.store(true, std::memory_order_relaxed);
		}
	}
	bool Stopped() const {
		return stop.load(std::memory_order_relaxed);
	}
};

//! Shortest path between one source and one destination by a search from both ends (meet in the middle).
//!
//! The forward side explores the edges from the source, the backward side the reverse edges from the destination.
//! Each level expands the side with the smaller frontier: vertex by vertex through the row lookup of the partitions
//! while the frontier is small, by a sweep over the partitions' rows once it holds more than 1 /
//! sparse_frontier_divisor of the vertices (both sides only grow that large when the destination is far or
//! unreachable). Both sides are complete to their depth and share no vertex until the search ends, so no path of length
//! <= depth(forward) + depth(backward) exists; the first vertex an expansion discovers that the other side has seen
//! therefore closes a path of exactly depth(forward) + depth(backward) + 1 edges, the shortest, and the search stops
//! there without finishing the level. A side whose frontier empties has explored everything it can reach: no path.
//!
//! Per vertex and side the search keeps one bit (seen) and, from its first sweep on, one bit for the membership of
//! the frontier being swept. For paths every discovery is logged with the vertex and the edge it came through (16
//! bytes per discovered vertex, in discovery order per worker); the few vertices of the path are looked up by a scan
//! of the log, so the search touches no per-vertex parent arrays (two arrays of 12 bytes per vertex cost a page
//! fault per discovery on a graph of a million vertices). Discovery is an atomic test-and-set of the seen bit, so the
//! workers of a level expand slices of the frontier concurrently; a level whose frontier fits one slice runs in the
//! serial step between two phases instead of as tasks.
//!
//! Memory: the seen bitmaps are reserved with the buffer manager by the pool (or by the search that owns them), the
//! frontier bitmap of a side when its first sweep allocates it, and the lists (frontier, discoveries, the vertices to
//! clear in the pool's bitmaps) per level as the search discovers vertices, in steps
//! (DuckPGQSteppedMemoryReservation).
class BidirectionalPairSearch {
public:
	static constexpr uint64_t INVALID_EDGE = NumericLimits<uint64_t>::Maximum();

	//! max_depth: longest path to report in edges (0 = unbounded); sparse_frontier_divisor: 0 always sweeps.
	//! The graph sides are shared by the searches of a query (a copy per search was a fifth of the CPU time on
	//! wiki-Talk: two lists of partitions with their overlays, a reference count each). pool: null, the search owns
	//! its bitmaps
	BidirectionalPairSearch(ClientContext &context, shared_ptr<SearchGraphSide> forward,
	                        shared_ptr<SearchGraphSide> backward, idx_t v_size, bool track_parents, idx_t max_depth,
	                        idx_t sparse_frontier_divisor, shared_ptr<PairSearchScratchPool> pool = nullptr);
	~BidirectionalPairSearch();

	//! Serial; false when the search is over at once (same vertex, or a vertex outside the graph)
	bool Start(int64_t source, int64_t target, idx_t worker_count);
	//! The parallel part of the current level on one worker. It reports the work it counts (Work()) to `interrupt`
	//! after every slice of the frontier and every task of a sweep
	void RunLevel(idx_t worker_id, InterruptChecker &interrupt);
	//! Serial, after every worker has finished the level; true when another level needs the workers. The levels of
	//! one slice it runs itself report to `interrupt`
	bool AdvanceLevel(InterruptChecker &interrupt);

	//! Edges on the shortest path, -1 when the destination is unreachable (within max_depth)
	int64_t Length() const {
		return length;
	}
	//! Appends the path as [v0, e0, v1, ..., vk]: dense vertex ids and edge-table row ids (invalid when unknown)
	void AppendPath(vector<int64_t> &values, vector<bool> &valid) const;

	//! Levels expanded and vertices discovered, both sides together
	idx_t Levels() const {
		return sides[0].depth + sides[1].depth;
	}
	idx_t Discovered() const {
		return discovered;
	}
	//! Levels expanded by a sweep over the partitions
	idx_t Sweeps() const {
		return sweeps;
	}
	//! A search of the cost rule's sample: it reports to `counts` after every level and gives up when they stop the
	//! sample (set before Start)
	void SetSampleCounts(shared_ptr<PairSampleCounts> counts) {
		sample_counts = std::move(counts);
	}
	//! The sample was stopped before this search ended: it has no result
	bool Abandoned() const {
		return abandoned;
	}
	//! What the search read: edges relaxed, row lookups (one per partition for every vertex expanded) and rows
	//! tested by a sweep. A count, so it does not depend on the threads or on what else the machine runs
	idx_t Work() const {
		return work.load(std::memory_order_relaxed);
	}

private:
	//! A vertex with the vertex and the packed edge it was discovered through
	struct Discovery {
		uint32_t vertex;
		uint32_t parent;
		uint64_t edge;
	};

	struct Side {
		const SearchGraphSide *graph = nullptr;
		//! One bit per vertex: the search's own bitmap, or the pool's
		atomic<uint64_t> *seen = nullptr;
		vector<atomic<uint64_t>> own_seen;
		//! With a pool: every vertex whose bit this side set, for the clearing at the end
		vector<uint32_t> touched;
		vector<uint32_t> frontier;
		vector<vector<uint32_t>> next_lists;
		//! Paths: the discoveries of each worker
		vector<vector<Discovery>> discoveries;

		bool Seen(idx_t vertex) const {
			return (seen[vertex >> 6].load(std::memory_order_relaxed) >> (vertex & 63)) & 1;
		}
		//! True when this call set the bit
		bool MarkSeen(idx_t vertex) {
			auto mask = uint64_t(1) << (vertex & 63);
			auto &word = seen[vertex >> 6];
			if (word.load(std::memory_order_relaxed) & mask) {
				return false;
			}
			return !(word.fetch_or(mask, std::memory_order_relaxed) & mask);
		}
		//! The discovery of `vertex`; throws when it was never logged
		const Discovery &DiscoveryOf(uint32_t vertex) const;
		//! One bit per vertex: the frontier of the level being swept; allocated by the first sweep
		vector<uint64_t> in_frontier;
		idx_t depth = 0;
	};

	static constexpr idx_t FRONTIER_SLICE = 64;
	static constexpr uint32_t NO_VERTEX = NumericLimits<uint32_t>::Maximum();

	static uint64_t PackEdge(idx_t partition_idx, uint32_t offset, bool is_delta) {
		return (is_delta ? (uint64_t(1) << 63) : 0) | (static_cast<uint64_t>(partition_idx) << 32) | offset;
	}

	//! Chooses the side of the next level and runs levels of one slice in place (when `interrupt` is given, to
	//! which they report); false when the search is over
	bool PrepareLevel(optional_ptr<InterruptChecker> interrupt);
	//! Merges the discoveries of the level into the side's frontier; false when the sides met
	bool FinishLevel();
	//! False when the sides met at one of the vertex's edges
	bool ExpandVertex(Side &side, const Side &other, uint32_t vertex, vector<uint32_t> &next, vector<Discovery> *log);
	//! Sweep: the rows [rows x sub / subs, rows x (sub + 1) / subs) of one partition whose source is in the frontier;
	//! false when the sides met
	bool ExplorePartition(Side &side, const Side &other, const LocalCSR &csr, const uint64_t *suppressed_bits,
	                      idx_t partition_idx, bool is_delta, idx_t sub, idx_t subs, vector<uint32_t> &next,
	                      vector<Discovery> *log);
	//! False when the sides met in this row
	bool RelaxRow(Side &side, const Side &other, const LocalCSR &csr, uint32_t start_edges, uint32_t end_edges,
	              const uint64_t *suppressed_bits, uint32_t from, idx_t partition_idx, bool is_delta,
	              vector<uint32_t> &next, vector<Discovery> *log);
	//! Row id of a packed edge of `graph`; false when its partition carries no row ids
	static bool EdgeRowId(const SearchGraphSide &graph, uint64_t packed, row_t &row);
	//! Row id of an edge from -> to of `graph`; false when there is none with a row id
	static bool FindEdgeRowId(const SearchGraphSide &graph, uint32_t from, uint32_t to, row_t &row);

	//! Clears the bits this search set in the pool's bitmaps and hands them back
	void ReleaseScratch();

	//! Reserves `bytes` for a bitmap over the vertices that this search owns
	void ReserveBitmap(idx_t bytes);

	ClientContext &context;
	//! The search's own seen bitmaps and the frontier bitmaps of its sweeps; the lists of both sides
	DuckPGQMemoryReservation bitmap_memory;
	bool bitmap_memory_bound = false;
	DuckPGQSteppedMemoryReservation list_memory;
	Side sides[2];
	shared_ptr<SearchGraphSide> graphs[2];
	shared_ptr<PairSearchScratchPool> pool;
	unique_ptr<PairSearchScratch> scratch;
	idx_t v_size;
	bool track_parents;
	idx_t max_depth;
	idx_t sparse_frontier_divisor;
	idx_t worker_count = 1;
	//! The current level sweeps the partitions; its tasks are (partition, row range), claimed through the cursor.
	//! A partition is cut into enough row ranges for SWEEP_TASKS_PER_WORKER tasks per worker: the frontier's rows
	//! are spread unevenly over the partitions, and whole partitions as tasks left most workers of a search that
	//! has every thread idle (SF300, 32 workers: an unreachable pair took 10.6 ms against 7.0 ms by lookups)
	static constexpr idx_t SWEEP_TASKS_PER_WORKER = 8;
	static constexpr idx_t SWEEP_MAX_SUB_RANGES = 256;
	bool sweep = false;
	idx_t sweep_sub_ranges = 1;
	atomic<idx_t> sweep_cursor {0};
	idx_t sweeps = 0;
	//! The side the current level expands (0 forward, 1 backward)
	idx_t expanding = 0;
	atomic<idx_t> frontier_cursor {0};
	//! The vertex both sides have seen, set once
	atomic<uint32_t> meet_vertex {NO_VERTEX};
	uint32_t source_vertex = NO_VERTEX;
	uint32_t target_vertex = NO_VERTEX;
	int64_t length = -1;
	idx_t discovered = 0;
	atomic<idx_t> work {0};
	shared_ptr<PairSampleCounts> sample_counts;
	idx_t reported_work = 0;
	bool abandoned = false;
};

} // namespace duckdb
