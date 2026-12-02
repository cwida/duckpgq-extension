#pragma once
#include "duckpgq/common.hpp"
#include <duckpgq/core/operator/bfs_state.hpp>
#include <duckpgq/core/operator/phased_kernel_event.hpp>

namespace duckdb {

class PhysicalPathFinding; // Forward declaration

//! One vertex a source reached and its distance: the unit of the reach mode's result (sources x all), 8 bytes so that
//! 1024 sources x all at SF300 (530M entries) hold in 4.2 GB
struct ReachedEntry {
	uint32_t vertex;
	int32_t distance;
};

//! Zero-filled bytes from calloc: the pages are mapped on first touch, so an array over all vertices costs memory only
//! where the source reached, and needs no clearing pass
struct ZeroedBytes {
	uint8_t *data = nullptr;
	idx_t size = 0;
	ZeroedBytes() = default;
	explicit ZeroedBytes(idx_t size_p);
	~ZeroedBytes();
	ZeroedBytes(ZeroedBytes &&other) noexcept : data(other.data), size(other.size) {
		other.data = nullptr;
		other.size = 0;
	}
	ZeroedBytes &operator=(ZeroedBytes &&other) noexcept;
	ZeroedBytes(const ZeroedBytes &) = delete;
	ZeroedBytes &operator=(const ZeroedBytes &) = delete;
};

//! The reached set of one source, held until the scatter emits it (REACH mode). Sparse: (vertex, distance) entries in
//! unspecified order. Dense: one byte per vertex holding distance + 1 (0 = not reached), 1 byte per vertex instead of
//! 8 per entry when a source reaches most of the graph (graph500-24, 1024 sources x all: 9.1 B entries, 73 GB as
//! entries, 9 GB as bytes). A lane switches to the dense form between rounds once its entries pass 1/divisor of the
//! vertices (PathFindingSettings::reach_dense_divisor); distances above MAX_DENSE_DISTANCE turn a dense lane back
//! into entries.
struct ReachResult {
	vector<ReachedEntry> entries;
	ZeroedBytes distances;
	//! Reached entries in either form
	idx_t count = 0;
	static constexpr idx_t MAX_DENSE_DISTANCE = 254;

	bool IsDense() const {
		return distances.data != nullptr;
	}
	//! What the scatter slices: vertices of the dense array, or entries
	idx_t Positions() const {
		return IsDense() ? distances.size : entries.size();
	}
	//! Bytes the result holds (what the budget is charged)
	idx_t Bytes() const {
		return IsDense() ? distances.size : entries.size() * sizeof(ReachedEntry);
	}
	//! Turns the dense array into entries (a lane whose search went past MAX_DENSE_DISTANCE)
	void ToEntries();
	void Release();
};

//! REACH mode materializes every source's reached set until the scatter emits it. The results are charged against this
//! budget as they are recorded, so a result that does not fit fails the query with an out-of-memory error instead of
//! growing the process past memory_limit, which no buffer-manager accounting covers (4 Nov: graph500-24, 1024 sources
//! x all, 9.1 B entries = 73 GB of entries alone; the kernel killed the process). Entries are charged at twice their
//! size while they sit in the recorder's growing vectors (capacity up to twice the entries); dense arrays at their
//! size. Shared by the waves and per-source searches of one query.
class ReachResultBudget {
public:
	explicit ReachResultBudget(idx_t cap_bytes_p) : cap_bytes(cap_bytes_p) {
	}
	static constexpr idx_t ENTRY_GROWTH_BYTES = 2 * sizeof(ReachedEntry);
	//! Charges `bytes` more; throws OutOfMemoryException when the total exceeds the cap (cap 0: none)
	void Charge(idx_t bytes);
	void Release(idx_t bytes) {
		charged_bytes.fetch_sub(bytes);
	}
	idx_t ChargedBytes() const {
		return charged_bytes.load();
	}

private:
	idx_t cap_bytes;
	atomic<idx_t> charged_bytes {0};
};

//! Reach mode on the lane kernel (W29 on lane waves): what every lane of a wave newly reached, recorded in the check
//! phase by the worker that owns the vertex range. After CheckChange has masked `next` with the active lanes and
//! `~seen`, next[v] holds exactly the lanes that reached v at this level, so the worker appends (v, level) to its own
//! buffer of that lane, or writes the byte of a dense lane: no lock, no per-entry allocation, and the entries are
//! grouped by lane as they are written. The collect phase at the end of the wave hands every lane its result.
struct LaneReachRecorder {
	//! buffers[worker][lane]: the entries worker `worker` recorded for `lane` while sparse, in level order
	vector<vector<vector<ReachedEntry>>> buffers;
	//! dense[lane]: the lane's byte array once it switched (null while sparse); workers write disjoint vertices
	vector<ZeroedBytes> dense;
	//! touched[worker]: lanes with new entries in the current level (DetectReached stops the untouched lanes)
	vector<std::bitset<LANE_LIMIT>> touched;
	//! The query's reach result budget (null: unbounded); pending[worker] entries recorded but not yet charged, charged
	//! in blocks of CHARGE_ENTRIES on the worker and at the end of every level
	shared_ptr<ReachResultBudget> budget;
	vector<idx_t> pending;
	idx_t vertex_count = 0;
	idx_t dense_divisor = 0;
	static constexpr idx_t CHARGE_ENTRIES = 1 << 20;

	void Resize(idx_t workers, idx_t vertex_count_p, idx_t dense_divisor_p) {
		buffers.assign(workers, vector<vector<ReachedEntry>>(LANE_LIMIT));
		dense.clear();
		dense.resize(LANE_LIMIT);
		touched.assign(workers, std::bitset<LANE_LIMIT>());
		pending.assign(workers, 0);
		vertex_count = vertex_count_p;
		dense_divisor = dense_divisor_p;
	}
	//! Charges the pending entries of every worker (serial step after a level)
	void ChargePending();
	//! Appends vertex `vertex` at `level` to every lane set in `lanes`, on worker `worker`
	void Record(idx_t worker, idx_t vertex, int32_t level, const std::bitset<LANE_LIMIT> &lanes);
	//! Lanes any worker touched in this level; clears the per-worker sets for the next level
	std::bitset<LANE_LIMIT> TakeTouched();
	//! Entries recorded for `lane` over all workers
	idx_t CountOf(idx_t lane) const;
	//! Serial step between rounds: sparse lanes past the dense threshold get a byte array and their entries replayed
	//! into it (when the next level still fits a byte); dense lanes turn back into entries when it does not
	void SwitchForms(idx_t next_level);
	//! The lane's result (entries of every worker in worker order, each in level order, or the dense array); frees
	//! the recorder's storage of the lane. `source` is recorded at distance 0 first when in range.
	ReachResult Take(idx_t lane, idx_t source, bool source_in_range);
};

//! MS-BFS over one batch of up to LANE_LIMIT pairs, written as a phased kernel: a wave opens with a PREPARE phase
//! (every worker zeroes its slice of the working set and fills its slice of `seen`), then every BFS iteration is an
//! EXPLORE phase (partitions expanded in parallel) followed by a CHECK phase (newly reached lanes folded into `seen`
//! per partition); the serial step after CHECK detects reached destinations and starts the next iteration or wave.
//! A reach wave ends with a COLLECT phase that gathers what every lane reached (LaneReachRecorder).
class IterativeLengthState : public BFSState, public PhasedKernel {
public:
	IterativeLengthState(const shared_ptr<PathFindingBatch> &batch_, std::vector<shared_ptr<LocalCSR>> &local_csrs_,
	                     idx_t num_threads_, ClientContext &context_, int64_t vsize_,
	                     const PathFindingSettings &settings);

	shared_ptr<Event> CreateBFSEvent(Pipeline &pipeline, const PhysicalPathFinding *op) override;
	void Clear() override;

	//! ---- PhasedKernel
	bool Start() override;
	idx_t WorkerCount() const override;
	void RunPhase(idx_t worker_id) override;
	bool AdvancePhase() override;
	void Finished() override;

	//! Workers the kernel runs with; set before Start when a group shares its workers and working set
	void SetWorkerCount(idx_t workers);

	//! ---- Lane bookkeeping hooks (the lane-per-pair batch is the default; LaneWaveState gives every lane a source
	//! group with a set of destinations)
	//! After a check phase: which lanes reached what they were looking for; advances `iter`, clears `change` when no
	//! lane is active or the depth bound is hit
	virtual void DetectReached();
	//! After a wave ends: lanes still active found nothing (within the bound)
	virtual void MarkUnreachable();

	//! A trial wave (pairs trial of the source-grouped scheduler): the wave gives up once the deadline has passed,
	//! checked before every explore task, between the pieces of the preparation and between the phases. An
	//! abandoned wave leaves its lanes as they were after the last completed level and reports nothing for the
	//! level in progress. The deadline is wall time. Thread time was tried on 2 Dec (the time inside RunPhase summed
	//! over the workers, against the thread time of the sample's searches) and misjudged SF10 and SF100: a wave
	//! alone on 32 threads spends five times the thread time of a wave among 32 (SF10: 170 ms against 32 ms). The
	//! thread time is still counted and reported (BusyThreadSeconds).
	void SetAbandonDeadline(std::chrono::steady_clock::time_point deadline) {
		abandon_deadline = deadline;
		has_abandon_deadline = true;
	}
	bool Abandoned() const {
		return abandoned.load(std::memory_order_relaxed);
	}
	double BusyThreadSeconds() const {
		return static_cast<double>(busy_ns.load(std::memory_order_relaxed)) / 1e9;
	}
	bool PastAbandonDeadline() {
		if (!has_abandon_deadline) {
			return false;
		}
		if (abandoned.load(std::memory_order_relaxed)) {
			return true;
		}
		if (std::chrono::steady_clock::now() < abandon_deadline) {
			return false;
		}
		abandoned.store(true, std::memory_order_relaxed);
		return true;
	}
	//! The calling thread starts running for this wave / adds what it ran since StartBusy or the last FlushBusy
	void StartBusy();
	void FlushBusy();
	void RunPhaseBody(idx_t worker_id);
	bool AdvancePhaseBody();
	std::chrono::steady_clock::time_point abandon_deadline;
	bool has_abandon_deadline = false;
	std::atomic<bool> abandoned {false};
	std::atomic<int64_t> busy_ns {0};

	//! Whether pairs are left for another wave of this batch; false lets the finished batch skip the clear
	virtual bool HasNextWave();
	//! Label of the batch timing row ("bfs_batch" or "bfs_batch_grouped")
	void SetTimingLabel(const string &label);
	//! After the last wave: whether a COLLECT phase follows (reach lanes gather the recorded entries per lane in
	//! parallel there, not in the serial completion step: the output is the whole reached set)
	virtual bool StartCollect() {
		return false;
	}
	//! The parallel part of the COLLECT phase on one worker
	virtual void RunCollect(idx_t worker_id) {
	}

public:
	vector<uint8_t> worker_changed;
	//! experimental_path_finding_operator_frontier_bitmap: skip inactive sources through the summary bitmap
	bool use_frontier_bitmap = true;
	//! Test the bitmap per source on dense levels too: on when one working set no longer stays cache resident
	//! (SF100 1.2-1.6x faster), off when it does (SF10: 10% overhead) unless the option fixes it
	bool bitmap_filter = false;
	//! Applies the option: -1 decides from the size of one working set (on when it exceeds
	//! bitmap_filter_working_set, 32 MiB by default: SF10's 14 MB stays off, SF100's 41 MB goes on; measured 27 Oct:
	//! the test also pays for a single SF100 batch, so the total of the working sets is not the right measure)
	void SetBitmapFilter(const PathFindingSettings &settings) {
		if (settings.frontier_bitmap_filter >= 0) {
			bitmap_filter = settings.frontier_bitmap_filter > 0;
			return;
		}
		bitmap_filter = BFSWorkingSet::BytesFor(static_cast<idx_t>(v_size)) > settings.bitmap_filter_working_set;
	}
	//! experimental_path_finding_operator_visit_prefetch: visit lines prefetched this many sources ahead (0 off)
	idx_t visit_prefetch = 8;
	//! Sparse levels (W31 step 3): when few vertices have any lane active (count x divisor < V), the explore phase
	//! expands the active vertices by row lookup in each partition instead of sweeping the partition's source list;
	//! the tail of a wave, kept alive by a few long-distance lanes, runs ten or more such levels on LDBC knows
	idx_t sparse_level_divisor = 16;
	//! Reach lanes: dense result past 1/divisor of the vertices (0 never)
	idx_t reach_dense_divisor = 0;
	bool sparse_level = false;
	bool row_lookup_available = true;
	vector<uint32_t> frontier_list;
	//! experimental_path_finding_operator_sparse_check: the check phase of a sparse level costs what the level
	//! touched, not a pass over every vertex. A wave on a deep, sparse graph runs hundreds of levels whose frontier
	//! is a small part of the vertices; with the pass over all of them every such level costs the whole working set.
	//! The explore phase of a sparse level lists per task the vertices whose `next` word it made non-empty
	//! (task_touched); the check phase folds exactly those into `seen`, lists the ones still active per task
	//! (task_frontier, the frontier of the coming level, also set in the summary bitmap) and clears `visit` for the
	//! frontier just expanded, which are the only non-empty words of it. Dense levels keep the pass.
	bool sparse_check_enabled = true;
	//! This level's check phase is the sparse one (set with sparse_level in PrepareLevel; withdrawn after the explore
	//! phase when the level wrote 1 / SPARSE_CHECK_TOUCHED_DIVISOR of the vertices or more)
	bool sparse_check = false;
	static constexpr idx_t SPARSE_CHECK_TOUCHED_DIVISOR = 4;
	//! Per explore/check task (partition x sub-range): vertices written by this level's explore phase
	vector<vector<uint32_t>> task_touched;
	//! Per task: vertices with a newly reached, still active lane after this level's sparse check
	vector<vector<uint32_t>> task_frontier;
	//! task_frontier holds the frontier of the coming level (the last check phase was sparse)
	bool frontier_lists_valid = false;
	//! Morsels of frontier_list whose `visit` words the sparse check clears
	atomic<idx_t> frontier_clear_counter {0};
	//! Levels of all waves of this state: every level, those expanded by row lookup, those checked sparsely
	//! (benchmark switch: one row per batch in <prefix>_level_counts.csv)
	idx_t level_count = 0;
	idx_t sparse_level_count = 0;
	idx_t sparse_check_count = 0;
	vector<idx_t> worker_active_counts;
	//! Destination sub-ranges per partition in the parallel phases (1 = one task per partition); chosen in Start()
	idx_t sub_ranges = 1;
	//! experimental_path_finding_operator_sub_range_tasks
	bool sub_range_tasks = true;
	//! Sub-ranges the scheduler asks for (from the query's batch count); 0 derives from this batch's workers alone
	idx_t sub_range_hint = 0;
	//! experimental_path_finding_operator_explore_variant: PARTITIONED is the operator; the FLAT_* variants run the
	//! explore phase on `flat_csr` (the ablation of the partitioned CSR, see flat_csr.hpp). CHECK is the same for all.
	ExploreVariant explore_variant = ExploreVariant::PARTITIONED;
	shared_ptr<FlatCSR> flat_csr;
	//! FLAT_LOCKED: the lock of destination d is stripe_locks[(d >> STRIPE_SHIFT) & (STRIPE_COUNT - 1)]
	static constexpr idx_t STRIPE_SHIFT = 4;
	static constexpr idx_t STRIPE_COUNT = 4096;
	unique_ptr<LaneStripeLock[]> stripe_locks;
	//! Reach lanes: set by the reach wave state before Start; the check phase records every newly reached vertex of
	//! every lane into it (null for the destination checks of lengths)
	unique_ptr<LaneReachRecorder> reach_recorder;

private:
	enum class Phase : uint8_t { PREPARE, EXPLORE, CHECK, COLLECT };
	//! Assigns the lanes of the next wave and queues the PREPARE phase
	void BeginWave();
	void BeginIteration();
	void PrepareLevel(idx_t active_total);
	//! The check phase of a sparse level on one worker (sparse_check)
	void RunSparseCheck(idx_t worker_id, std::bitset<LANE_LIMIT> *visit, std::bitset<LANE_LIMIT> *next);
	void SubRange(const LocalCSR &local_csr, idx_t sub_idx, idx_t &begin, idx_t &end) const;
	//! The explore phase of the FLAT_* variants on one worker
	void RunFlatExplore(const std::bitset<LANE_LIMIT> *visit, std::bitset<LANE_LIMIT> *next);
	//! Start(): fetches the flat CSR (built on first use) and checks that no index overlay is pending
	void PrepareFlatExplore();

	Phase phase = Phase::PREPARE;
	idx_t worker_count = 1;
	string timing_label = "bfs_batch";
};

} // namespace duckdb
