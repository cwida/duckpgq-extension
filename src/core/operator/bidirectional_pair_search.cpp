#include "duckpgq/core/operator/bidirectional_pair_search.hpp"
#include "duckpgq/core/utils/parallel_for.hpp"

namespace duckdb {

bool SearchGraphSide::HasRowLookup() const {
	if (csrs.empty()) {
		return false;
	}
	for (auto &csr : csrs) {
		if (!csr || !csr->segments.empty()) {
			return false;
		}
	}
	for (auto &delta : delta_csrs) {
		if (delta && !delta->segments.empty()) {
			return false;
		}
	}
	return true;
}

namespace {
//! fn(source) for every source in [begin, end) that has a row in the partition
template <class FN>
void ForEachRowSource(const LocalCSR &csr, idx_t begin, idx_t end, FN &&fn) {
	if (csr.HasSparseRows()) {
		auto first =
		    std::lower_bound(csr.source_vertices.begin(), csr.source_vertices.end(), NumericCast<uint32_t>(begin));
		for (auto row = NumericCast<idx_t>(first - csr.source_vertices.begin()); row < csr.source_vertices.size();
		     row++) {
			auto source = csr.source_vertices[row];
			if (source >= end) {
				break;
			}
			if (csr.row_offsets[row] != csr.row_offsets[row + 1]) {
				fn(source);
			}
		}
		return;
	}
	auto limit = std::min<idx_t>(end, csr.v_array_size > 0 ? csr.v_array_size - 1 : 0);
	for (idx_t source = begin; source < limit; source++) {
		if (csr.v[source].load(std::memory_order_relaxed) != csr.v[source + 1].load(std::memory_order_relaxed)) {
			fn(source);
		}
	}
}
} // namespace

idx_t VertexPartitionDirectory::Rows(const unsafe_vector<shared_ptr<LocalCSR>> &csrs) {
	idx_t rows = 0;
	for (auto &csr : csrs) {
		if (csr) {
			rows += csr->GetVertexSize();
		}
	}
	return rows;
}

bool VertexPartitionDirectory::BuiltFor(const unsafe_vector<shared_ptr<LocalCSR>> &csrs) const {
	if (built_for.size() != csrs.size()) {
		return false;
	}
	for (idx_t i = 0; i < csrs.size(); i++) {
		if (built_for[i] != csrs[i].get()) {
			return false;
		}
	}
	return true;
}

shared_ptr<VertexPartitionDirectory> VertexPartitionDirectory::Build(ParallelScheduler where,
                                                                     const unsafe_vector<shared_ptr<LocalCSR>> &csrs,
                                                                     idx_t v_size, idx_t threads) {
	if (csrs.empty() || csrs.size() > NumericLimits<uint16_t>::Maximum() ||
	    Rows(csrs) >= NumericLimits<uint32_t>::Maximum()) {
		return nullptr;
	}
	for (auto &csr : csrs) {
		if (!csr || !csr->segments.empty()) {
			return nullptr;
		}
	}
	auto directory = make_shared_ptr<VertexPartitionDirectory>();
	directory->offsets.assign(v_size + 1, 0);
	auto &offsets = directory->offsets;
	// A chunk owns a range of vertices in both passes: it counts and writes the entries of its vertices only
	ParallelFor(where, v_size, threads, [&](idx_t begin, idx_t end, idx_t) {
		for (auto &csr : csrs) {
			ForEachRowSource(*csr, begin, end, [&](idx_t source) { offsets[source + 1]++; });
		}
	});
	for (idx_t vertex = 0; vertex < v_size; vertex++) {
		offsets[vertex + 1] += offsets[vertex];
	}
	directory->partitions.resize(offsets[v_size]);
	vector<uint32_t> cursor(offsets.begin(), offsets.end() - 1);
	auto &partitions = directory->partitions;
	ParallelFor(where, v_size, threads, [&](idx_t begin, idx_t end, idx_t) {
		for (idx_t partition_idx = 0; partition_idx < csrs.size(); partition_idx++) {
			ForEachRowSource(*csrs[partition_idx], begin, end, [&](idx_t source) {
				partitions[cursor[source]++] = NumericCast<uint16_t>(partition_idx);
			});
		}
	});
	directory->built_for.reserve(csrs.size());
	for (auto &csr : csrs) {
		directory->built_for.push_back(csr.get());
	}
	return directory;
}

unique_ptr<PairSearchScratch> PairSearchScratchPool::Acquire(idx_t words) {
	{
		lock_guard<mutex> guard(lock);
		if (!free.empty()) {
			auto scratch = std::move(free.back());
			free.pop_back();
			return scratch;
		}
	}
	auto scratch = make_uniq<PairSearchScratch>();
	scratch->memory = DuckPGQMemoryReservation(context);
	scratch->memory.Reserve(2 * words * sizeof(uint64_t));
	for (auto &seen : scratch->seen) {
		vector<atomic<uint64_t>>(words).swap(seen);
	}
	return scratch;
}

void PairSearchScratchPool::Release(unique_ptr<PairSearchScratch> scratch) {
	lock_guard<mutex> guard(lock);
	free.push_back(std::move(scratch));
}

BidirectionalPairSearch::BidirectionalPairSearch(ClientContext &context_p, shared_ptr<SearchGraphSide> forward,
                                                 shared_ptr<SearchGraphSide> backward, idx_t v_size_p,
                                                 bool track_parents_p, idx_t max_depth_p,
                                                 idx_t sparse_frontier_divisor_p,
                                                 shared_ptr<PairSearchScratchPool> pool_p)
    : context(context_p), list_memory(context_p), pool(std::move(pool_p)), v_size(v_size_p),
      track_parents(track_parents_p), max_depth(max_depth_p), sparse_frontier_divisor(sparse_frontier_divisor_p) {
	graphs[0] = std::move(forward);
	graphs[1] = std::move(backward);
	sides[0].graph = graphs[0].get();
	sides[1].graph = graphs[1].get();
}

BidirectionalPairSearch::~BidirectionalPairSearch() {
	ReleaseScratch();
}

void BidirectionalPairSearch::ReserveBitmap(idx_t bytes) {
	if (!bitmap_memory_bound) {
		bitmap_memory = DuckPGQMemoryReservation(context);
		bitmap_memory_bound = true;
	}
	bitmap_memory.Reserve(bytes);
}

void BidirectionalPairSearch::ReleaseScratch() {
	if (!scratch) {
		return;
	}
	auto words = (v_size + 63) / 64;
	for (auto &side : sides) {
		// A level that did not finish (the query was interrupted) left its discoveries in the workers' lists
		for (auto &next : side.next_lists) {
			side.touched.insert(side.touched.end(), next.begin(), next.end());
		}
		if (side.touched.size() * 8 >= words) {
			for (idx_t word = 0; word < words; word++) {
				side.seen[word].store(0, std::memory_order_relaxed);
			}
		} else {
			for (auto vertex : side.touched) {
				side.seen[vertex >> 6].store(0, std::memory_order_relaxed);
			}
		}
		side.seen = nullptr;
	}
	pool->Release(std::move(scratch));
}

bool BidirectionalPairSearch::Start(int64_t source, int64_t target, idx_t worker_count_p) {
	if (source < 0 || target < 0 || static_cast<idx_t>(source) >= v_size || static_cast<idx_t>(target) >= v_size) {
		return false;
	}
	source_vertex = NumericCast<uint32_t>(source);
	target_vertex = NumericCast<uint32_t>(target);
	if (source_vertex == target_vertex) {
		meet_vertex = source_vertex;
		length = 0;
		return false;
	}
	if (sample_counts && sample_counts->Stopped()) {
		abandoned = true; // the sample ended before this search began
		return false;
	}
	worker_count = std::max<idx_t>(1, worker_count_p);
	if (pool) {
		scratch = pool->Acquire((v_size + 63) / 64);
		sides[0].touched.push_back(source_vertex);
		sides[1].touched.push_back(target_vertex);
	}
	for (idx_t side_idx = 0; side_idx < 2; side_idx++) {
		auto &side = sides[side_idx];
		if (scratch) {
			side.seen = scratch->seen[side_idx].data();
		} else {
			ReserveBitmap((v_size + 63) / 64 * sizeof(uint64_t));
			vector<atomic<uint64_t>>((v_size + 63) / 64).swap(side.own_seen);
			side.seen = side.own_seen.data();
		}
		side.next_lists.assign(worker_count, {});
		if (track_parents) {
			side.discoveries.assign(worker_count, {});
		}
	}
	sides[0].MarkSeen(source_vertex);
	sides[0].frontier.push_back(source_vertex);
	sides[1].MarkSeen(target_vertex);
	sides[1].frontier.push_back(target_vertex);
	// Start() runs in the scheduler: the first level always goes to the workers
	return PrepareLevel(nullptr);
}

bool BidirectionalPairSearch::PrepareLevel(optional_ptr<InterruptChecker> interrupt) {
	while (true) {
		if (sides[0].frontier.empty() || sides[1].frontier.empty()) {
			return false; // one side has explored everything it reaches
		}
		if (max_depth > 0 && sides[0].depth + sides[1].depth >= max_depth) {
			return false; // the next level could only close a path longer than the bound
		}
		expanding = sides[0].frontier.size() <= sides[1].frontier.size() ? 0 : 1;
		auto &side = sides[expanding];
		frontier_cursor = 0;
		sweep = sparse_frontier_divisor == 0 || side.frontier.size() * sparse_frontier_divisor >= v_size;
		if (sweep) {
			// The frontier as a bitmap (v_size / 8 bytes: it stays in the cache while the rows are scanned)
			if (side.in_frontier.empty()) {
				ReserveBitmap((v_size + 63) / 64 * sizeof(uint64_t));
			}
			side.in_frontier.assign((v_size + 63) / 64, 0);
			for (auto vertex : side.frontier) {
				side.in_frontier[vertex >> 6] |= uint64_t(1) << (vertex & 63);
			}
			auto partitions = std::max<idx_t>(1, side.graph->csrs.size());
			sweep_sub_ranges = std::min<idx_t>(
			    SWEEP_MAX_SUB_RANGES,
			    std::max<idx_t>(1, (worker_count * SWEEP_TASKS_PER_WORKER + partitions - 1) / partitions));
			sweep_cursor = 0;
			sweeps++;
			return true;
		}
		if (!interrupt || worker_count == 1 || side.frontier.size() > FRONTIER_SLICE) {
			return true;
		}
		// One slice is one worker's work: cheaper here than as a phase of tasks
		RunLevel(0, *interrupt);
		if (!FinishLevel()) {
			return false;
		}
	}
}

namespace {
//! Work of the calling worker in the level it runs, added to the search's count when the level's work ends
static idx_t &LevelWorkCount() {
	thread_local idx_t work = 0;
	return work;
}
struct LevelWork {
	explicit LevelWork(atomic<idx_t> &total_p) : total(total_p) {
		LevelWorkCount() = 0;
	}
	~LevelWork() {
		total.fetch_add(LevelWorkCount(), std::memory_order_relaxed);
	}
	atomic<idx_t> &total;
};
} // namespace

void BidirectionalPairSearch::RunLevel(idx_t worker_id, InterruptChecker &interrupt) {
	LevelWork count(work);
	// The level's work reported so far; one more per slice or task, so that a level of no work counts as well
	idx_t reported = 0;
	auto report = [&]() {
		auto done = LevelWorkCount();
		interrupt.Step(done - reported + 1);
		reported = done;
	};
	auto &side = sides[expanding];
	auto &other = sides[1 - expanding];
	auto &frontier = side.frontier;
	auto &next = side.next_lists[worker_id];
	auto log = track_parents ? &side.discoveries[worker_id] : nullptr;
	if (sweep) {
		auto &graph = *side.graph;
		auto task_count = graph.csrs.size() * sweep_sub_ranges;
		while (meet_vertex.load(std::memory_order_relaxed) == NO_VERTEX &&
		       !(sample_counts && sample_counts->Stopped())) {
			auto task_idx = sweep_cursor.fetch_add(1);
			if (task_idx >= task_count) {
				break;
			}
			auto partition_idx = task_idx / sweep_sub_ranges;
			auto sub = task_idx % sweep_sub_ranges;
			auto suppressed_bits = partition_idx < graph.suppressed.size() && graph.suppressed[partition_idx]
			                           ? graph.suppressed[partition_idx]->data()
			                           : nullptr;
			if (!ExplorePartition(side, other, *graph.csrs[partition_idx], suppressed_bits, partition_idx, false, sub,
			                      sweep_sub_ranges, next, log)) {
				break;
			}
			report();
			if (partition_idx < graph.delta_csrs.size() && graph.delta_csrs[partition_idx] &&
			    !ExplorePartition(side, other, *graph.delta_csrs[partition_idx], nullptr, partition_idx, true, sub,
			                      sweep_sub_ranges, next, log)) {
				break;
			}
		}
		return;
	}
	while (meet_vertex.load(std::memory_order_relaxed) == NO_VERTEX && !(sample_counts && sample_counts->Stopped())) {
		auto begin = frontier_cursor.fetch_add(FRONTIER_SLICE);
		if (begin >= frontier.size()) {
			break;
		}
		auto end = std::min<idx_t>(frontier.size(), begin + FRONTIER_SLICE);
		for (idx_t i = begin; i < end; i++) {
			if (!ExpandVertex(side, other, frontier[i], next, log)) {
				return;
			}
		}
		report();
	}
}

bool BidirectionalPairSearch::AdvanceLevel(InterruptChecker &interrupt) {
	return FinishLevel() && PrepareLevel(&interrupt);
}

bool BidirectionalPairSearch::FinishLevel() {
	auto &side = sides[expanding];
	side.depth++;
	side.frontier.clear();
	// A discovered vertex is listed by its worker and in the frontier, among the vertices to clear in the pool's
	// bitmaps, and with its parent and edge when the search returns a path
	idx_t bytes_per_discovery =
	    2 * sizeof(uint32_t) + (scratch ? sizeof(uint32_t) : 0) + (track_parents ? sizeof(Discovery) : 0);
	for (auto &next : side.next_lists) {
		list_memory.Add(next.size() * bytes_per_discovery);
		discovered += next.size();
		if (scratch) {
			side.touched.insert(side.touched.end(), next.begin(), next.end());
		}
		if (side.frontier.empty()) {
			side.frontier.swap(next);
		} else {
			side.frontier.insert(side.frontier.end(), next.begin(), next.end());
		}
		next.clear();
	}
	if (sample_counts) {
		auto read = work.load(std::memory_order_relaxed);
		sample_counts->Add(read - reported_work, 1);
		reported_work = read;
	}
	if (meet_vertex.load(std::memory_order_relaxed) != NO_VERTEX) {
		length = NumericCast<int64_t>(sides[0].depth + sides[1].depth);
		return false;
	}
	if (sample_counts && sample_counts->Stopped()) {
		abandoned = true; // the level may be incomplete: no result
		return false;
	}
	return true;
}

bool BidirectionalPairSearch::RelaxRow(Side &side, const Side &other, const LocalCSR &csr, uint32_t start_edges,
                                       uint32_t end_edges, const uint64_t *suppressed_bits, uint32_t from,
                                       idx_t partition_idx, bool is_delta, vector<uint32_t> &next,
                                       vector<Discovery> *log) {
	for (auto offset = start_edges; offset < end_edges; offset++) {
		LevelWorkCount()++;
		if (suppressed_bits && ((suppressed_bits[offset >> 6] >> (offset & 63)) & 1)) {
			continue;
		}
		auto target = csr.e[offset] + csr.start_vertex;
		if (!side.MarkSeen(target)) {
			continue;
		}
		if (log) {
			log->push_back({NumericCast<uint32_t>(target), from, PackEdge(partition_idx, offset, is_delta)});
		}
		// Listed before the meeting is tested: the list is also what clears the pool's bitmaps
		next.push_back(NumericCast<uint32_t>(target));
		// The other side is not expanded during this level, so its seen bits are stable
		if (other.Seen(target)) {
			uint32_t none = NO_VERTEX;
			meet_vertex.compare_exchange_strong(none, NumericCast<uint32_t>(target), std::memory_order_relaxed);
			return false;
		}
	}
	return true;
}

bool BidirectionalPairSearch::ExplorePartition(Side &side, const Side &other, const LocalCSR &csr,
                                               const uint64_t *suppressed_bits, idx_t partition_idx, bool is_delta,
                                               idx_t sub, idx_t subs, vector<uint32_t> &next, vector<Discovery> *log) {
	auto in_frontier = side.in_frontier.data();
	if (csr.HasSparseRows()) {
		auto rows = csr.source_vertices.size();
		LevelWorkCount() += rows * (sub + 1) / subs - rows * sub / subs;
		for (idx_t row_idx = rows * sub / subs; row_idx < rows * (sub + 1) / subs; row_idx++) {
			auto from = csr.source_vertices[row_idx];
			if (!((in_frontier[from >> 6] >> (from & 63)) & 1)) {
				continue;
			}
			if (!RelaxRow(side, other, csr, csr.row_offsets[row_idx], csr.row_offsets[row_idx + 1], suppressed_bits,
			              from, partition_idx, is_delta, next, log)) {
				return false;
			}
		}
		return true;
	}
	auto vertices = csr.GetVertexSize();
	LevelWorkCount() += vertices * (sub + 1) / subs - vertices * sub / subs;
	for (idx_t vertex = vertices * sub / subs; vertex < vertices * (sub + 1) / subs; vertex++) {
		if (!((in_frontier[vertex >> 6] >> (vertex & 63)) & 1)) {
			continue;
		}
		if (!RelaxRow(side, other, csr, csr.v[vertex].load(std::memory_order_relaxed),
		              csr.v[vertex + 1].load(std::memory_order_relaxed), suppressed_bits, NumericCast<uint32_t>(vertex),
		              partition_idx, is_delta, next, log)) {
			return false;
		}
	}
	return true;
}

bool BidirectionalPairSearch::ExpandVertex(Side &side, const Side &other, uint32_t vertex, vector<uint32_t> &next,
                                           vector<Discovery> *log) {
	auto &graph = *side.graph;
	if (graph.directory && vertex + 1 < graph.directory->offsets.size()) {
		// The partitions that hold edges of the vertex, then the partitions with a delta
		auto &directory = *graph.directory;
		auto begin = directory.offsets[vertex];
		auto end = directory.offsets[vertex + 1];
		LevelWorkCount() += end - begin + graph.delta_indices.size();
		uint32_t start_edges;
		uint32_t end_edges;
		for (auto entry = begin; entry < end; entry++) {
			idx_t partition_idx = directory.partitions[entry];
			auto &csr = *graph.csrs[partition_idx];
			if (!csr.GetRowEdges(vertex, start_edges, end_edges)) {
				continue;
			}
			auto suppressed_bits = partition_idx < graph.suppressed.size() && graph.suppressed[partition_idx]
			                           ? graph.suppressed[partition_idx]->data()
			                           : nullptr;
			if (!RelaxRow(side, other, csr, start_edges, end_edges, suppressed_bits, vertex, partition_idx, false, next,
			              log)) {
				return false;
			}
		}
		for (auto partition_idx : graph.delta_indices) {
			auto &delta = *graph.delta_csrs[partition_idx];
			if (delta.GetRowEdges(vertex, start_edges, end_edges) &&
			    !RelaxRow(side, other, delta, start_edges, end_edges, nullptr, vertex, partition_idx, true, next,
			              log)) {
				return false;
			}
		}
		return true;
	}
	LevelWorkCount() += graph.csrs.size();
	for (idx_t partition_idx = 0; partition_idx < graph.csrs.size(); partition_idx++) {
		auto &csr = *graph.csrs[partition_idx];
		uint32_t start_edges;
		uint32_t end_edges;
		if (csr.GetRowEdges(vertex, start_edges, end_edges)) {
			auto suppressed_bits = partition_idx < graph.suppressed.size() && graph.suppressed[partition_idx]
			                           ? graph.suppressed[partition_idx]->data()
			                           : nullptr;
			if (!RelaxRow(side, other, csr, start_edges, end_edges, suppressed_bits, vertex, partition_idx, false, next,
			              log)) {
				return false;
			}
		}
		if (partition_idx < graph.delta_csrs.size() && graph.delta_csrs[partition_idx]) {
			auto &delta = *graph.delta_csrs[partition_idx];
			if (delta.GetRowEdges(vertex, start_edges, end_edges) &&
			    !RelaxRow(side, other, delta, start_edges, end_edges, nullptr, vertex, partition_idx, true, next,
			              log)) {
				return false;
			}
		}
	}
	return true;
}

vector<const BidirectionalPairSearch::Discovery *> BidirectionalPairSearch::Side::DiscoveryIndex() const {
	vector<const Discovery *> index;
	idx_t count = 0;
	for (auto &log : discoveries) {
		count += log.size();
	}
	index.reserve(count);
	for (auto &log : discoveries) {
		for (auto &discovery : log) {
			index.push_back(&discovery);
		}
	}
	// A side discovers a vertex once (MarkSeen), so no two entries are equal
	std::sort(index.begin(), index.end(),
	          [](const Discovery *left, const Discovery *right) { return left->vertex < right->vertex; });
	return index;
}

const BidirectionalPairSearch::Discovery &
BidirectionalPairSearch::Side::DiscoveryOf(const vector<const Discovery *> &index, uint32_t vertex) {
	auto found = std::lower_bound(index.begin(), index.end(), vertex,
	                              [](const Discovery *discovery, uint32_t value) { return discovery->vertex < value; });
	if (found == index.end() || (*found)->vertex != vertex) {
		throw InternalException("Bidirectional search: a vertex on the path has no logged discovery");
	}
	return **found;
}

bool BidirectionalPairSearch::EdgeRowId(const SearchGraphSide &graph, uint64_t packed, row_t &row) {
	if (packed == INVALID_EDGE) {
		return false;
	}
	bool is_delta = (packed >> 63) != 0;
	idx_t partition_idx = (packed >> 32) & 0x7FFFFFFF;
	auto offset = static_cast<uint32_t>(packed & 0xFFFFFFFF);
	auto &partitions = is_delta ? graph.delta_csrs : graph.csrs;
	if (partition_idx >= partitions.size() || !partitions[partition_idx] || !partitions[partition_idx]->HasRowIds()) {
		return false;
	}
	row = partitions[partition_idx]->row_ids[offset];
	return true;
}

bool BidirectionalPairSearch::FindEdgeRowId(const SearchGraphSide &graph, uint32_t from, uint32_t to, row_t &row) {
	auto find_in = [&](const LocalCSR &csr, const uint64_t *suppressed_bits) {
		uint32_t start_edges;
		uint32_t end_edges;
		if (!csr.HasRowIds() || to < csr.start_vertex || !csr.GetRowEdges(from, start_edges, end_edges)) {
			return false;
		}
		for (auto offset = start_edges; offset < end_edges; offset++) {
			if (suppressed_bits && ((suppressed_bits[offset >> 6] >> (offset & 63)) & 1)) {
				continue;
			}
			if (csr.e[offset] + csr.start_vertex == to) {
				row = csr.row_ids[offset];
				return true;
			}
		}
		return false;
	};
	for (idx_t partition_idx = 0; partition_idx < graph.csrs.size(); partition_idx++) {
		auto suppressed_bits = partition_idx < graph.suppressed.size() && graph.suppressed[partition_idx]
		                           ? graph.suppressed[partition_idx]->data()
		                           : nullptr;
		if (find_in(*graph.csrs[partition_idx], suppressed_bits)) {
			return true;
		}
		if (partition_idx < graph.delta_csrs.size() && graph.delta_csrs[partition_idx] &&
		    find_in(*graph.delta_csrs[partition_idx], nullptr)) {
			return true;
		}
	}
	return false;
}

void BidirectionalPairSearch::AppendPath(vector<int64_t> &values, vector<bool> &valid) const {
	if (length < 0) {
		return;
	}
	if (length == 0) {
		values.push_back(source_vertex);
		valid.push_back(true);
		return;
	}
	if (!track_parents) {
		throw InternalException("Bidirectional search: a path was requested without parent tracking");
	}
	auto meet = meet_vertex.load(std::memory_order_relaxed);
	// The walk asks for the discovery of every vertex on the path: each side's log is indexed by vertex once
	DuckPGQMemoryReservation index_memory(context);
	idx_t discovered = 0;
	for (auto &side : sides) {
		for (auto &log : side.discoveries) {
			discovered += log.size();
		}
	}
	index_memory.Reserve(discovered * sizeof(const Discovery *));
	auto forward_index = sides[0].DiscoveryIndex();
	auto backward_index = sides[1].DiscoveryIndex();
	// Forward half, walked from the meeting vertex back to the source: [meet, edge, parent, ..., source]
	vector<int64_t> reversed;
	vector<bool> reversed_valid;
	auto current = meet;
	reversed.push_back(current);
	reversed_valid.push_back(true);
	while (current != source_vertex) {
		auto &discovery = Side::DiscoveryOf(forward_index, current);
		row_t row = 0;
		bool has_row = EdgeRowId(*sides[0].graph, discovery.edge, row);
		reversed.push_back(has_row ? row : 0);
		reversed_valid.push_back(has_row);
		current = discovery.parent;
		reversed.push_back(current);
		reversed_valid.push_back(true);
	}
	for (idx_t i = reversed.size(); i > 0; i--) {
		values.push_back(reversed[i - 1]);
		valid.push_back(reversed_valid[i - 1]);
	}
	// Backward half, from the meeting vertex on to the destination. The backward side discovered `current` through
	// the reverse edge next -> current, which is the edge current -> next of the graph: its row id comes from the
	// reverse partition when that carries row ids (an undirected index, whose mirror has the edge's row id), and
	// from the forward partitions otherwise (a stored reverse side has none)
	current = meet;
	while (current != target_vertex) {
		auto &discovery = Side::DiscoveryOf(backward_index, current);
		auto next = discovery.parent;
		row_t row = 0;
		bool has_row =
		    EdgeRowId(*sides[1].graph, discovery.edge, row) || FindEdgeRowId(*sides[0].graph, current, next, row);
		values.push_back(has_row ? row : 0);
		valid.push_back(has_row);
		values.push_back(next);
		valid.push_back(true);
		current = next;
	}
}

} // namespace duckdb
