#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/iterative_length_function_data.hpp"

#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/lane_search.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

namespace {

//! The lanes of shortestpath: a multi-lane BFS that keeps, per vertex and lane, the vertex and the edge it was first
//! reached through, from which the path to the destination is read back.
class ShortestPathSearch {
public:
	ShortestPathSearch(ClientContext &context, const CSR &csr, int64_t v_size_p, Vector &result_p)
	    : v_size(v_size_p), v(csr.Offsets()), e(csr.e), edge_ids(csr.edge_ids), memory(context), result(result_p),
	      result_writer(FlatVector::ScatterWriter<list_entry_t>(result_p)) {
		auto size = NumericCast<idx_t>(v_size);
		memory.Reserve<LaneSet>(3 * v_size);
		memory.Reserve<int64_t>(2 * v_size * LANE_LIMIT);
		seen.resize(size);
		visit.resize(size);
		next.resize(size);
		parent_vertex.resize(size * LANE_LIMIT);
		parent_edge.resize(size * LANE_LIMIT);
	}

	void Clear() {
		for (int64_t i = 0; i < v_size; i++) {
			seen[i] = 0;
			visit[i] = 0;
		}
		std::fill(parent_vertex.begin(), parent_vertex.end(), NO_PARENT);
		std::fill(parent_edge.begin(), parent_edge.end(), NO_PARENT);
	}
	void Start(idx_t lane, int64_t source, int64_t) {
		visit[source][lane] = true;
		// the source is its own parent, reached through no edge
		parent_vertex[Slot(source, lane)] = source;
		parent_edge[Slot(source, lane)] = SOURCE_EDGE;
	}
	bool Expand(int64_t) {
		auto change = ExpandLanes(v_size, v, e, seen, visit, next, [&](int64_t i, int64_t offset, int64_t n) {
			for (idx_t lane = 0; lane < LANE_LIMIT; lane++) {
				if (visit[i][lane] && parent_vertex[Slot(n, lane)] == NO_PARENT) {
					parent_vertex[Slot(n, lane)] = i;
					parent_edge[Slot(n, lane)] = edge_ids[offset];
				}
			}
		});
		std::swap(visit, next);
		return change;
	}
	bool Reached(idx_t lane, int64_t destination) const {
		return seen[destination][lane];
	}
	void WriteNull(idx_t row) {
		result_writer.SetInvalid(row);
	}
	void WriteSameVertex(idx_t row, int64_t vertex) {
		path.assign(1, vertex);
		WritePath(row);
	}
	void WriteFound(idx_t row, idx_t lane, int64_t source, int64_t destination, int64_t) {
		// [destination, edge, vertex, ..., edge, source], reversed below
		path.clear();
		path.push_back(destination);
		path.push_back(parent_edge[Slot(destination, lane)]);
		auto vertex = parent_vertex[Slot(destination, lane)];
		while (vertex != source) {
			if (vertex == NO_PARENT || vertex == parent_vertex[Slot(vertex, lane)]) {
				result_writer.SetInvalid(row);
				return;
			}
			path.push_back(vertex);
			path.push_back(parent_edge[Slot(vertex, lane)]);
			vertex = parent_vertex[Slot(vertex, lane)];
		}
		path.push_back(source);
		std::reverse(path.begin(), path.end());
		WritePath(row);
	}

private:
	static constexpr int64_t NO_PARENT = -1;
	static constexpr int64_t SOURCE_EDGE = -2;

	static idx_t Slot(int64_t vertex, idx_t lane) {
		return NumericCast<idx_t>(vertex) * LANE_LIMIT + lane;
	}
	void WritePath(idx_t row) {
		auto &entry = result_writer[row];
		entry.offset = ListVector::GetListSize(result);
		entry.length = path.size();
		for (auto id : path) {
			ListVector::PushBack(result, Value::BIGINT(id));
		}
	}

	const int64_t v_size;
	const int64_t *v;
	const vector<int64_t> &e;
	const vector<int64_t> &edge_ids;
	DuckPGQMemoryReservation memory;
	vector<LaneSet> seen;
	vector<LaneSet> visit;
	vector<LaneSet> next;
	//! Per vertex and lane (Slot) the vertex and the edge through which the lane first reached it
	vector<int64_t> parent_vertex;
	vector<int64_t> parent_edge;
	//! The path being written, kept between rows
	vector<int64_t> path;
	Vector &result;
	VectorScatterWriter<list_entry_t> result_writer;
};

} // namespace

static void ShortestPathFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	ExecuteLaneSearches<ShortestPathSearch>(args, state, result, "shortestpath");
}

//------------------------------------------------------------------------------
// shortestpathbounded(csr_id, v_size, src, dst, lower, upper)
// iterativelengthbounded(csr_id, v_size, src, dst, lower, upper)
//
// shortestpathbounded returns the shortest walk from src to dst whose length lies in [lower, upper], as the same list
// of alternating vertex and edge ids that shortestpath() returns, or NULL when no such walk exists.
// iterativelengthbounded runs the same search and returns only the length of that walk (or NULL), without storing
// parents; it is the filter, shortestpathbounded builds the path for the rows that pass it. Walks may revisit
// vertices, so a source reaches itself through a cycle when lower > 0.
//
// Every walk of length >= lower passes, after exactly lower steps, through a vertex of F_lower (the vertices reachable
// in exactly lower steps). The search therefore expands the exact-length frontiers F_0 .. F_lower without pruning,
// keeping one parent per frontier entry, and then runs an ordinary BFS from F_lower up to the upper bound.
// iterativelengthbounded runs this search for up to LANE_LIMIT sources at once, one bitset lane per source, as
// iterativelength() does; with a single source it uses the single-source search, which is kept between chunks.
//------------------------------------------------------------------------------
namespace {

struct BoundedSearch {
	explicit BoundedSearch(bool store_paths_p) : store_paths(store_paths_p) {
	}

	//! Whether parents are stored, so that Reconstruct can be called (shortestpathbounded) or not
	//! (iterativelengthbounded).
	const bool store_paths;

	//! The last search, which is reused while consecutive rows share the source and bounds.
	bool has_search = false;
	int64_t v_size = -1;
	int64_t src = -1;
	int64_t lower = 0;
	int64_t upper = 0;

	//! Per-vertex buffers of size v_size, kept between searches.
	//! stamp[n] == generation: n is already in the frontier being built.
	vector<idx_t> stamp;
	idx_t generation = 0;
	//! CSR position through which n entered the level being built, and the index of its parent in the previous level.
	vector<int64_t> pending_pos;
	vector<int64_t> pending_parent;
	//! Index of n in F_lower.
	vector<int64_t> index_in_lower;
	//! BFS phase from F_lower: distance beyond lower (-1 = not reached) and parents.
	vector<int64_t> bfs_dist;
	vector<int64_t> bfs_parent_v;
	vector<int64_t> bfs_parent_e;
	//! Vertices whose bfs_dist was set, so that the next search resets only those.
	vector<int64_t> bfs_touched;

	//! Frontiers as sorted vertex lists. Sorting keeps the parent choice of a scan in vertex order.
	vector<int64_t> frontier;
	vector<int64_t> next;

	//! Exact-length phase, stored only for the entries of each frontier: entry j of level k (1 <= k <= lower) is at
	//! level_start[k - 1] + j. level_pos is the CSR position of the edge into the entry, so the entry's vertex is
	//! e[level_pos] and its edge edge_ids[level_pos]; level_parent is the index of its parent in level k - 1.
	vector<idx_t> level_start;
	vector<int64_t> level_pos;
	vector<int64_t> level_parent;

	//! The bytes of the per-vertex buffers below.
	DuckPGQMemoryReservation memory;

	void Resize(ClientContext &context, int64_t v_size_p) {
		// Free the old buffers first, and mark them unusable until the new reservation succeeded
		v_size = -1;
		stamp = {};
		bfs_dist = {};
		pending_pos = {};
		pending_parent = {};
		index_in_lower = {};
		bfs_parent_v = {};
		bfs_parent_e = {};
		memory = DuckPGQMemoryReservation(context);
		memory.Reserve<idx_t>(v_size_p);
		memory.Reserve<int64_t>((store_paths ? 6 : 1) * v_size_p);
		v_size = v_size_p;
		auto size = NumericCast<idx_t>(v_size);
		stamp.assign(size, 0);
		generation = 0;
		bfs_dist.assign(size, -1);
		bfs_touched.clear();
		if (store_paths) {
			pending_pos.assign(size, -1);
			pending_parent.assign(size, -1);
			index_in_lower.assign(size, -1);
			bfs_parent_v.assign(size, -1);
			bfs_parent_e.assign(size, -1);
		}
	}

	void CheckMemory(ClientContext &context) const {
		auto bytes =
		    (level_pos.capacity() + level_parent.capacity()) * sizeof(int64_t) + level_start.capacity() * sizeof(idx_t);
		auto limit = BufferManager::GetBufferManager(context).GetMaxMemory();
		if (bytes > limit) {
			throw OutOfMemoryException("shortestpathbounded: the walks of length %lld from vertex %lld need more than "
			                           "the memory limit (%llu bytes)",
			                           lower, src, limit);
		}
	}

	void Run(ClientContext &context, InterruptChecker &interrupt, int64_t v_size_p, const int64_t *v,
	         const vector<int64_t> &e, const vector<int64_t> &edge_ids, int64_t src_p, int64_t lower_p,
	         int64_t upper_p) {
		if (has_search && v_size == v_size_p && src == src_p && lower == lower_p && upper == upper_p) {
			return;
		}
		has_search = false;
		if (v_size != v_size_p) {
			Resize(context, v_size_p);
		} else {
			for (auto n : bfs_touched) {
				bfs_dist[n] = -1;
			}
			bfs_touched.clear();
		}
		src = src_p;
		lower = lower_p;
		upper = upper_p;
		level_start.clear();
		level_pos.clear();
		level_parent.clear();

		frontier.clear();
		frontier.push_back(src);
		bool reached_lower = true;
		for (int64_t level = 1; level <= lower; level++) {
			interrupt.Step(frontier.size());
			generation++;
			next.clear();
			for (idx_t i = 0; i < frontier.size(); i++) {
				auto u = frontier[i];
				for (auto pos = v[u]; pos < v[u + 1]; pos++) {
					auto n = e[pos];
					if (stamp[n] != generation) {
						stamp[n] = generation;
						next.push_back(n);
						if (store_paths) {
							pending_pos[n] = pos;
							pending_parent[n] = NumericCast<int64_t>(i);
						}
					}
				}
			}
			if (next.empty()) {
				reached_lower = false; // no walk is long enough
				break;
			}
			std::sort(next.begin(), next.end());
			if (store_paths) {
				level_start.push_back(level_pos.size());
				for (auto n : next) {
					level_pos.push_back(pending_pos[n]);
					level_parent.push_back(pending_parent[n]);
				}
				CheckMemory(context);
			}
			std::swap(frontier, next);
		}
		has_search = true;
		if (!reached_lower) {
			return;
		}

		for (idx_t i = 0; i < frontier.size(); i++) {
			auto n = frontier[i];
			bfs_dist[n] = 0;
			bfs_touched.push_back(n);
			if (store_paths) {
				index_in_lower[n] = NumericCast<int64_t>(i);
			}
		}
		for (int64_t extra = 1; extra <= upper - lower; extra++) {
			interrupt.Step(frontier.size());
			next.clear();
			for (auto u : frontier) {
				for (auto pos = v[u]; pos < v[u + 1]; pos++) {
					auto n = e[pos];
					if (bfs_dist[n] == -1) {
						bfs_dist[n] = extra;
						bfs_touched.push_back(n);
						if (store_paths) {
							bfs_parent_v[n] = u;
							bfs_parent_e[n] = edge_ids[pos];
						}
						next.push_back(n);
					}
				}
			}
			if (next.empty()) {
				break;
			}
			std::sort(next.begin(), next.end());
			std::swap(frontier, next);
		}
	}

	//! Length of the shortest walk to dst within the bounds, or -1 if there is none.
	int64_t Length(int64_t dst) const {
		return bfs_dist[dst] == -1 ? -1 : lower + bfs_dist[dst];
	}

	//! Writes the walk to dst as [src, e, v, ..., e, dst]; returns false if dst is not reachable within the bounds.
	bool Reconstruct(int64_t dst, const vector<int64_t> &e, const vector<int64_t> &edge_ids,
	                 vector<int64_t> &output) const {
		D_ASSERT(store_paths);
		output.clear();
		if (bfs_dist[dst] == -1) {
			return false;
		}
		auto current = dst;
		output.push_back(current);
		while (bfs_dist[current] > 0) {
			output.push_back(bfs_parent_e[current]);
			current = bfs_parent_v[current];
			output.push_back(current);
		}
		auto index = index_in_lower[current];
		for (auto level = lower; level > 0; level--) {
			auto entry = level_start[level - 1] + NumericCast<idx_t>(index);
			output.push_back(edge_ids[level_pos[entry]]);
			index = level_parent[entry];
			current = level == 1 ? src : e[level_pos[level_start[level - 2] + NumericCast<idx_t>(index)]];
			output.push_back(current);
		}
		std::reverse(output.begin(), output.end());
		return true;
	}
};

//! Per-thread state of shortestpathbounded and iterativelengthbounded: the buffers and the last single-source search,
//! kept between chunks, and for iterativelengthbounded the bitsets of the multi-source search.
struct BoundedSearchLocalState : public FunctionLocalState {
	explicit BoundedSearchLocalState(bool store_paths) : search(store_paths) {
	}
	BoundedSearch search;
	//! The bytes of visit, next and seen.
	DuckPGQMemoryReservation lane_memory;
	vector<std::bitset<LANE_LIMIT>> visit;
	vector<std::bitset<LANE_LIMIT>> next;
	vector<std::bitset<LANE_LIMIT>> seen;
};

unique_ptr<FunctionLocalState> InitBoundedPathState(ExpressionState &, const BoundFunctionExpression &,
                                                    FunctionData *) {
	return make_uniq<BoundedSearchLocalState>(true);
}

unique_ptr<FunctionLocalState> InitBoundedLengthState(ExpressionState &, const BoundFunctionExpression &,
                                                      FunctionData *) {
	return make_uniq<BoundedSearchLocalState>(false);
}

struct BoundedRow {
	idx_t row;
	int64_t src;
	int64_t dst;
	int64_t lower;
	int64_t upper;
};

struct BoundedInput {
	ClientContext &context;
	shared_ptr<DuckPGQState> duckpgq_state;
	int32_t csr_id;
	int64_t v_size;
	const int64_t *v;
	const vector<int64_t> &e;
	const vector<int64_t> &edge_ids;
	//! The rows with a valid input; the result of every other row is set to NULL.
	vector<BoundedRow> rows;
	//! Shared by all searches of the call, so that the work of short searches adds up to a check.
	InterruptChecker interrupt;
};

BoundedInput ReadBoundedInput(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<IterativeLengthFunctionData>();
	auto duckpgq_state = GetDuckPGQState(info.context);

	auto &csr = duckpgq_state->GetCompleteCSR(info.csr_id, "bounded path search");
	int64_t v_size = args.data[1].GetValue(0).GetValue<int64_t>();
	BoundedInput input {state.GetContext(),
	                    duckpgq_state,
	                    info.csr_id,
	                    v_size,
	                    csr.Offsets(),
	                    csr.e,
	                    csr.edge_ids,
	                    {},
	                    InterruptChecker(state.GetContext())};

	auto src_values = args.data[2].Values<int64_t>();
	auto dst_values = args.data[3].Values<int64_t>();
	auto lower_values = args.data[4].Values<int64_t>();
	auto upper_values = args.data[5].Values<int64_t>();
	for (idx_t i = 0; i < args.size(); i++) {
		auto src_entry = src_values[i];
		auto dst_entry = dst_values[i];
		auto lower_entry = lower_values[i];
		auto upper_entry = upper_values[i];
		if (!src_entry.IsValid() || !dst_entry.IsValid() || !lower_entry.IsValid() || !upper_entry.IsValid()) {
			FlatVector::SetNull(result, i, true);
			continue;
		}
		auto src = src_entry.GetValue();
		auto dst = dst_entry.GetValue();
		auto lower = MaxValue<int64_t>(lower_entry.GetValue(), 0);
		auto upper = upper_entry.GetValue();
		if (!IsCSRVertex(src, v_size) || !IsCSRVertex(dst, v_size) || upper < lower) {
			FlatVector::SetNull(result, i, true);
			continue;
		}
		input.rows.push_back(BoundedRow {i, src, dst, lower, upper});
	}
	return input;
}

//! Sorts the rows so that rows sharing a source and bounds are adjacent, with the group of the kept search first.
void SortBoundedRows(vector<BoundedRow> &rows, const BoundedSearch &search, int64_t v_size) {
	auto kept = [&](const BoundedRow &r) {
		return search.has_search && search.v_size == v_size && r.src == search.src && r.lower == search.lower &&
		       r.upper == search.upper;
	};
	std::stable_sort(rows.begin(), rows.end(), [&](const BoundedRow &a, const BoundedRow &b) {
		auto a_kept = kept(a);
		auto b_kept = kept(b);
		if (a_kept != b_kept) {
			return a_kept;
		}
		if (a.lower != b.lower) {
			return a.lower < b.lower;
		}
		if (a.upper != b.upper) {
			return a.upper < b.upper;
		}
		return a.src < b.src;
	});
}

//! Multi-source version of BoundedSearch for iterativelengthbounded: up to LANE_LIMIT distinct sources with the same
//! bounds, one bitset lane each. Writes the length of every row in rows[begin, end) or sets it to NULL.
void BoundedLengthLanes(BoundedInput &input, BoundedSearchLocalState &state, idx_t begin, idx_t end,
                        const vector<idx_t> &row_lane, VectorScatterWriter<int64_t> &result_writer) {
	auto &rows = input.rows;
	auto v_size = input.v_size;
	auto *v = input.v;
	auto &e = input.e;
	auto &visit = state.visit;
	auto &next = state.next;
	auto &seen = state.seen;
	if (visit.size() != NumericCast<idx_t>(v_size)) {
		visit = {};
		next = {};
		seen = {};
		state.lane_memory = DuckPGQMemoryReservation(input.context);
		state.lane_memory.Reserve<std::bitset<LANE_LIMIT>>(3 * v_size);
		visit.assign(NumericCast<idx_t>(v_size), 0);
		next.assign(NumericCast<idx_t>(v_size), 0);
		seen.assign(NumericCast<idx_t>(v_size), 0);
	}
	auto lower = rows[begin].lower;
	auto upper = rows[begin].upper;

	for (int64_t n = 0; n < v_size; n++) {
		visit[n] = 0;
	}
	for (idx_t i = begin; i < end; i++) {
		visit[rows[i].src][row_lane[i - begin]] = true;
	}

	auto expand = [&]() {
		bool any = false;
		for (int64_t n = 0; n < v_size; n++) {
			next[n] = 0;
		}
		for (int64_t u = 0; u < v_size; u++) {
			if (visit[u].none()) {
				continue;
			}
			any = true;
			for (auto pos = v[u]; pos < v[u + 1]; pos++) {
				next[e[pos]] |= visit[u];
			}
		}
		std::swap(visit, next);
		return any;
	};

	// Exact-length phase: no pruning, visit holds F_level per lane.
	auto &interrupt = input.interrupt;
	bool reached_lower = true;
	for (int64_t level = 1; level <= lower; level++) {
		interrupt.Step(NumericCast<idx_t>(v_size));
		if (!expand()) {
			reached_lower = false;
			break;
		}
	}

	vector<idx_t> unresolved;
	if (reached_lower) {
		for (int64_t n = 0; n < v_size; n++) {
			seen[n] = visit[n];
		}
		for (idx_t i = begin; i < end; i++) {
			if (seen[rows[i].dst][row_lane[i - begin]]) {
				result_writer[rows[i].row] = lower;
			} else {
				unresolved.push_back(i);
			}
		}
		// BFS phase from F_lower.
		for (int64_t extra = 1; extra <= upper - lower && !unresolved.empty(); extra++) {
			interrupt.Step(NumericCast<idx_t>(v_size));
			expand();
			bool change = false;
			for (int64_t n = 0; n < v_size; n++) {
				visit[n] &= ~seen[n];
				seen[n] |= visit[n];
				change |= visit[n].any();
			}
			if (!change) {
				break;
			}
			idx_t kept = 0;
			for (auto i : unresolved) {
				if (visit[rows[i].dst][row_lane[i - begin]]) {
					result_writer[rows[i].row] = lower + extra;
				} else {
					unresolved[kept++] = i;
				}
			}
			unresolved.resize(kept);
		}
	} else {
		for (idx_t i = begin; i < end; i++) {
			unresolved.push_back(i);
		}
	}
	for (auto i : unresolved) {
		result_writer.SetInvalid(rows[i].row);
	}
}

} // namespace

static void ShortestPathBoundedFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto input = ReadBoundedInput(args, state, result);
	auto &search = ExecuteFunctionState::GetFunctionState(state)->Cast<BoundedSearchLocalState>().search;
	SortBoundedRows(input.rows, search, input.v_size);

	auto result_writer = FlatVector::ScatterWriter<list_entry_t>(result);
	vector<int64_t> output_vector;
	uint64_t total_len = 0;
	for (auto &row : input.rows) {
		// Run returns at once while the source and bounds are those of the previous row.
		search.Run(input.context, input.interrupt, input.v_size, input.v, input.e, input.edge_ids, row.src, row.lower,
		           row.upper);
		if (!search.Reconstruct(row.dst, input.e, input.edge_ids, output_vector)) {
			result_writer.SetInvalid(row.row);
			continue;
		}
		auto output = make_uniq<Vector>(LogicalType::LIST(LogicalType::BIGINT));
		for (auto val : output_vector) {
			ListVector::PushBack(*output, Value::BIGINT(val));
		}
		auto &entry = result_writer[row.row];
		entry.offset = total_len;
		entry.length = ListVector::GetListSize(*output);
		ListVector::Append(result, ListVector::GetChild(*output), ListVector::GetListSize(*output));
		total_len += entry.length;
	}
	input.duckpgq_state->csr_to_delete.insert(input.csr_id);
}

static void IterativeLengthBoundedFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto input = ReadBoundedInput(args, state, result);
	auto &local_state = ExecuteFunctionState::GetFunctionState(state)->Cast<BoundedSearchLocalState>();
	auto &search = local_state.search;
	SortBoundedRows(input.rows, search, input.v_size);

	auto result_writer = FlatVector::ScatterWriter<int64_t>(result);
	auto &rows = input.rows;
	vector<idx_t> row_lane;
	idx_t begin = 0;
	while (begin < rows.size()) {
		// Take the rows with the bounds of rows[begin], up to LANE_LIMIT distinct sources.
		idx_t end = begin;
		idx_t lanes = 0;
		row_lane.clear();
		while (end < rows.size() && rows[end].lower == rows[begin].lower && rows[end].upper == rows[begin].upper) {
			if (lanes == 0 || rows[end].src != rows[end - 1].src) {
				if (lanes == LANE_LIMIT) {
					break;
				}
				lanes++;
			}
			row_lane.push_back(lanes - 1);
			end++;
		}
		if (lanes == 1) {
			// A single source: the single-source search is cheaper, and is kept for the next chunk.
			for (idx_t i = begin; i < end; i++) {
				auto &row = rows[i];
				search.Run(input.context, input.interrupt, input.v_size, input.v, input.e, input.edge_ids, row.src,
				           row.lower, row.upper);
				auto length = search.Length(row.dst);
				if (length < 0) {
					result_writer.SetInvalid(row.row);
				} else {
					result_writer[row.row] = length;
				}
			}
		} else {
			BoundedLengthLanes(input, local_state, begin, end, row_lane, result_writer);
		}
		begin = end;
	}
	input.duckpgq_state->csr_to_delete.insert(input.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterShortestPathScalarFunction(ExtensionLoader &loader) {
	ScalarFunction shortest_path(
	    "shortestpath", {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	    LogicalType::LIST(LogicalType::BIGINT), ShortestPathFunction, IterativeLengthFunctionData::IterativeLengthBind);
	ScalarFunction shortest_path_bounded("shortestpathbounded",
	                                     {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT,
	                                      LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	                                     LogicalType::LIST(LogicalType::BIGINT), ShortestPathBoundedFunction,
	                                     IterativeLengthFunctionData::IterativeLengthBind, nullptr,
	                                     InitBoundedPathState);
	ScalarFunction length_bounded("iterativelengthbounded",
	                              {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT,
	                               LogicalType::BIGINT, LogicalType::BIGINT},
	                              LogicalType::BIGINT, IterativeLengthBoundedFunction,
	                              IterativeLengthFunctionData::IterativeLengthBind, nullptr, InitBoundedLengthState);
	// A CSR id that is not a CSR of the query, or buffers over the memory limit, are reported as an error.
	shortest_path.SetFallible();
	shortest_path_bounded.SetFallible();
	length_bounded.SetFallible();
	loader.RegisterFunction(shortest_path);
	loader.RegisterFunction(shortest_path_bounded);
	loader.RegisterFunction(length_bounded);
}

} // namespace duckdb
