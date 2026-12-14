#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/leiden_function_data.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

#include <algorithm>
#include <cmath>
#include <numeric>

namespace duckdb {

// Leiden community detection (Traag, Waltman and van Eck, "From Louvain to Leiden: guaranteeing well-connected
// communities", Scientific Reports 9, 2019), optimising modularity with a resolution parameter on the undirected,
// unweighted graph of the CSR.
//
// Each level runs the three phases of the paper: fast local moving of vertices, refinement of the resulting
// partition, and aggregation of the graph on the refined partition, where the aggregated vertices start in the
// community of the unrefined partition. The levels end when local moving leaves every vertex in its own community.
//
// The paper picks the community a vertex joins during refinement at random. Here the vertex joins the
// well-connected subcommunity with the largest positive gain (the paper's choice in the limit of randomness 0).
// Vertices are visited in rowid order, the neighbour lists of the input graph are sorted (the order of the CSR
// depends on the threads that built it), and an aggregated graph lists the neighbours of a vertex in an order that
// follows from the graph below it, so the result is deterministic for a given graph.
//
// The arrays are unsafe_vectors: the indexes into them are vertex and community ids of the graph, and the bounds
// checks of vector cost a large part of the time of the inner loops. Vertex and community ids have the type ID,
// uint32_t when the graph has fewer than 2^32 vertices, which halves the memory the inner loops read.
//
// Every array is counted against memory_limit before it is allocated: an array that lives through the levels by the
// reservation of its owner (a LeidenGraph, or RunLeiden), the arrays of a phase by a reservation of that phase. Lists
// that grow (the touched communities, the free community ids) are given their largest possible capacity up front.
namespace {

//! Calls InterruptCheck every CHECK_INTERVAL steps of a loop, so that the query can be cancelled and
//! max_execution_time holds without a check on every step of an inner loop
class LoopInterruptCheck {
public:
	explicit LoopInterruptCheck(ClientContext &context) : context(context) {
	}

public:
	void Step() {
		if (++steps == CHECK_INTERVAL) {
			steps = 0;
			context.InterruptCheck();
		}
	}

private:
	static constexpr idx_t CHECK_INTERVAL = 1024;
	ClientContext &context;
	idx_t steps = 0;
};

template <class ID>
struct LeidenGraph {
	explicit LeidenGraph(ClientContext &context) : memory(context) {
	}

	//! The memory of the arrays below
	DuckPGQMemoryReservation memory;
	idx_t vertex_count = 0;
	unsafe_vector<idx_t> offsets;
	unsafe_vector<ID> neighbours;
	//! The weight of every edge, empty when every edge has weight 1 (the input graph)
	unsafe_vector<double> weights;
	//! The sum of the weights of the edges of a vertex, self loops included
	unsafe_vector<double> degree;

	double Weight(idx_t i) const {
		return weights.empty() ? 1.0 : weights[i];
	}
	//! Sizes offsets and degree for count vertices
	void AllocateVertices(idx_t count) {
		memory.Reserve((count + 1) * sizeof(idx_t) + count * sizeof(double));
		vertex_count = count;
		offsets.assign(count + 1, 0);
		degree.assign(count, 0);
	}
	//! Sizes neighbours, and weights if the edges are weighted, for count edges
	void AllocateEdges(idx_t count, bool weighted) {
		memory.Reserve(count * (sizeof(ID) + (weighted ? sizeof(double) : 0)));
		neighbours.resize(count);
		if (weighted) {
			weights.resize(count);
		}
	}
	//! The largest number of neighbours of a vertex, a bound on the communities its neighbours are in
	idx_t MaxDegree() const {
		idx_t result = 0;
		for (idx_t v = 0; v < vertex_count; v++) {
			result = MaxValue(result, offsets[v + 1] - offsets[v]);
		}
		return result;
	}
};

//! Whether a gain is larger than the best gain so far, by more than rounding error
static bool IsLargerGain(double gain, double best_gain) {
	// Most candidates are not better at all; they need no tolerance
	if (!(gain > best_gain)) {
		return false;
	}
	double tolerance = 1e-12 * std::max(1.0, std::max(std::fabs(gain), std::fabs(best_gain)));
	return gain > best_gain + tolerance;
}

//! Moves vertices between the communities of the partition while that increases the quality (the queue-based local
//! moving of the paper).
template <class ID>
static void MoveVerticesFast(ClientContext &context, const LeidenGraph<ID> &graph, unsafe_vector<ID> &community,
                             double scale) {
	auto n = graph.vertex_count;
	auto max_degree = graph.MaxDegree();
	DuckPGQMemoryReservation memory(context);
	// community_degree and link; community_size, empty_communities and queue; queued; touched
	memory.Reserve(n * (2 * sizeof(double) + 3 * sizeof(ID) + sizeof(uint8_t)) + max_degree * sizeof(ID));

	unsafe_vector<double> community_degree(n, 0);
	unsafe_vector<ID> community_size(n, 0);
	for (idx_t v = 0; v < n; v++) {
		community_degree[community[v]] += graph.degree[v];
		community_size[community[v]]++;
	}
	// The ids of the empty communities, each at most once. Pushed in reverse so the smallest is taken first.
	unsafe_vector<ID> empty_communities;
	empty_communities.reserve(n);
	for (idx_t c = n; c > 0; c--) {
		if (community_size[c - 1] == 0) {
			empty_communities.push_back(ID(c - 1));
		}
	}

	// A vertex is in the queue at most once, so a ring buffer of n slots holds it
	unsafe_vector<ID> queue(n);
	idx_t queue_head = 0;
	idx_t queue_length = n;
	for (idx_t v = 0; v < n; v++) {
		queue[v] = ID(v);
	}
	unsafe_vector<uint8_t> queued(n, 1);
	unsafe_vector<double> link(n, 0);
	unsafe_vector<ID> touched;
	touched.reserve(max_degree);

	LoopInterruptCheck interrupt_check(context);
	while (queue_length > 0) {
		interrupt_check.Step();
		auto v = queue[queue_head];
		queue_head = queue_head + 1 == n ? 0 : queue_head + 1;
		queue_length--;
		queued[v] = 0;

		auto old_community = community[v];
		auto begin = graph.offsets[v];
		auto end = graph.offsets[v + 1];
		auto *vertex_neighbours = graph.neighbours.data() + begin;
		auto degree = end - begin;
		touched.clear();
		for (idx_t k = 0; k < degree; k++) {
			if (vertex_neighbours[k] == v) {
				continue;
			}
			auto c = community[vertex_neighbours[k]];
			if (link[c] == 0) {
				touched.push_back(c);
			}
			link[c] += graph.Weight(begin + k);
		}

		auto vertex_degree = graph.degree[v];
		community_degree[old_community] -= vertex_degree;
		community_size[old_community]--;

		auto best_community = old_community;
		double best_gain = link[old_community] - vertex_degree * community_degree[old_community] * scale;
		for (auto c : touched) {
			double gain = link[c] - vertex_degree * community_degree[c] * scale;
			if (IsLargerGain(gain, best_gain)) {
				best_community = c;
				best_gain = gain;
			}
		}
		// Moving to an empty community has gain 0
		if (IsLargerGain(0, best_gain)) {
			if (community_size[old_community] == 0) {
				best_community = old_community;
			} else {
				best_community = empty_communities.back();
				empty_communities.pop_back();
				D_ASSERT(community_size[best_community] == 0);
			}
		}

		community[v] = best_community;
		community_degree[best_community] += vertex_degree;
		community_size[best_community]++;
		if (best_community != old_community) {
			if (community_size[old_community] == 0) {
				empty_communities.push_back(old_community);
			}
			for (idx_t k = 0; k < degree; k++) {
				auto u = vertex_neighbours[k];
				if (u != v && community[u] != best_community && !queued[u]) {
					auto tail = queue_head + queue_length;
					queue[tail >= n ? tail - n : tail] = u;
					queue_length++;
					queued[u] = 1;
				}
			}
		}
		for (auto c : touched) {
			link[c] = 0;
		}
	}
}

//! Splits every community of the partition into well-connected subcommunities, starting from singletons and merging
//! a singleton only into a subcommunity of its own community. The returned partition is counted in result_memory.
template <class ID>
static unsafe_vector<ID> RefinePartition(ClientContext &context, const LeidenGraph<ID> &graph,
                                         const unsafe_vector<ID> &community, double scale,
                                         DuckPGQMemoryReservation &result_memory) {
	auto n = graph.vertex_count;
	auto max_degree = graph.MaxDegree();
	result_memory.Reserve(n * sizeof(ID));
	DuckPGQMemoryReservation memory(context);
	// community_degree, refined_degree, refined_external and link; refined_size; touched
	memory.Reserve(n * (4 * sizeof(double) + sizeof(ID)) + max_degree * sizeof(ID));

	unsafe_vector<double> community_degree(n, 0);
	for (idx_t v = 0; v < n; v++) {
		community_degree[community[v]] += graph.degree[v];
	}

	unsafe_vector<ID> refined(n);
	std::iota(refined.begin(), refined.end(), ID(0));
	unsafe_vector<ID> refined_size(n, 1);
	unsafe_vector<double> refined_degree = graph.degree;
	// The weight of the edges between a subcommunity and the rest of its community
	unsafe_vector<double> refined_external(n, 0);
	LoopInterruptCheck interrupt_check(context);
	for (idx_t v = 0; v < n; v++) {
		interrupt_check.Step();
		double external = 0;
		for (idx_t i = graph.offsets[v]; i < graph.offsets[v + 1]; i++) {
			auto u = graph.neighbours[i];
			if (u != v && community[u] == community[v]) {
				external += graph.Weight(i);
			}
		}
		refined_external[v] = external;
	}

	unsafe_vector<double> link(n, 0);
	unsafe_vector<ID> touched;
	touched.reserve(max_degree);
	for (idx_t v = 0; v < n; v++) {
		interrupt_check.Step();
		// Only a vertex that is still a singleton moves
		if (refined_size[v] != 1) {
			continue;
		}
		auto c = community[v];
		double vertex_external = refined_external[v];
		if (vertex_external < graph.degree[v] * (community_degree[c] - graph.degree[v]) * scale) {
			continue; // not well connected to its community
		}
		touched.clear();
		for (idx_t i = graph.offsets[v]; i < graph.offsets[v + 1]; i++) {
			auto u = graph.neighbours[i];
			if (u == v || community[u] != c) {
				continue;
			}
			auto r = refined[u];
			if (link[r] == 0) {
				touched.push_back(r);
			}
			link[r] += graph.Weight(i);
		}

		bool found = false;
		ID best = 0;
		double best_gain = 0;
		for (auto r : touched) {
			if (refined_external[r] < refined_degree[r] * (community_degree[c] - refined_degree[r]) * scale) {
				continue; // the subcommunity is not well connected to its community
			}
			double gain = link[r] - graph.degree[v] * refined_degree[r] * scale;
			if (IsLargerGain(gain, best_gain)) {
				found = true;
				best = r;
				best_gain = gain;
			}
		}
		if (found) {
			refined_size[v] = 0;
			refined[v] = best;
			refined_size[best]++;
			refined_degree[best] += graph.degree[v];
			refined_external[best] += vertex_external - 2 * link[best];
		}
		for (auto r : touched) {
			link[r] = 0;
		}
	}
	return refined;
}

//! Numbers the count values of a partition 0, 1, ... in order of first occurrence and writes the numbers to out, which
//! may be the partition itself
template <class ID, class OUT>
static idx_t RenumberDensely(ClientContext &context, const ID *partition, idx_t count, idx_t id_count, OUT *out) {
	DuckPGQMemoryReservation memory(context);
	memory.Reserve(id_count * sizeof(ID));
	unsafe_vector<ID> new_id(id_count, NumericLimits<ID>::Maximum());
	idx_t next = 0;
	for (idx_t i = 0; i < count; i++) {
		auto id = partition[i];
		if (new_id[id] == NumericLimits<ID>::Maximum()) {
			new_id[id] = ID(next++);
		}
		out[i] = OUT(new_id[id]);
	}
	return next;
}

template <class ID>
static idx_t RenumberDensely(ClientContext &context, unsafe_vector<ID> &partition, idx_t id_count) {
	return RenumberDensely(context, partition.data(), partition.size(), id_count, partition.data());
}

//! Builds the graph with a vertex per value of the (densely numbered) partition. The neighbours of an aggregate are
//! listed in the order they are first reached from its members in vertex order; sorting them costs time and does not
//! make the result more deterministic.
template <class ID>
static LeidenGraph<ID> Aggregate(ClientContext &context, const LeidenGraph<ID> &graph,
                                 const unsafe_vector<ID> &partition, idx_t aggregate_count) {
	auto n = graph.vertex_count;
	// An aggregate has at most one edge per edge of the graph, so buffers of that size hold the edges until their
	// number is known and the result is allocated to fit
	auto edge_bound = graph.neighbours.size();
	DuckPGQMemoryReservation memory(context);
	// member_offsets and next_slot; link; touched; members; the edge buffers
	memory.Reserve(2 * (aggregate_count + 1) * sizeof(idx_t) + aggregate_count * (sizeof(double) + sizeof(ID)) +
	               n * sizeof(ID) + edge_bound * (sizeof(ID) + sizeof(double)));

	LeidenGraph<ID> result(context);
	result.AllocateVertices(aggregate_count);

	// The vertices of every aggregate, by counting sort
	unsafe_vector<idx_t> member_offsets(aggregate_count + 1, 0);
	for (idx_t v = 0; v < n; v++) {
		member_offsets[partition[v] + 1]++;
		result.degree[partition[v]] += graph.degree[v];
	}
	for (idx_t a = 0; a < aggregate_count; a++) {
		member_offsets[a + 1] += member_offsets[a];
	}
	unsafe_vector<ID> members(n);
	unsafe_vector<idx_t> next_slot = member_offsets;
	for (idx_t v = 0; v < n; v++) {
		members[next_slot[partition[v]]++] = ID(v);
	}

	unsafe_vector<ID> neighbour_buffer(edge_bound);
	unsafe_vector<double> weight_buffer(edge_bound);
	idx_t edge_count = 0;
	unsafe_vector<double> link(aggregate_count, 0);
	unsafe_vector<ID> touched;
	touched.reserve(aggregate_count);
	LoopInterruptCheck interrupt_check(context);
	for (idx_t a = 0; a < aggregate_count; a++) {
		touched.clear();
		for (idx_t m = member_offsets[a]; m < member_offsets[a + 1]; m++) {
			interrupt_check.Step();
			auto v = members[m];
			for (idx_t i = graph.offsets[v]; i < graph.offsets[v + 1]; i++) {
				auto b = partition[graph.neighbours[i]];
				if (link[b] == 0) {
					touched.push_back(b);
				}
				link[b] += graph.Weight(i);
			}
		}
		for (auto b : touched) {
			neighbour_buffer[edge_count] = b;
			weight_buffer[edge_count] = link[b];
			edge_count++;
			link[b] = 0;
		}
		result.offsets[a + 1] = edge_count;
	}

	result.AllocateEdges(edge_count, true);
	std::copy_n(neighbour_buffer.begin(), edge_count, result.neighbours.begin());
	std::copy_n(weight_buffer.begin(), edge_count, result.weights.begin());
	return result;
}

//! Copies the CSR into a graph whose neighbour lists are sorted
template <class ID>
static LeidenGraph<ID> ReadGraph(ClientContext &context, const int64_t *v, const vector<int64_t> &e,
                                 idx_t vertex_count) {
	LeidenGraph<ID> graph(context);
	graph.AllocateVertices(vertex_count);
	graph.AllocateEdges(NumericCast<idx_t>(v[vertex_count]), false);
	LoopInterruptCheck interrupt_check(context);
	for (idx_t i = 0; i < vertex_count; i++) {
		interrupt_check.Step();
		auto begin = NumericCast<idx_t>(v[i]);
		auto end = NumericCast<idx_t>(v[i + 1]);
		for (idx_t j = begin; j < end; j++) {
			graph.neighbours[j] = ID(e[j]);
		}
		std::sort(graph.neighbours.begin() + NumericCast<int64_t>(begin),
		          graph.neighbours.begin() + NumericCast<int64_t>(end));
		graph.degree[i] = static_cast<double>(end - begin);
		graph.offsets[i + 1] = end;
	}
	return graph;
}

//! Writes the community of every vertex to result, which has vertex_count elements
template <class ID>
static void RunLeiden(ClientContext &context, const int64_t *v, const vector<int64_t> &e, idx_t vertex_count,
                      double resolution, vector<int64_t> &result) {
	auto graph = ReadGraph<ID>(context, v, e, vertex_count);
	auto total_weight = static_cast<double>(graph.neighbours.size());

	// The memory of community, which shrinks with the graph, and of membership
	DuckPGQMemoryReservation community_memory(context);
	DuckPGQMemoryReservation membership_memory(context);
	community_memory.Reserve(vertex_count * sizeof(ID));
	membership_memory.Reserve(vertex_count * sizeof(ID));
	unsafe_vector<ID> community(vertex_count);
	std::iota(community.begin(), community.end(), ID(0));
	// The vertex of the current graph that contains each vertex of the input graph
	unsafe_vector<ID> membership(vertex_count);
	std::iota(membership.begin(), membership.end(), ID(0));

	if (total_weight > 0) {
		double scale = resolution / total_weight;
		while (true) {
			context.InterruptCheck();
			MoveVerticesFast(context, graph, community, scale);
			// The arrays of this level: partition, refined and aggregate_community
			DuckPGQMemoryReservation level_memory(context);
			level_memory.Reserve(graph.vertex_count * sizeof(ID));
			unsafe_vector<ID> partition = community;
			if (RenumberDensely(context, partition, graph.vertex_count) == graph.vertex_count) {
				break; // every vertex is a community of its own
			}
			auto refined = RefinePartition(context, graph, community, scale, level_memory);
			auto aggregate_count = RenumberDensely(context, refined, graph.vertex_count);
			if (aggregate_count == graph.vertex_count) {
				break; // the refinement merged nothing, aggregating would not change the graph
			}
			level_memory.Reserve(aggregate_count * sizeof(ID));
			unsafe_vector<ID> aggregate_community(aggregate_count);
			for (idx_t u = 0; u < graph.vertex_count; u++) {
				aggregate_community[refined[u]] = community[u];
			}
			RenumberDensely(context, aggregate_community, graph.vertex_count);
			for (auto &m : membership) {
				m = refined[m];
			}
			graph = Aggregate(context, graph, refined, aggregate_count);
			community = std::move(aggregate_community);
			community_memory.Resize(aggregate_count * sizeof(ID));
		}
	}

	for (auto &m : membership) {
		m = community[m];
	}
	RenumberDensely(context, membership.data(), vertex_count, graph.vertex_count, result.data());
}

static void RunLeiden(ClientContext &context, const int64_t *v, const vector<int64_t> &e, idx_t vertex_count,
                      double resolution, vector<int64_t> &result) {
	D_ASSERT(result.size() == vertex_count);
	// The largest id is reserved for "no id" in RenumberDensely
	if (vertex_count < NumericLimits<uint32_t>::Maximum()) {
		RunLeiden<uint32_t>(context, v, e, vertex_count, resolution, result);
	} else {
		RunLeiden<idx_t>(context, v, e, vertex_count, resolution, result);
	}
}

} // namespace

static void LeidenFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<LeidenFunctionData>();
	auto duckpgq_state = GetDuckPGQState(info.context);

	{
		std::lock_guard<std::mutex> guard(info.state_lock);
		if (!info.computed) {
			auto csr_entry = duckpgq_state->csr_list.find(info.csr_id);
			if (csr_entry == duckpgq_state->csr_list.end()) {
				throw ConstraintException("CSR not found. Is the graph populated?");
			}
			auto &csr = *csr_entry->second;
			if (!(csr.initialized_v && csr.initialized_e)) {
				throw ConstraintException("Need to initialize CSR before running leiden.");
			}
			auto *v = reinterpret_cast<int64_t *>(csr.v);
			auto vertex_count = NumericCast<idx_t>(csr.vsize - 2);
			info.community_memory = DuckPGQMemoryReservation(info.context);
			info.community_memory.Reserve(vertex_count * sizeof(int64_t));
			info.community.resize(vertex_count);
			RunLeiden(info.context, v, csr.e, vertex_count, info.resolution, info.community);
			info.computed = true;
		}
	}

	LookUpVertexValues(args.data[1], args.size(), info.community, result);
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterLeidenScalarFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(ScalarFunction("leiden", {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::DOUBLE},
	                                       LogicalType::BIGINT, LeidenFunction, LeidenFunctionData::LeidenBind));
}

} // namespace duckdb
