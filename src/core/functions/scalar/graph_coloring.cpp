#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/graph_coloring_function_data.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/csr_vertex_values.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

// Greedy vertex colouring of the undirected graph of the CSR in largest-first order (Welsh and Powell, 1967): the
// vertices are visited by decreasing degree, ties in rowid order, and each takes the smallest colour that none of its
// coloured neighbours has. Adjacent vertices get different colours, and a vertex of degree d gets a colour of at most
// d, so at most max degree + 1 colours are used. Self loops are ignored. The result does not depend on the order of
// the neighbour lists, so it is the same for every run and thread count.
//
// Every work array is counted against memory_limit before it is allocated. The work arrays are unsafe_vectors without
// bounds checks: every index into them is a vertex id of the CSR or a degree of at most max_degree, so it is in
// bounds by construction, and the checks sit in the innermost loops.

//! The number of neighbours of vertex u other than u itself
static idx_t Degree(const int64_t *v, const vector<int64_t> &e, idx_t u) {
	idx_t degree = 0;
	for (auto i = v[u]; i < v[u + 1]; i++) {
		if (NumericCast<idx_t>(e[NumericCast<idx_t>(i)]) != u) {
			degree++;
		}
	}
	return degree;
}

//! The vertices by decreasing degree, ties by increasing rowid, through a counting sort. Sets max_degree.
static unsafe_vector<idx_t> LargestFirstOrder(ClientContext &context, const int64_t *v, const vector<int64_t> &e,
                                              idx_t vertex_count, DuckPGQMemoryReservation &order_memory,
                                              idx_t &max_degree) {
	DuckPGQMemoryReservation memory(context);
	memory.Reserve(vertex_count * sizeof(idx_t));
	unsafe_vector<idx_t> degree(vertex_count);
	InterruptChecker interrupt(context);
	max_degree = 0;
	for (idx_t u = 0; u < vertex_count; u++) {
		interrupt.Step(1 + NumericCast<idx_t>(v[u + 1] - v[u]));
		degree[u] = Degree(v, e, u);
		max_degree = MaxValue(max_degree, degree[u]);
	}

	// The first position in the order of each degree, from the largest degree to the smallest
	memory.Reserve((max_degree + 1) * sizeof(idx_t));
	unsafe_vector<idx_t> position(max_degree + 1, 0);
	for (idx_t u = 0; u < vertex_count; u++) {
		position[max_degree - degree[u]]++;
	}
	idx_t start = 0;
	for (auto &p : position) {
		auto count = p;
		p = start;
		start += count;
	}

	order_memory.Reserve(vertex_count * sizeof(idx_t));
	unsafe_vector<idx_t> order(vertex_count);
	for (idx_t u = 0; u < vertex_count; u++) {
		order[position[max_degree - degree[u]]++] = u;
	}
	return order;
}

//! Writes the colour of every vertex to color, which has vertex_count elements
static void ColorGreedily(ClientContext &context, const int64_t *v, const vector<int64_t> &e, idx_t vertex_count,
                          vector<int64_t> &color) {
	D_ASSERT(color.size() == vertex_count);
	DuckPGQMemoryReservation memory(context);
	idx_t max_degree;
	auto order = LargestFirstOrder(context, v, e, vertex_count, memory, max_degree);

	// taken_by[c] == u while u is coloured and a neighbour of u has the colour c. A vertex of degree d has at most d
	// coloured neighbours, so its colour is at most d and max_degree + 1 entries suffice.
	memory.Reserve((max_degree + 1) * sizeof(idx_t));
	unsafe_vector<idx_t> taken_by(max_degree + 1, DConstants::INVALID_INDEX);
	std::fill(color.begin(), color.end(), -1);
	InterruptChecker interrupt(context);
	for (auto u : order) {
		interrupt.Step(1 + NumericCast<idx_t>(v[u + 1] - v[u]));
		for (auto i = v[u]; i < v[u + 1]; i++) {
			auto w = NumericCast<idx_t>(e[NumericCast<idx_t>(i)]);
			if (w != u && color[w] >= 0) {
				taken_by[NumericCast<idx_t>(color[w])] = u;
			}
		}
		idx_t c = 0;
		while (taken_by[c] == u) {
			c++;
		}
		color[u] = NumericCast<int64_t>(c);
	}
}

static void GraphColoringFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<GraphColoringFunctionData>();
	auto &context = state.GetContext();

	auto &color =
	    ComputeCSRVertexValues(context, info.csr_id, "graph_coloring",
	                           [&](const int64_t *v, const vector<int64_t> &e, idx_t vertex_count,
	                               vector<int64_t> &values) { ColorGreedily(context, v, e, vertex_count, values); });
	LookUpVertexValues(args.data[1], args.size(), color, result);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterGraphColoringScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("graph_coloring", {LogicalType::INTEGER, LogicalType::BIGINT}, LogicalType::BIGINT,
	                        GraphColoringFunction, GraphColoringFunctionData::GraphColoringBind);
	// A CSR id that is not a CSR of the query is reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
