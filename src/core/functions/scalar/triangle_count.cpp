#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/csr_id_function_data.hpp"
#include "duckpgq/core/utils/csr_vertex_values.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq/core/utils/interrupt_checker.hpp"

#include <duckpgq/core/functions/scalar.hpp>

namespace duckdb {

//! The marker of a vertex that is not a forward neighbour of the vertex being processed
static constexpr int64_t NOT_MARKED = -1;

//! Whether vertex a comes before vertex b in the order by degree, ties broken by rowid
static bool PrecedesInDegreeOrder(const vector<int64_t> &degree, int64_t a, int64_t b) {
	return degree[a] < degree[b] || (degree[a] == degree[b] && a < b);
}

// Number of triangles every vertex of an undirected CSR belongs to, by the forward algorithm: the edges are oriented
// from the lower to the higher vertex in the order by degree, and every triangle u < w < x is found once, from u, as a
// forward neighbour x of a forward neighbour w of u that is itself a forward neighbour of u. This takes
// O(m * sqrt(m)) time. A self-loop is not a neighbour; the undirected CSR holds each neighbour of a vertex once, so
// parallel edges and the two directions of a pair are already merged. counts has vertex_count elements.
static void ComputeTriangleCounts(ClientContext &context, const int64_t *v, const vector<int64_t> &e,
                                  idx_t vertex_count, vector<int64_t> &counts) {
	D_ASSERT(counts.size() == vertex_count);
	const auto n = NumericCast<int64_t>(vertex_count);

	// The bytes of degree, forward_offsets, forward and marker, released when the count ends.
	DuckPGQMemoryReservation work_memory(context);
	work_memory.Reserve<int64_t>(3 * n + 1);
	vector<int64_t> degree(n, 0);
	for (int64_t i = 0; i < n; i++) {
		for (int64_t offset = v[i]; offset < v[i + 1]; offset++) {
			degree[i] += e[offset] != i;
		}
	}

	// The forward adjacency: each edge once, at its lower end.
	vector<int64_t> forward_offsets(n + 1, 0);
	for (int64_t i = 0; i < n; i++) {
		int64_t forward_degree = 0;
		for (int64_t offset = v[i]; offset < v[i + 1]; offset++) {
			forward_degree += e[offset] != i && PrecedesInDegreeOrder(degree, i, e[offset]);
		}
		forward_offsets[i + 1] = forward_offsets[i] + forward_degree;
	}
	work_memory.Reserve<int64_t>(forward_offsets[n]);
	vector<int64_t> forward(forward_offsets[n]);
	for (int64_t i = 0; i < n; i++) {
		int64_t position = forward_offsets[i];
		for (int64_t offset = v[i]; offset < v[i + 1]; offset++) {
			if (e[offset] != i && PrecedesInDegreeOrder(degree, i, e[offset])) {
				forward[position++] = e[offset];
			}
		}
	}

	// marker[x] == u: x is a forward neighbour of u, the vertex being processed.
	vector<int64_t> marker(n, NOT_MARKED);
	InterruptChecker interrupt(context);
	for (int64_t u = 0; u < n; u++) {
		for (int64_t offset = forward_offsets[u]; offset < forward_offsets[u + 1]; offset++) {
			marker[forward[offset]] = u;
		}
		idx_t edges_read = 1;
		for (int64_t offset = forward_offsets[u]; offset < forward_offsets[u + 1]; offset++) {
			const int64_t w = forward[offset];
			edges_read += NumericCast<idx_t>(forward_offsets[w + 1] - forward_offsets[w]);
			for (int64_t offset2 = forward_offsets[w]; offset2 < forward_offsets[w + 1]; offset2++) {
				const int64_t x = forward[offset2];
				if (marker[x] == u) {
					counts[u]++;
					counts[w]++;
					counts[x]++;
				}
			}
		}
		interrupt.Step(edges_read);
	}
}

static void TriangleCountFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CSRIdFunctionData>();
	auto &context = state.GetContext();

	auto &triangle_counts = ComputeCSRVertexValues<int64_t>(
	    context, info.csr_id, "triangle_count",
	    [&](const int64_t *v, const vector<int64_t> &e, idx_t vertex_count, vector<int64_t> &values) {
		    ComputeTriangleCounts(context, v, e, vertex_count, values);
	    });
	LookUpVertexValues(args.data[1], args.size(), triangle_counts, result);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterTriangleCountScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("triangle_count", {LogicalType::INTEGER, LogicalType::BIGINT}, LogicalType::BIGINT,
	                        TriangleCountFunction, CSRIdFunctionData::Bind);
	// A CSR id that is not a CSR of the query is reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
