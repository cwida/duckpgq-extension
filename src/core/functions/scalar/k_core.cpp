#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/k_core_function_data.hpp"
#include "duckpgq/core/utils/csr_vertex_values.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq/core/utils/interrupt_checker.hpp"

#include <duckpgq/core/functions/scalar.hpp>

namespace duckdb {

// Core number of every vertex of an undirected CSR, by the bucket algorithm of Batagelj and Zaversnik
// (O(n + m)): vertices are processed in order of their remaining degree, and processing a vertex lowers the
// remaining degree of each neighbour that still has a higher one. The degree a vertex has when it is processed is its
// core number. A self-loop is not a neighbour. The undirected CSR holds each neighbour of a vertex once, so parallel
// edges and the two directions of a pair are already merged. deg has vertex_count elements and ends up holding the
// core numbers.
static void ComputeCoreNumbers(ClientContext &context, const int64_t *v, const vector<int64_t> &e, idx_t vertex_count,
                               vector<int64_t> &deg) {
	D_ASSERT(deg.size() == vertex_count);
	const auto n = NumericCast<int64_t>(vertex_count);
	int64_t max_degree = 0;
	for (int64_t i = 0; i < n; i++) {
		int64_t d = 0;
		for (int64_t offset = v[i]; offset < v[i + 1]; offset++) {
			if (e[offset] != i) {
				d++;
			}
		}
		deg[i] = d;
		max_degree = MaxValue(max_degree, d);
	}

	// The bytes of bin, vert and pos, released when the decomposition ends.
	DuckPGQMemoryReservation work_memory(context);
	work_memory.Reserve<int64_t>(max_degree + 1 + 2 * n);
	// bin[d]: first position in `vert` of the vertices with remaining degree d.
	vector<int64_t> bin(max_degree + 1, 0);
	for (int64_t i = 0; i < n; i++) {
		bin[deg[i]]++;
	}
	int64_t start = 0;
	for (int64_t d = 0; d <= max_degree; d++) {
		int64_t count = bin[d];
		bin[d] = start;
		start += count;
	}
	vector<int64_t> vert(n);
	vector<int64_t> pos(n);
	for (int64_t i = 0; i < n; i++) {
		pos[i] = bin[deg[i]];
		vert[pos[i]] = i;
		bin[deg[i]]++;
	}
	for (int64_t d = max_degree; d > 0; d--) {
		bin[d] = bin[d - 1];
	}
	bin[0] = 0;

	InterruptChecker interrupt(context);
	for (int64_t i = 0; i < n; i++) {
		int64_t vertex = vert[i];
		interrupt.Step(1 + NumericCast<idx_t>(v[vertex + 1] - v[vertex]));
		for (int64_t offset = v[vertex]; offset < v[vertex + 1]; offset++) {
			int64_t u = e[offset];
			if (u == vertex || deg[u] <= deg[vertex]) {
				continue;
			}
			// Move u to the front of its bucket, then shrink that bucket by one so u lands in the one below.
			int64_t du = deg[u];
			int64_t pu = pos[u];
			int64_t pw = bin[du];
			int64_t w = vert[pw];
			if (u != w) {
				pos[u] = pw;
				vert[pu] = w;
				pos[w] = pu;
				vert[pw] = u;
			}
			bin[du]++;
			deg[u]--;
		}
	}
}

static void KCoreFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<KCoreFunctionData>();
	auto &context = state.GetContext();

	auto &core_numbers = ComputeCSRVertexValues<int64_t>(
	    context, info.csr_id, "k_core",
	    [&](const int64_t *v, const vector<int64_t> &e, idx_t vertex_count, vector<int64_t> &values) {
		    ComputeCoreNumbers(context, v, e, vertex_count, values);
	    });
	LookUpVertexValues(args.data[1], args.size(), core_numbers, result);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterKCoreScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("k_core", {LogicalType::INTEGER, LogicalType::BIGINT}, LogicalType::BIGINT, KCoreFunction,
	                        KCoreFunctionData::KCoreBind);
	// A CSR id that is not a CSR of the query is reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
