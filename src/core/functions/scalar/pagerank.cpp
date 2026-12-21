#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/pagerank_function_data.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/csr_vertex_values.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

static constexpr double PAGERANK_DAMPING_FACTOR = 0.85;
//! The iteration stops when no rank changes by this much or more
static constexpr double PAGERANK_CONVERGENCE_THRESHOLD = 1e-6;

//! Writes the PageRank of every vertex to rank, which has vertex_count elements, by power iteration until it converges.
//! The random walk restarts at restart_source when it is given (personalized PageRank), and otherwise at any vertex
//! with equal probability. The rank of a vertex without outgoing edges goes to where the walk restarts.
static void ComputePageRank(ClientContext &context, const int64_t *v, const vector<int64_t> &e, idx_t vertex_count,
                            optional_idx restart_source, vector<double> &rank) {
	D_ASSERT(rank.size() == vertex_count);
	if (vertex_count == 0) {
		return;
	}
	// The part of [mass] that restarts at vertex i
	auto restart_share = [&](idx_t i, double mass) {
		if (!restart_source.IsValid()) {
			return mass / static_cast<double>(vertex_count);
		}
		return i == restart_source.GetIndex() ? mass : 0.0;
	};
	for (idx_t i = 0; i < vertex_count; i++) {
		rank[i] = restart_share(i, 1.0);
	}
	DuckPGQMemoryReservation memory(context);
	memory.Reserve(vertex_count * sizeof(double));
	vector<double> next_rank(vertex_count);

	InterruptChecker interrupt(context);
	double max_delta;
	do {
		interrupt.Step(vertex_count + e.size());
		std::fill(next_rank.begin(), next_rank.end(), 0.0);
		double dangling_rank = 0.0;
		for (idx_t i = 0; i < vertex_count; i++) {
			auto start_edge = v[i];
			auto end_edge = v[i + 1];
			if (end_edge == start_edge) {
				dangling_rank += rank[i];
				continue;
			}
			double contribution = rank[i] / static_cast<double>(end_edge - start_edge);
			for (auto j = start_edge; j < end_edge; j++) {
				next_rank[NumericCast<idx_t>(e[NumericCast<idx_t>(j)])] += contribution;
			}
		}

		max_delta = 0.0;
		for (idx_t i = 0; i < vertex_count; i++) {
			next_rank[i] = restart_share(i, 1 - PAGERANK_DAMPING_FACTOR) +
			               PAGERANK_DAMPING_FACTOR * (next_rank[i] + restart_share(i, dangling_rank));
			max_delta = MaxValue(max_delta, std::abs(next_rank[i] - rank[i]));
		}
		rank.swap(next_rank);
	} while (max_delta >= PAGERANK_CONVERGENCE_THRESHOLD);
}

static void PageRankFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<PageRankFunctionData>();
	auto &context = state.GetContext();

	// Computed once per query, under the lock of its slot, so every thread reads the converged ranks
	auto &rank = ComputeCSRVertexValues<double>(
	    context, info.csr_id, "pagerank",
	    [&](const int64_t *v, const vector<int64_t> &e, idx_t vertex_count, vector<double> &values) {
		    ComputePageRank(context, v, e, vertex_count, optional_idx(), values);
	    });
	// An id outside the graph has no rank
	LookUpVertexValues(args.data[1], args.size(), rank, result);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterPageRankScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("pagerank", {LogicalType::INTEGER, LogicalType::BIGINT}, LogicalType::DOUBLE,
	                        PageRankFunction, PageRankFunctionData::PageRankBind);
	// A CSR id that is not a CSR of the query is reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
