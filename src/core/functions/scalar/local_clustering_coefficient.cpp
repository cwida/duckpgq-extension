#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/local_clustering_coefficient_function_data.hpp"
#include "duckpgq/core/utils/duckpgq_bitmap.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include <duckpgq/core/utils/interrupt_checker.hpp>

#include <duckpgq/core/functions/scalar.hpp>

namespace duckdb {

//! Per-thread state: the bitmap of the neighbours of the current vertex, made once for the CSR's vertex count and
//! kept between chunks. Each vertex clears the bits it set, so that the work per vertex follows its degree.
struct LocalClusteringCoefficientLocalState : public FunctionLocalState {
	unique_ptr<DuckPGQBitmap> neighbors;
	idx_t neighbors_size = 0;

	DuckPGQBitmap &GetNeighbors(ClientContext &context, idx_t vertex_count) {
		if (!neighbors || neighbors_size != vertex_count) {
			neighbors.reset();
			neighbors = make_uniq<DuckPGQBitmap>(context, vertex_count);
			neighbors_size = vertex_count;
		}
		return *neighbors;
	}
};

static unique_ptr<FunctionLocalState>
InitLocalClusteringCoefficientState(ExpressionState &, const BoundFunctionExpression &, FunctionData *) {
	return make_uniq<LocalClusteringCoefficientLocalState>();
}

static void LocalClusteringCoefficientFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<LocalClusteringCoefficientFunctionData>();
	auto &context = state.GetContext();
	auto duckpgq_state = GetDuckPGQState(context);

	auto &csr = duckpgq_state->GetCompleteCSR(info.csr_id, "local clustering coefficient");
	int64_t *v = reinterpret_cast<int64_t *>(csr.v);
	vector<int64_t> &e = csr.e;
	auto &local_state = ExecuteFunctionState::GetFunctionState(state)->Cast<LocalClusteringCoefficientLocalState>();
	auto &neighbors = local_state.GetNeighbors(context, csr.vsize);
	InterruptChecker interrupt(context);

	UnaryExecutor::Execute<int64_t, float>(args.data[1], result, args.size(), [&](int64_t src_node) {
		// Only the vertices have a coefficient, not the padding entries of v
		if (!csr.IsVertex(src_node)) {
			return optional<float>();
		}
		// A self-loop is not a neighbour: the degree counts the other vertices only
		int64_t number_of_edges = 0;
		for (int64_t offset = v[src_node]; offset < v[src_node + 1]; offset++) {
			number_of_edges += e[offset] != src_node;
		}
		if (number_of_edges < 2) {
			return optional<float>(0.0f);
		}
		for (int64_t offset = v[src_node]; offset < v[src_node + 1]; offset++) {
			if (e[offset] != src_node) {
				neighbors.set(e[offset]);
			}
		}

		// Count connections between two different neighbors; the self-loop of a neighbor is not one
		int64_t count = 0;
		int64_t edges_read = 0;
		for (int64_t offset = v[src_node]; offset < v[src_node + 1]; offset++) {
			int64_t neighbor = e[offset];
			if (neighbor == src_node) {
				continue;
			}
			edges_read += v[neighbor + 1] - v[neighbor];
			for (int64_t offset2 = v[neighbor]; offset2 < v[neighbor + 1]; offset2++) {
				int64_t other = e[offset2];
				count += other != neighbor && neighbors.test(other);
			}
		}
		for (int64_t offset = v[src_node]; offset < v[src_node + 1]; offset++) {
			neighbors.clear(e[offset]);
		}
		interrupt.Step(NumericCast<idx_t>(edges_read));

		const float num_edges_float = static_cast<float>(number_of_edges);
		return optional<float>(static_cast<float>(count) / (num_edges_float * (num_edges_float - 1.0f)));
	});
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterLocalClusteringCoefficientScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("local_clustering_coefficient", {LogicalType::INTEGER, LogicalType::BIGINT},
	                        LogicalType::FLOAT, LocalClusteringCoefficientFunction,
	                        LocalClusteringCoefficientFunctionData::LocalClusteringCoefficientBind, nullptr,
	                        InitLocalClusteringCoefficientState);
	// A CSR id that is not a CSR of the query is reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
