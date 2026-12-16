#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/local_clustering_coefficient_function_data.hpp"
#include "duckpgq/core/utils/duckpgq_bitmap.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include <duckpgq/core/utils/interrupt_checker.hpp>

#include <duckpgq/core/functions/scalar.hpp>

namespace duckdb {

static void LocalClusteringCoefficientFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<LocalClusteringCoefficientFunctionData>();
	auto duckpgq_state = GetDuckPGQState(info.context);

	auto csr_entry = duckpgq_state->csr_list.find(info.csr_id);
	if (csr_entry == duckpgq_state->csr_list.end()) {
		throw ConstraintException("CSR not found. Is the graph populated?");
	}

	if (!(csr_entry->second->initialized_v && csr_entry->second->initialized_e)) {
		throw ConstraintException("Need to initialize CSR before doing local clustering coefficient.");
	}
	int64_t *v = reinterpret_cast<int64_t *>(duckpgq_state->csr_list[info.csr_id]->v);
	vector<int64_t> &e = duckpgq_state->csr_list[info.csr_id]->e;
	size_t v_size = duckpgq_state->csr_list[info.csr_id]->vsize;
	DuckPGQBitmap neighbors(v_size);
	InterruptChecker interrupt(state.GetContext());

	UnaryExecutor::Execute<int64_t, float>(args.data[1], result, args.size(), [&](int64_t src_node) {
		// A self-loop is not a neighbour: the degree counts the other vertices only
		int64_t number_of_edges = 0;
		for (int64_t offset = v[src_node]; offset < v[src_node + 1]; offset++) {
			number_of_edges += e[offset] != src_node;
		}
		if (number_of_edges < 2) {
			return static_cast<float>(0.0);
		}
		neighbors.reset();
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
		interrupt.Step(NumericCast<idx_t>(edges_read));

		const float num_edges_float = static_cast<float>(number_of_edges);
		return static_cast<float>(count) / (num_edges_float * (num_edges_float - 1.0f));
	});
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterLocalClusteringCoefficientScalarFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(ScalarFunction("local_clustering_coefficient", {LogicalType::INTEGER, LogicalType::BIGINT},
	                                       LogicalType::FLOAT, LocalClusteringCoefficientFunction,
	                                       LocalClusteringCoefficientFunctionData::LocalClusteringCoefficientBind));
}

} // namespace duckdb
