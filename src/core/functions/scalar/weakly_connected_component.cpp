#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/local_clustering_coefficient_function_data.hpp"
#include <duckpgq/core/functions/function_data/weakly_connected_component_function_data.hpp>
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/functions/table/weakly_connected_component.hpp>
#include <duckpgq/core/utils/duckpgq_bitmap.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <atomic>
#include <vector>

namespace duckdb {

// Helper function to find the root of a node with path compression
const static int64_t FindTreeRoot(std::vector<int64_t> &forest, int64_t node) {
	while (true) {
		int64_t parent = forest[node];
		if (parent == node) {
			return node; // Found the root
		}
		forest[node] = forest[parent];
		node = parent;
	}
}

// Helper function to link two nodes in the same connected component
const static void Link(std::vector<int64_t> &forest, int64_t nodeA, int64_t nodeB) {
	int64_t rootA = FindTreeRoot(forest, nodeA);
	int64_t rootB = FindTreeRoot(forest, nodeB);

	if (rootA != rootB) {
		forest[rootA] = rootB;
	}
}

static void WeaklyConnectedComponentFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<WeaklyConnectedComponentFunctionData>();
	auto duckpgq_state = GetDuckPGQState(info.context);

	auto csr_entry = duckpgq_state->csr_list.find(info.csr_id);
	if (csr_entry == duckpgq_state->csr_list.end()) {
		throw ConstraintException("CSR not found. Is the graph populated?");
	}

	if (!(csr_entry->second->initialized_v && csr_entry->second->initialized_e)) {
		throw ConstraintException("Need to initialize CSR before doing weakly connected components.");
	}

	// Retrieve CSR data
	int64_t *v = reinterpret_cast<int64_t *>(duckpgq_state->csr_list[info.csr_id]->v);
	vector<int64_t> &e = duckpgq_state->csr_list[info.csr_id]->e;
	size_t v_size = duckpgq_state->csr_list[info.csr_id]->vsize;

	if (!info.state_initialized) {
		std::lock_guard<std::mutex> guard(info.initialize_lock); // Thread safety
		if (!info.state_converged) {
			info.forest.resize(v_size);
			info.state_initialized = true; // Initialize state
		}
	}

	// Check if already converged
	if (!info.state_converged) {
		std::lock_guard<std::mutex> guard(info.wcc_lock); // Thread safety
		if (!info.state_converged) {
			// Initialize the forest for connected components
			for (int64_t i = 0; i < v_size - 1; ++i) {
				info.forest[i] = i; // Each node points to itself
			}
			// Process edges to link nodes
			InterruptChecker interrupt(state.GetContext());
			for (int64_t i = 0; i < v_size - 1; i++) {
				interrupt.Step(1 + NumericCast<idx_t>(v[i + 1] - v[i]));
				for (int64_t edge_idx = v[i]; edge_idx < v[i + 1]; edge_idx++) {
					int64_t neighbor = e[edge_idx];
					Link(info.forest, i, neighbor);
				}
			}
			info.state_converged = true;
		}
	}
	// Assign component IDs for the source nodes
	UnaryExecutor::Execute<int64_t, int64_t>(args.data[1], result, args.size(), [&](int64_t src_node) {
		if (src_node < 0 || src_node >= static_cast<int64_t>(v_size)) {
			return optional<int64_t>();
		}
		return optional<int64_t>(FindTreeRoot(info.forest, src_node));
	});

	// Mark CSR for deletion
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterWeaklyConnectedComponentScalarFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(ScalarFunction("weakly_connected_component", {LogicalType::INTEGER, LogicalType::BIGINT},
	                                       LogicalType::BIGINT, WeaklyConnectedComponentFunction,
	                                       WeaklyConnectedComponentFunctionData::WeaklyConnectedComponentBind));
}

} // namespace duckdb
