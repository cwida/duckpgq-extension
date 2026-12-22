#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/csr_id_function_data.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/csr_vertex_values.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>

namespace duckdb {

//! The root of the tree of [node] in the union-find [forest], halving the path to it on the way
static int64_t FindTreeRoot(vector<int64_t> &forest, int64_t node) {
	while (true) {
		auto parent = forest[NumericCast<idx_t>(node)];
		if (parent == node) {
			return node;
		}
		forest[NumericCast<idx_t>(node)] = forest[NumericCast<idx_t>(parent)];
		node = parent;
	}
}

//! Joins the trees of [node_a] and [node_b] in [forest]. The higher root goes below the lower one: every tree keeps its
//! lowest node as the root, and the paths stay shorter than when the order of the edges decides which root goes below.
static void Link(vector<int64_t> &forest, int64_t node_a, int64_t node_b) {
	auto root_a = FindTreeRoot(forest, node_a);
	auto root_b = FindTreeRoot(forest, node_b);
	if (root_a < root_b) {
		forest[NumericCast<idx_t>(root_b)] = root_a;
	} else if (root_b < root_a) {
		forest[NumericCast<idx_t>(root_a)] = root_b;
	}
}

//! Writes to component, which has vertex_count elements, the lowest rowid of the component of every vertex: the root of
//! its tree after all edges were linked. Linking joins both ends of an edge, so the components are the same over a
//! directed and an undirected CSR, and they do not depend on the order of the edges.
static void ComputeWeaklyConnectedComponents(ClientContext &context, const int64_t *v, const vector<int64_t> &e,
                                             idx_t vertex_count, vector<int64_t> &component) {
	D_ASSERT(component.size() == vertex_count);
	for (idx_t i = 0; i < vertex_count; i++) {
		component[i] = NumericCast<int64_t>(i);
	}
	InterruptChecker interrupt(context);
	for (idx_t i = 0; i < vertex_count; i++) {
		interrupt.Step(1 + NumericCast<idx_t>(v[i + 1] - v[i]));
		for (auto edge_idx = v[i]; edge_idx < v[i + 1]; edge_idx++) {
			Link(component, NumericCast<int64_t>(i), e[NumericCast<idx_t>(edge_idx)]);
		}
	}
	// Point every vertex at its root, so that the lookups only read
	for (idx_t i = 0; i < vertex_count; i++) {
		interrupt.Step();
		component[i] = FindTreeRoot(component, NumericCast<int64_t>(i));
	}
}

static void WeaklyConnectedComponentFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CSRIdFunctionData>();
	auto &context = state.GetContext();

	// Computed once per query, under the lock of its slot, so every thread reads the same components
	auto &component = ComputeCSRVertexValues<int64_t>(
	    context, info.csr_id, "weakly connected components",
	    [&](const int64_t *v, const vector<int64_t> &e, idx_t vertex_count, vector<int64_t> &values) {
		    ComputeWeaklyConnectedComponents(context, v, e, vertex_count, values);
	    });
	// An id outside the graph has no component
	LookUpVertexValues(args.data[1], args.size(), component, result);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterWeaklyConnectedComponentScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("weakly_connected_component", {LogicalType::INTEGER, LogicalType::BIGINT},
	                        LogicalType::BIGINT, WeaklyConnectedComponentFunction, CSRIdFunctionData::Bind);
	// A CSR id that is not a CSR of the query is reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
