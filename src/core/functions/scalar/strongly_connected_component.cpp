#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include <duckpgq/core/functions/function_data/strongly_connected_component_function_data.hpp>
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/csr_vertex_values.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>
#include <duckpgq/core/utils/tracked_vector.hpp>

namespace duckdb {

//! Writes to component, which has vertex_count elements, the lowest rowid of the strongly connected component of every
//! vertex: Tarjan's algorithm over the directed CSR, iterative so that a long path does not overflow the call stack.
//! v holds vertex_count + 1 offsets: the outgoing edges of vertex i are e[v[i]] .. e[v[i + 1] - 1].
static void ComputeStronglyConnectedComponents(ClientContext &context, const int64_t *v, const vector<int64_t> &e,
                                               idx_t vertex_count, vector<int64_t> &component) {
	D_ASSERT(component.size() == vertex_count);
	constexpr int64_t UNVISITED = -1;
	// index and lowlink, and the bits of on_stack
	DuckPGQMemoryReservation memory(context);
	memory.Reserve(2 * vertex_count * sizeof(int64_t) + (vertex_count + 7) / 8);
	vector<int64_t> index(vertex_count, UNVISITED);
	vector<int64_t> lowlink(vertex_count, 0);
	vector<bool> on_stack(vertex_count, false);
	TrackedVector<int64_t> scc_stack(context);
	// Each frame is a vertex and the position of the next outgoing edge to visit
	TrackedVector<std::pair<int64_t, int64_t>> call_stack(context);
	std::fill(component.begin(), component.end(), UNVISITED);
	int64_t next_index = 0;
	InterruptChecker interrupt(context);

	for (idx_t root_idx = 0; root_idx < vertex_count; root_idx++) {
		auto root = NumericCast<int64_t>(root_idx);
		if (index[root] != UNVISITED) {
			continue;
		}
		index[root] = lowlink[root] = next_index++;
		scc_stack.EmplaceBack(root);
		on_stack[root] = true;
		call_stack.EmplaceBack(root, v[root]);

		while (!call_stack.Empty()) {
			interrupt.Step();
			auto &frame = call_stack.Back();
			int64_t node = frame.first;
			if (frame.second < v[node + 1]) {
				int64_t neighbor = e[frame.second++];
				if (index[neighbor] == UNVISITED) {
					index[neighbor] = lowlink[neighbor] = next_index++;
					scc_stack.EmplaceBack(neighbor);
					on_stack[neighbor] = true;
					call_stack.EmplaceBack(neighbor, v[neighbor]); // invalidates frame
				} else if (on_stack[neighbor]) {
					lowlink[node] = MinValue(lowlink[node], index[neighbor]);
				}
				continue;
			}
			// All edges of node are done
			call_stack.PopBack();
			if (!call_stack.Empty()) {
				int64_t parent = call_stack.Back().first;
				lowlink[parent] = MinValue(lowlink[parent], lowlink[node]);
			}
			if (lowlink[node] != index[node]) {
				continue;
			}
			// node is the root of a component: its members are on scc_stack down to node
			auto first = scc_stack.Size();
			int64_t lowest = node;
			do {
				first--;
				lowest = MinValue(lowest, scc_stack[first]);
			} while (scc_stack[first] != node);
			for (auto i = first; i < scc_stack.Size(); i++) {
				component[scc_stack[i]] = lowest;
				on_stack[scc_stack[i]] = false;
			}
			scc_stack.Truncate(first);
		}
	}
}

static void StronglyConnectedComponentFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<StronglyConnectedComponentFunctionData>();
	auto &context = state.GetContext();

	// Computed once per query, under the lock of its slot, so every thread reads the same components
	auto &component = ComputeCSRVertexValues<int64_t>(
	    context, info.csr_id, "strongly connected components",
	    [&](const int64_t *v, const vector<int64_t> &e, idx_t vertex_count, vector<int64_t> &values) {
		    ComputeStronglyConnectedComponents(context, v, e, vertex_count, values);
	    });
	// An id outside the graph has no component
	LookUpVertexValues(args.data[1], args.size(), component, result);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterStronglyConnectedComponentScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("strongly_connected_component", {LogicalType::INTEGER, LogicalType::BIGINT},
	                        LogicalType::BIGINT, StronglyConnectedComponentFunction,
	                        StronglyConnectedComponentFunctionData::StronglyConnectedComponentBind);
	// A CSR id that is not a CSR of the query is reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
