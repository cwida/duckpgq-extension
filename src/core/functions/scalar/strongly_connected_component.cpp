#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include <duckpgq/core/functions/function_data/strongly_connected_component_function_data.hpp>
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>

namespace duckdb {

// Tarjan's algorithm over the directed CSR, iterative so that a long path does not overflow the call stack.
// v holds vertex_count + 1 offsets: the outgoing edges of vertex i are e[v[i]] .. e[v[i + 1] - 1].
// Fills component[i] with the lowest vertex id of the strongly connected component of i.
static void ComputeStronglyConnectedComponents(ClientContext &context, const int64_t *v, const vector<int64_t> &e,
                                               int64_t vertex_count, vector<int64_t> &component) {
	constexpr int64_t UNVISITED = -1;
	vector<int64_t> index(vertex_count, UNVISITED);
	vector<int64_t> lowlink(vertex_count, 0);
	vector<bool> on_stack(vertex_count, false);
	vector<int64_t> scc_stack;
	// Each frame is a vertex and the position of the next outgoing edge to visit
	vector<std::pair<int64_t, int64_t>> call_stack;
	component.assign(vertex_count, UNVISITED);
	int64_t next_index = 0;
	InterruptChecker interrupt(context);

	for (int64_t root = 0; root < vertex_count; root++) {
		if (index[root] != UNVISITED) {
			continue;
		}
		index[root] = lowlink[root] = next_index++;
		scc_stack.push_back(root);
		on_stack[root] = true;
		call_stack.emplace_back(root, v[root]);

		while (!call_stack.empty()) {
			interrupt.Step();
			auto &frame = call_stack.back();
			int64_t node = frame.first;
			if (frame.second < v[node + 1]) {
				int64_t neighbor = e[frame.second++];
				if (index[neighbor] == UNVISITED) {
					index[neighbor] = lowlink[neighbor] = next_index++;
					scc_stack.push_back(neighbor);
					on_stack[neighbor] = true;
					call_stack.emplace_back(neighbor, v[neighbor]); // invalidates frame
				} else if (on_stack[neighbor]) {
					lowlink[node] = MinValue(lowlink[node], index[neighbor]);
				}
				continue;
			}
			// All edges of node are done
			call_stack.pop_back();
			if (!call_stack.empty()) {
				int64_t parent = call_stack.back().first;
				lowlink[parent] = MinValue(lowlink[parent], lowlink[node]);
			}
			if (lowlink[node] != index[node]) {
				continue;
			}
			// node is the root of a component: its members are on scc_stack down to node
			auto first = scc_stack.size();
			int64_t lowest = node;
			do {
				first--;
				lowest = MinValue(lowest, scc_stack[first]);
			} while (scc_stack[first] != node);
			for (auto i = first; i < scc_stack.size(); i++) {
				component[scc_stack[i]] = lowest;
				on_stack[scc_stack[i]] = false;
			}
			scc_stack.resize(first);
		}
	}
}

static void StronglyConnectedComponentFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<StronglyConnectedComponentFunctionData>();
	auto duckpgq_state = GetDuckPGQState(info.context);

	auto &csr = duckpgq_state->GetCompleteCSR(info.csr_id, "strongly connected components");
	auto vertex_count = NumericCast<int64_t>(csr.VertexCount());

	{
		std::lock_guard<std::mutex> guard(info.scc_lock);
		if (!info.computed) {
			ComputeStronglyConnectedComponents(state.GetContext(), reinterpret_cast<int64_t *>(csr.v), csr.e,
			                                   vertex_count, info.component);
			info.computed = true;
		}
	}

	UnaryExecutor::Execute<int64_t, int64_t>(args.data[1], result, args.size(), [&](int64_t src_node) {
		if (src_node < 0 || src_node >= vertex_count) {
			return optional<int64_t>();
		}
		return optional<int64_t>(info.component[src_node]);
	});

	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterStronglyConnectedComponentScalarFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(ScalarFunction("strongly_connected_component", {LogicalType::INTEGER, LogicalType::BIGINT},
	                                       LogicalType::BIGINT, StronglyConnectedComponentFunction,
	                                       StronglyConnectedComponentFunctionData::StronglyConnectedComponentBind));
}

} // namespace duckdb
