#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include <duckpgq/core/functions/function_data/strongly_connected_component_function_data.hpp>
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

// Tarjan's algorithm over the directed CSR, iterative so that a long path does not overflow the call stack.
// v holds vertex_count + 1 offsets: the outgoing edges of vertex i are e[v[i]] .. e[v[i + 1] - 1].
// Fills component[i] with the lowest vertex id of the strongly connected component of i.
static void ComputeStronglyConnectedComponents(const int64_t *v, const vector<int64_t> &e, int64_t vertex_count,
                                               vector<int64_t> &component) {
	constexpr int64_t UNVISITED = -1;
	vector<int64_t> index(vertex_count, UNVISITED);
	vector<int64_t> lowlink(vertex_count, 0);
	vector<bool> on_stack(vertex_count, false);
	vector<int64_t> scc_stack;
	// Each frame is a vertex and the position of the next outgoing edge to visit
	vector<std::pair<int64_t, int64_t>> call_stack;
	component.assign(vertex_count, UNVISITED);
	int64_t next_index = 0;

	for (int64_t root = 0; root < vertex_count; root++) {
		if (index[root] != UNVISITED) {
			continue;
		}
		index[root] = lowlink[root] = next_index++;
		scc_stack.push_back(root);
		on_stack[root] = true;
		call_stack.emplace_back(root, v[root]);

		while (!call_stack.empty()) {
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

	auto csr_entry = duckpgq_state->csr_list.find(info.csr_id);
	if (csr_entry == duckpgq_state->csr_list.end()) {
		throw ConstraintException("CSR not found. Is the graph populated?");
	}
	auto &csr = *csr_entry->second;
	if (!csr.initialized_v) {
		throw ConstraintException("Need to initialize CSR before doing strongly connected components.");
	}
	// The CSR pads v with two entries beyond the vertex count
	int64_t vertex_count = static_cast<int64_t>(csr.vsize) - 2;

	{
		std::lock_guard<std::mutex> guard(info.scc_lock);
		if (!info.computed) {
			if (csr.initialized_e) {
				ComputeStronglyConnectedComponents(reinterpret_cast<int64_t *>(csr.v), csr.e, vertex_count,
				                                   info.component);
			} else {
				// create_csr_edge runs once per edge, so an edge table without rows leaves e uninitialized: every
				// vertex is a component of its own
				info.component.resize(vertex_count);
				for (int64_t i = 0; i < vertex_count; i++) {
					info.component[i] = i;
				}
			}
			info.computed = true;
		}
	}

	auto &src = args.data[1];
	UnifiedVectorFormat vdata_src;
	src.ToUnifiedFormat(vdata_src);
	auto src_data = reinterpret_cast<const int64_t *>(vdata_src.data);

	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto result_data = FlatVector::GetDataMutable<int64_t>(result);
	ValidityMask &result_validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < args.size(); i++) {
		auto src_idx = vdata_src.sel->get_index(i);
		if (!vdata_src.validity.RowIsValid(src_idx)) {
			result_validity.SetInvalid(i);
			continue;
		}
		int64_t src_node = src_data[src_idx];
		if (src_node >= 0 && src_node < vertex_count) {
			result_data[i] = info.component[src_node];
		} else {
			result_validity.SetInvalid(i);
		}
	}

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
