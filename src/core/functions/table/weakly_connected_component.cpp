#include "duckpgq/core/functions/table/weakly_connected_component.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

// Main binding function
unique_ptr<TableRef>
WeaklyConnectedComponentFunction::WeaklyConnectedComponentBindReplace(ClientContext &context,
                                                                      TableFunctionBindInput &input) {
	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, input, "weakly_connected_component");

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto select_node = CreateSelectNode(edge_pg_entry, "weakly_connected_component", "componentId", csr_id);

	auto cte = CreateUndirectedCSRCTE(edge_pg_entry, select_node, csr_id);
	return CreateTableFunctionSubquery(std::move(select_node), std::move(cte), "csr_cte", "wcc");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterWeaklyConnectedComponentTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(WeaklyConnectedComponentFunction());
}

} // namespace duckdb
