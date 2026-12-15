#include "duckpgq/core/functions/table/strongly_connected_component.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef>
StronglyConnectedComponentFunction::StronglyConnectedComponentBindReplace(ClientContext &context,
                                                                          TableFunctionBindInput &input) {
	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, input, "strongly_connected_component");

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto select_node = CreateSelectNode(edge_pg_entry, "strongly_connected_component", "componentId", csr_id);

	return CreateTableFunctionSubquery(
	    std::move(select_node), CreateDirectedCSRCTE(edge_pg_entry, "src", "edge", "dst", csr_id), "csr_cte", "scc");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterStronglyConnectedComponentTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(StronglyConnectedComponentFunction());
}

} // namespace duckdb
