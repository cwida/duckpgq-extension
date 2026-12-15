#include "duckpgq/core/functions/table/graph_coloring.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef> GraphColoringFunction::GraphColoringBindReplace(ClientContext &context,
                                                                     TableFunctionBindInput &input) {
	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, input, "graph_coloring");

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto select_node = CreateSelectNode(edge_pg_entry, "graph_coloring", "color", csr_id);

	auto cte = CreateUndirectedCSRCTE(edge_pg_entry, select_node, csr_id);
	return CreateTableFunctionSubquery(std::move(select_node), std::move(cte), "csr_cte", "graph_coloring");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterGraphColoringTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(GraphColoringFunction());
}

} // namespace duckdb
