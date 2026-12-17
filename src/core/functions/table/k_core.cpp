#include "duckpgq/core/functions/table/k_core.hpp"
#include "duckdb/function/table_function.hpp"

#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef> KCoreFunction::KCoreBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, input, "k_core");

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto select_node = CreateSelectNode(edge_pg_entry, "k_core", "core_number", csr_id);

	auto cte = CreateUndirectedCSRCTE(edge_pg_entry, select_node, csr_id);
	return CreateTableFunctionSubquery(std::move(select_node), std::move(cte), "csr_cte", "k_core");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterKCoreTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(KCoreFunction());
}

} // namespace duckdb
