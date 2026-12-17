#include "duckpgq/core/functions/table/pagerank.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

// Main binding function
unique_ptr<TableRef> PageRankFunction::PageRankBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, input, "pagerank");

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto select_node = CreateSelectNode(edge_pg_entry, "pagerank", "pagerank", csr_id);

	return CreateTableFunctionSubquery(std::move(select_node),
	                                   CreateDirectedCSRCTE(edge_pg_entry, "src", "edge", "dst", csr_id), "csr_cte",
	                                   "pagerank");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterPageRankTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(PageRankFunction());
}

} // namespace duckdb
