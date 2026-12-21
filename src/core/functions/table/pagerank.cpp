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

unique_ptr<TableRef> PersonalizedPageRankFunction::PersonalizedPageRankBindReplace(ClientContext &context,
                                                                                   TableFunctionBindInput &input) {
	static constexpr idx_t SOURCE_INDEX = 3;
	const string name = "personalized_pagerank";
	auto edge_pg_entry = ValidateSingleSourceEdgeTable(context, input, name, SOURCE_INDEX);

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	// The source key becomes a rowid by a scalar subquery, NULL when no vertex has that key
	auto source_rowid =
	    SourceVertexRowidSQL(*edge_pg_entry->source_pg_table, edge_pg_entry->source_pk[0], input.inputs[SOURCE_INDEX]);
	auto select_node = CreateSelectNode(edge_pg_entry, name, "pagerank", csr_id, source_rowid);

	return CreateTableFunctionSubquery(
	    std::move(select_node), CreateDirectedCSRCTE(edge_pg_entry, "src", "edge", "dst", csr_id), "csr_cte", name);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterPageRankTableFunctions(ExtensionLoader &loader) {
	loader.RegisterFunction(PageRankFunction());
	loader.RegisterFunction(PersonalizedPageRankFunction());
}

} // namespace duckdb
