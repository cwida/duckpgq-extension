#include "duckpgq/core/functions/table/single_source_cheapest_path.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_sql.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/weighted_csr.hpp>

namespace duckdb {

unique_ptr<TableRef>
SingleSourceCheapestPathFunction::SingleSourceCheapestPathBindReplace(ClientContext &context,
                                                                      TableFunctionBindInput &input) {
	static constexpr idx_t SOURCE_INDEX = 4;
	auto name = input.table_function.GetName().GetIdentifierName();
	auto &source_key = input.inputs[SOURCE_INDEX];
	auto edge_pg_entry = ValidateSingleSourceEdgeTable(context, input, name, SOURCE_INDEX);
	auto edge_table = edge_pg_entry->main_label.GetIdentifierName();
	auto weight_property = GetStringArgument(input, 3, name, "weight property");

	auto csr = CreateWeightedCSR(context, name.c_str(), edge_pg_entry, edge_table, weight_property);

	auto &vertex_table = *edge_pg_entry->source_pg_table;
	auto &key = edge_pg_entry->source_pk[0];
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(key, string("__v")) << ", add("
	      << DuckPGQSQL::Column(string("temp"), string("__x")) << ", " << name << "(" << csr.csr_id << ", "
	      << DuckPGQSQL::Column(string("source"), string("__s")) << ", "
	      << DuckPGQSQL::Column(string("rowid"), string("__v")) << ", " << (csr.integer_weights ? "true" : "false")
	      << ")) AS distance FROM " << DuckPGQSQL::TableRef(vertex_table, string("__v")) << " CROSS JOIN "
	      << DuckPGQSQL::CSRCountTableRef("csr_cte", "__x") << " CROSS JOIN (SELECT "
	      << SourceVertexRowidSQL(vertex_table, key, source_key) << " AS source) AS __s";
	auto select_statement = DuckPGQSQL::ParseSelect(query.str());
	auto select_node = unique_ptr_cast<QueryNode, SelectNode>(std::move(select_statement->node));

	return CreateTableFunctionSubquery(std::move(select_node), std::move(csr.cte), "csr_cte", name);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterSingleSourceCheapestPathTableFunctions(ExtensionLoader &loader) {
	loader.RegisterFunction(SingleSourceCheapestPathFunction("dijkstra"));
	loader.RegisterFunction(SingleSourceCheapestPathFunction("bellman_ford"));
}

} // namespace duckdb
