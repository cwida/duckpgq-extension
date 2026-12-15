#include "duckpgq/core/functions/table/dijkstra.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_sql.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/weighted_csr.hpp>

namespace duckdb {

unique_ptr<TableRef> DijkstraFunction::DijkstraBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	for (idx_t i = 0; i < 4; i++) {
		if (input.inputs[i].IsNull()) {
			throw InvalidInputException("dijkstra: the graph, labels and weight property must not be NULL");
		}
	}
	auto pg_name = StringValue::Get(input.inputs[0]);
	auto node_table = StringUtil::Lower(StringValue::Get(input.inputs[1]));
	auto edge_table = StringUtil::Lower(StringValue::Get(input.inputs[2]));
	auto weight_property = StringValue::Get(input.inputs[3]);
	auto &source_key = input.inputs[4];
	if (source_key.IsNull()) {
		throw InvalidInputException("dijkstra: the source vertex must not be NULL");
	}

	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, pg_name, node_table, edge_table);

	auto csr = CreateWeightedCSR(context, "dijkstra", edge_pg_entry, edge_table, weight_property);

	auto &vertex_table = *edge_pg_entry->source_pg_table;
	auto &key = edge_pg_entry->source_pk[0];
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(key, string("__v")) << ", add("
	      << DuckPGQSQL::Column(string("temp"), string("__x")) << ", dijkstra(" << csr.csr_id << ", "
	      << DuckPGQSQL::Column(string("source"), string("__s")) << ", "
	      << DuckPGQSQL::Column(string("rowid"), string("__v")) << ", " << (csr.integer_weights ? "true" : "false")
	      << ")) AS distance FROM " << DuckPGQSQL::TableRef(vertex_table, string("__v")) << " CROSS JOIN "
	      << DuckPGQSQL::CSRCountTableRef("csr_cte", "__x") << " CROSS JOIN (SELECT "
	      << VertexRowidSQL(vertex_table, key, source_key) << " AS source) AS __s";
	auto select_statement = DuckPGQSQL::ParseSelect(query.str());
	auto select_node = unique_ptr_cast<QueryNode, SelectNode>(std::move(select_statement->node));

	return CreateTableFunctionSubquery(std::move(select_node), std::move(csr.cte), "csr_cte", "dijkstra");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterDijkstraTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(DijkstraFunction());
}

} // namespace duckdb
