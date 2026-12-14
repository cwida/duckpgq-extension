#include "duckpgq/core/functions/table/dijkstra.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_sql.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef> DijkstraFunction::DijkstraBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	for (idx_t i = 0; i < 4; i++) {
		if (input.inputs[i].IsNull()) {
			throw InvalidInputException("dijkstra: the graph, labels and weight property must not be NULL");
		}
	}
	auto pg_name = StringUtil::Lower(StringValue::Get(input.inputs[0]));
	auto node_table = StringUtil::Lower(StringValue::Get(input.inputs[1]));
	auto edge_table = StringUtil::Lower(StringValue::Get(input.inputs[2]));
	auto weight_property = StringValue::Get(input.inputs[3]);
	auto &source_key = input.inputs[4];
	if (source_key.IsNull()) {
		throw InvalidInputException("dijkstra: the source vertex must not be NULL");
	}

	auto duckpgq_state = GetDuckPGQState(context);
	auto pg_info = GetPropertyGraphInfo(duckpgq_state, pg_name);
	auto edge_pg_entry = ValidateSourceNodeAndEdgeTable(pg_info, node_table, edge_table);
	if (!edge_pg_entry->source_pg_table->SameTableIdentity(*edge_pg_entry->destination_pg_table)) {
		throw InvalidInputException("dijkstra: edge table %s connects two different vertex tables; its source and "
		                            "destination must be the same vertex table",
		                            edge_table);
	}

	auto weight_column = edge_pg_entry->FindPropertyColumn(Identifier(weight_property));
	if (!weight_column) {
		throw InvalidInputException("dijkstra: %s is not a property of edge table %s", weight_property, edge_table);
	}
	auto table_entry = GetPropertyGraphTableEntry(context, *edge_pg_entry);
	if (!table_entry) {
		throw InvalidInputException("dijkstra: edge table %s is not a table", edge_table);
	}
	auto weight_type = table_entry->GetColumn(*weight_column).GetType();
	bool integer_weights;
	if (weight_type.IsIntegral()) {
		integer_weights = true;
	} else if (weight_type.IsNumeric()) {
		integer_weights = false;
	} else {
		throw InvalidInputException("dijkstra: the weight property %s has type %s; it must be a number",
		                            weight_property, weight_type.ToString());
	}

	// Edges without a weight are left out of the graph.
	const string edge_binding = "edge";
	auto edge_query = CSRFilteredEdgesSQL(*edge_pg_entry, edge_binding,
	                                      DuckPGQSQL::Column(*weight_column, edge_binding) + " IS NOT NULL");
	auto weight_sql = "CAST(" + DuckPGQSQL::Column(*weight_column, edge_binding) + " AS " +
	                  (integer_weights ? "BIGINT" : "DOUBLE") + ")";
	auto csr_id = duckpgq_state->NextCSRId();
	auto cte = CreateDirectedCSRCTE(edge_pg_entry, "src", edge_binding, "dst", csr_id, edge_query, weight_sql);

	auto &vertex_table = *edge_pg_entry->source_pg_table;
	auto &key = edge_pg_entry->source_pk[0];
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(key, string("__v")) << ", add("
	      << DuckPGQSQL::Column(string("temp"), string("__x")) << ", dijkstra(" << csr_id << ", "
	      << DuckPGQSQL::Column(string("source"), string("__s")) << ", "
	      << DuckPGQSQL::Column(string("rowid"), string("__v")) << ", " << (integer_weights ? "true" : "false")
	      << ")) AS distance FROM " << DuckPGQSQL::TableRef(vertex_table, string("__v"))
	      << " CROSS JOIN (SELECT multiply(0, count(csr_cte.temp)) AS temp FROM csr_cte) AS __x"
	      << " CROSS JOIN (SELECT (SELECT " << DuckPGQSQL::Column(string("rowid"), string("__src")) << " FROM "
	      << DuckPGQSQL::TableRef(vertex_table, string("__src")) << " WHERE "
	      << DuckPGQSQL::Column(key, string("__src")) << " = " << source_key.ToSQLString() << ") AS source) AS __s";
	auto select_statement = DuckPGQSQL::ParseSelect(query.str());
	auto select_node = unique_ptr_cast<QueryNode, SelectNode>(std::move(select_statement->node));

	return CreateTableFunctionSubquery(std::move(select_node), std::move(cte), "csr_cte", "dijkstra");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterDijkstraTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(DijkstraFunction());
}

} // namespace duckdb
