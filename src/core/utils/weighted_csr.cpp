#include "duckpgq/core/utils/weighted_csr.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"

namespace duckdb {

NumericProperty GetNumericProperty(ClientContext &context, const char *function_name, const PropertyGraphTable &table,
                                   const string &label, const string &property, const char *role) {
	auto table_kind = table.is_vertex_table ? "vertex" : "edge";
	auto column = table.FindPropertyColumn(Identifier(property));
	if (!column) {
		throw InvalidInputException("%s: %s is not a property of %s table %s", function_name, property, table_kind,
		                            label);
	}
	auto table_entry = GetPropertyGraphTableEntry(context, table);
	if (!table_entry) {
		throw InvalidInputException("%s: %s table %s is not a table", function_name, table_kind, label);
	}
	auto type = table_entry->GetColumn(*column).GetType();
	if (!type.IsNumeric()) {
		throw InvalidInputException("%s: the %s property %s has type %s; it must be a number", function_name, role,
		                            property, type.ToString());
	}
	return NumericProperty {*column, type};
}

WeightedCSR CreateWeightedCSR(ClientContext &context, const char *function_name,
                              const shared_ptr<PropertyGraphTable> &edge_table, const string &edge_label,
                              const string &weight_property) {
	auto weight = GetNumericProperty(context, function_name, *edge_table, edge_label, weight_property, "weight");
	auto integer_weights = weight.type.IsIntegral();

	// Edges without a weight are left out of the graph.
	const string edge_binding = "edge";
	auto weight_column = DuckPGQSQL::Column(weight.column, edge_binding);
	auto edge_query = CSRFilteredEdgesSQL(*edge_table, edge_binding, weight_column + " IS NOT NULL");
	auto weight_sql = "CAST(" + weight_column + " AS " + (integer_weights ? "BIGINT" : "DOUBLE") + ")";
	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto cte = CreateDirectedCSRCTE(edge_table, "src", edge_binding, "dst", csr_id, edge_query, weight_sql);
	return WeightedCSR {std::move(cte), csr_id, integer_weights};
}

string VertexRowidSQL(const PropertyGraphTable &vertex_table, const Identifier &key, const Value &key_value) {
	const string binding = "__key_lookup";
	return "(SELECT " + DuckPGQSQL::Column(string("rowid"), binding) + " FROM " +
	       DuckPGQSQL::TableRef(vertex_table, binding) + " WHERE " + DuckPGQSQL::Column(key, binding) + " = " +
	       key_value.ToSQLString() + ")";
}

} // namespace duckdb
