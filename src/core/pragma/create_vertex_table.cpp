#include "duckdb/function/pragma_function.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include <duckpgq/core/pragma/duckpgq_pragma.hpp>
#include "duckpgq/core/utils/duckpgq_sql.hpp"

namespace duckdb {

static string PragmaCreateVertexTable(ClientContext &context, const FunctionParameters &parameters) {
	if (parameters.values.size() != 5) {
		throw InvalidInputException("PRAGMA create_vertex_table requires exactly five parameters: edge_table, "
		                            "source_column, destination_column, vertex_table_name, id_column_name");
	}

	auto edge_table = DuckPGQSQL::QualifiedTableName(QualifiedName::Parse(parameters.values[0].GetValue<string>()));
	auto source_column = DuckPGQSQL::Identifier(parameters.values[1].GetValue<string>());
	auto destination_column = DuckPGQSQL::Identifier(parameters.values[2].GetValue<string>());
	auto vertex_table = DuckPGQSQL::QualifiedTableName(QualifiedName::Parse(parameters.values[3].GetValue<string>()));
	auto id_column = DuckPGQSQL::Identifier(parameters.values[4].GetValue<string>());

	auto result_query = "CREATE TABLE " + vertex_table + " AS SELECT DISTINCT " + id_column + " FROM (SELECT " +
	                    source_column + " AS " + id_column + " FROM " + edge_table + " UNION ALL SELECT " +
	                    destination_column + " AS " + id_column + " FROM " + edge_table + ")";
	return result_query;
}

void CorePGQPragma::RegisterCreateVertexTable(ExtensionLoader &loader) {
	// Define the pragma function
	auto pragma_func = PragmaFunction::PragmaCall("create_vertex_table",   // Name of the pragma
	                                              PragmaCreateVertexTable, // Query substitution function
	                                              {
	                                                  LogicalType::VARCHAR, // Edge table
	                                                  LogicalType::VARCHAR, // Source column
	                                                  LogicalType::VARCHAR, // Destination column
	                                                  LogicalType::VARCHAR, // Vertex table name
	                                                  LogicalType::VARCHAR  // ID column name
	                                              });

	// Register the pragma function
	loader.RegisterFunction(pragma_func);
}

} // namespace duckdb
