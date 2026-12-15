#include "duckpgq/core/functions/table/astar.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_sql.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/weighted_csr.hpp>

namespace duckdb {

static constexpr idx_t ASTAR_STRING_ARGUMENTS = 6;

//! A scalar subquery for the list, in rowid order, of every vertex's straight-line distance to the target in the plane
//! of the coordinate columns x and y.
static string StraightLineDistancesSQL(const PropertyGraphTable &vertex_table, const Identifier &key,
                                       const Value &target_key, const Identifier &x, const Identifier &y) {
	const string vertex = "__h";
	const string target = "__t";
	auto coordinate = [](const Identifier &column, const string &binding) {
		return "CAST(" + DuckPGQSQL::Column(column, binding) + " AS DOUBLE)";
	};
	auto square = [&](const Identifier &column, const string &target_column) {
		return "power(" + coordinate(column, vertex) + " - " + DuckPGQSQL::Column(target_column, target) + ", 2)";
	};
	const string target_vertex = "__tv";
	return "(SELECT list(sqrt(" + square(x, "x") + " + " + square(y, "y") + ") ORDER BY " +
	       DuckPGQSQL::Column(string("rowid"), vertex) + ") FROM " + DuckPGQSQL::TableRef(vertex_table, vertex) +
	       " CROSS JOIN (SELECT " + coordinate(x, target_vertex) + " AS x, " + coordinate(y, target_vertex) +
	       " AS y FROM " + DuckPGQSQL::TableRef(vertex_table, target_vertex) + " WHERE " +
	       DuckPGQSQL::Column(key, target_vertex) + " = " + target_key.ToSQLString() + ") AS " + target + ")";
}

unique_ptr<TableRef> AStarFunction::AStarBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	for (idx_t i = 0; i < ASTAR_STRING_ARGUMENTS; i++) {
		if (input.inputs[i].IsNull()) {
			throw InvalidInputException("astar: the graph, labels, weight and coordinate properties must not be NULL");
		}
	}
	auto pg_name = StringValue::Get(input.inputs[0]);
	auto node_table = StringUtil::Lower(StringValue::Get(input.inputs[1]));
	auto edge_table = StringUtil::Lower(StringValue::Get(input.inputs[2]));
	auto weight_property = StringValue::Get(input.inputs[3]);
	auto x_property = StringValue::Get(input.inputs[4]);
	auto y_property = StringValue::Get(input.inputs[5]);
	auto &source_key = input.inputs[6];
	auto &target_key = input.inputs[7];
	if (source_key.IsNull() || target_key.IsNull()) {
		throw InvalidInputException("astar: the source and target vertex must not be NULL");
	}

	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, pg_name, node_table, edge_table);
	auto &vertex_table = *edge_pg_entry->source_pg_table;
	auto x = GetNumericProperty(context, "astar", vertex_table, node_table, x_property, "coordinate");
	auto y = GetNumericProperty(context, "astar", vertex_table, node_table, y_property, "coordinate");
	auto csr = CreateWeightedCSR(context, "astar", edge_pg_entry, edge_table, weight_property);

	auto &key = edge_pg_entry->source_pk[0];
	const string result = "__a";
	auto path_column = DuckPGQSQL::Column(string("path"), result);
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(string("distance"), result) << " AS distance, (SELECT list("
	      << DuckPGQSQL::Column(key, string("__p")) << " ORDER BY " << DuckPGQSQL::Column(string("i"), string("__o"))
	      << ") FROM (SELECT unnest(" << path_column << ") AS rid, generate_subscripts(" << path_column
	      << ", 1) AS i) AS __o JOIN " << DuckPGQSQL::TableRef(vertex_table, string("__p")) << " ON "
	      << DuckPGQSQL::Column(string("rowid"), string("__p")) << " = "
	      << DuckPGQSQL::Column(string("rid"), string("__o")) << ") AS " << DuckPGQSQL::Identifier(string("path"))
	      << " FROM (SELECT astar(" << csr.csr_id << ", add(" << DuckPGQSQL::Column(string("temp"), string("__x"))
	      << ", " << VertexRowidSQL(vertex_table, key, source_key) << "), "
	      << VertexRowidSQL(vertex_table, key, target_key) << ", " << (csr.integer_weights ? "true" : "false") << ", "
	      << StraightLineDistancesSQL(vertex_table, key, target_key, x.column, y.column) << ") AS " << result
	      << " FROM " << DuckPGQSQL::CSRCountTableRef("csr_cte", "__x") << ") AS __q";
	auto select_statement = DuckPGQSQL::ParseSelect(query.str());
	auto select_node = unique_ptr_cast<QueryNode, SelectNode>(std::move(select_statement->node));

	return CreateTableFunctionSubquery(std::move(select_node), std::move(csr.cte), "csr_cte", "astar");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterAStarTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(AStarFunction());
}

} // namespace duckdb
