#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

namespace duckdb {

string CSR::ToString() const {
	std::ostringstream result;

	if (initialized_v) {
		result << "v (Node Offsets):\n";
		for (size_t i = 0; i < vsize; i++) {
			result << "  Node " << i << ": Offset " << v[i].load() << "\n";
		}
	} else {
		result << "v: V has not been initialized\n";
	}

	result << "\n";

	if (initialized_e) {
		result << "e (Edges):\n";
		for (size_t i = 0; i < vsize - 2; i++) {
			result << "  Node " << i << " connects to: ";
			for (size_t j = v[i].load(); j < v[i + 1].load(); j++) {
				result << e[j] << " ";
			}
			result << "\n";
		}
	} else {
		result << "e: E has not been initialized\n";
	}

	result << "\n";

	if (initialized_w) {
		result << "w (Weights):\n";
		for (size_t i = 0; i < vsize - 1; i++) {
			result << "  Node " << i << " weights: ";
			for (size_t j = v[i].load(); j < v[i + 1].load(); j++) {
				result << w[j] << " ";
			}
			result << "\n";
		}
	} else {
		result << "w: W has not been initialized\n";
	}

	return result.str();
}

CSRFunctionData::CSRFunctionData(ClientContext &context, int32_t id, const LogicalType &weight_type)
    : context(context), id(id), weight_type(weight_type) {
}

unique_ptr<FunctionData> CSRFunctionData::Copy() const {
	return make_uniq<CSRFunctionData>(context, id, weight_type);
}

bool CSRFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = dynamic_cast<const CSRFunctionData &>(other_p);
	return id == other.id && weight_type == other.weight_type;
}

unique_ptr<FunctionData> CSRFunctionData::CSRVertexBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}

	Value id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]);
	if (arguments.size() == 4) {
		auto logical_type = LogicalType::SQLNULL;
		return make_uniq<CSRFunctionData>(context, id.GetValue<int32_t>(), logical_type);
	}
	return make_uniq<CSRFunctionData>(context, id.GetValue<int32_t>(), arguments[3]->GetReturnType());
}

unique_ptr<FunctionData> CSRFunctionData::CSREdgeBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}
	Value id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]);
	if (arguments.size() == 8) {
		return make_uniq<CSRFunctionData>(context, id.GetValue<int32_t>(), arguments[7]->GetReturnType());
	}
	auto logical_type = LogicalType::SQLNULL;
	return make_uniq<CSRFunctionData>(context, id.GetValue<int32_t>(), logical_type);
}

unique_ptr<FunctionData> CSRFunctionData::CSRBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}
	Value id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]);
	return make_uniq<CSRFunctionData>(context, id.GetValue<int32_t>(), LogicalType::BOOLEAN);
}

static string CSRCountTableSQL(const PropertyGraphTable &table, const string &table_alias,
                               const Identifier &primary_key) {
	std::ostringstream query;
	query << "SELECT count(" << DuckPGQSQL::Column(primary_key, table_alias) << ") FROM "
	      << DuckPGQSQL::TableRef(table, table_alias);
	return query.str();
}

string CSRFilteredEdgesSQL(const PropertyGraphTable &edge_table, const string &edge_binding, const string &filter) {
	if (filter.empty()) {
		return string();
	}
	// A subquery has no rowid pseudo-column; pass the rowid on as a column of that name.
	return "SELECT *, rowid AS rowid FROM " + DuckPGQSQL::TableRef(edge_table, edge_binding) + " WHERE " + filter;
}

//! The edge table as a FROM item named [alias] (its table name when empty), or, with [edge_query], the edges that
//! query selects under that name.
static string CSREdgeTableRefSQL(const PropertyGraphTable &edge_table, const string &edge_query,
                                 const string &alias = "") {
	if (edge_query.empty()) {
		return DuckPGQSQL::TableRef(edge_table, alias);
	}
	return "(" + edge_query + ") AS " +
	       DuckPGQSQL::Identifier(alias.empty() ? edge_table.table_name.GetIdentifierName() : alias);
}

static string CSRCountEdgeTableSQL(const PropertyGraphTable &edge_table, const string &edge_query = "") {
	std::ostringstream query;
	query << "SELECT count() FROM " << CSREdgeTableRefSQL(edge_table, edge_query) << " INNER JOIN "
	      << DuckPGQSQL::TableRef(*edge_table.source_pg_table, string("src")) << " ON "
	      << DuckPGQSQL::Column(edge_table.source_fk[0], edge_table.table_name) << " = "
	      << DuckPGQSQL::Column(edge_table.source_pk[0], string("src")) << " INNER JOIN "
	      << DuckPGQSQL::TableRef(*edge_table.destination_pg_table, string("dst")) << " ON "
	      << DuckPGQSQL::Column(edge_table.destination_fk[0], edge_table.table_name) << " = "
	      << DuckPGQSQL::Column(edge_table.destination_pk[0], string("dst"));
	return query.str();
}

//! Name of the edges CTE that feeds the undirected CSR with this id; CSR 0 keeps the historical name.
static string EdgesCTEName(int32_t csr_id) {
	return csr_id == 0 ? string("edges_cte") : "edges_cte" + std::to_string(csr_id);
}

static string CSRCountUndirectedEdgeTableSQL(int32_t csr_id = 0) {
	const auto edges_cte = EdgesCTEName(csr_id);
	std::ostringstream query;
	query << "SELECT multiply(2, count()) FROM ("
	      << "SELECT src, dst FROM " << edges_cte << " UNION BY NAME SELECT dst AS src, src AS dst FROM " << edges_cte
	      << ")";
	return query.str();
}

static string CSRDirectedCSRVertexSQL(const PropertyGraphTable &edge_table, const string &prev_binding,
                                      int32_t csr_id = 0, const string &edge_query = "") {
	std::ostringstream query;
	query << "SELECT sum(create_csr_vertex(" << csr_id << ", ("
	      << CSRCountTableSQL(*edge_table.source_pg_table, prev_binding, edge_table.source_pk[0])
	      << "), sub.dense_id, sub.cnt)) FROM (SELECT " << DuckPGQSQL::Column(string("rowid"), prev_binding)
	      << " AS dense_id, count(" << DuckPGQSQL::Column(edge_table.source_fk[0], edge_table.table_name)
	      << ") AS cnt FROM " << DuckPGQSQL::TableRef(*edge_table.source_pg_table, prev_binding) << " LEFT JOIN "
	      << CSREdgeTableRefSQL(edge_table, edge_query) << " ON "
	      << DuckPGQSQL::Column(edge_table.source_fk[0], edge_table.table_name) << " = "
	      << DuckPGQSQL::Column(edge_table.source_pk[0], prev_binding) << " GROUP BY dense_id) sub";
	return query.str();
}

static string CSRUniqueEdgesSQL(const PropertyGraphTable &edge_table, bool reverse, const string &edge_query) {
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(string("rowid"), edge_table.source_reference) << " AS dense_id, ";
	if (!reverse) {
		query << DuckPGQSQL::Column(edge_table.source_fk[0], edge_table.table_name) << " AS outgoing_edges, "
		      << DuckPGQSQL::Column(edge_table.destination_fk[0], edge_table.table_name) << " AS incoming_edges FROM "
		      << CSREdgeTableRefSQL(edge_table, edge_query) << " INNER JOIN "
		      << DuckPGQSQL::TableRef(*edge_table.source_pg_table) << " ON "
		      << DuckPGQSQL::Column(edge_table.source_fk[0], edge_table.table_name) << " = "
		      << DuckPGQSQL::Column(edge_table.source_pk[0], edge_table.source_reference);
	} else {
		query << DuckPGQSQL::Column(edge_table.destination_fk[0], edge_table.table_name) << " AS outgoing_edges, "
		      << DuckPGQSQL::Column(edge_table.source_fk[0], edge_table.table_name) << " AS incoming_edges FROM "
		      << CSREdgeTableRefSQL(edge_table, edge_query) << " INNER JOIN "
		      << DuckPGQSQL::TableRef(*edge_table.source_pg_table) << " ON "
		      << DuckPGQSQL::Column(edge_table.destination_fk[0], edge_table.table_name) << " = "
		      << DuckPGQSQL::Column(edge_table.source_pk[0], edge_table.source_reference);
	}
	return query.str();
}

static string CSRUndirectedCSRVertexSQL(const PropertyGraphTable &edge_table, const string &binding, int32_t csr_id = 0,
                                        const string &edge_query = "") {
	std::ostringstream query;
	query << "SELECT multiply(2, sum(create_csr_vertex(" << csr_id << ", ("
	      << CSRCountTableSQL(*edge_table.source_pg_table, binding, edge_table.source_pk[0])
	      << "), sub.dense_id, sub.cnt))) FROM (SELECT dense_id, count(outgoing_edges) AS cnt FROM ("
	      << CSRUniqueEdgesSQL(edge_table, false, edge_query) << " UNION BY NAME "
	      << CSRUniqueEdgesSQL(edge_table, true, edge_query) << ") unique_edges GROUP BY dense_id) sub";
	return query.str();
}

// Function to create a subquery expression for counting table entries
unique_ptr<SubqueryExpression> GetCountTable(const shared_ptr<PropertyGraphTable> &table, const string &table_alias,
                                             const Identifier &primary_key) {
	return DuckPGQSQL::ParseScalarSubquery(CSRCountTableSQL(*table, table_alias, primary_key));
}

unique_ptr<SubqueryExpression> CreateDirectedCSRVertexSubquery(const shared_ptr<PropertyGraphTable> &edge_table,
                                                               const string &prev_binding) {
	return DuckPGQSQL::ParseScalarSubquery(CSRDirectedCSRVertexSQL(*edge_table, prev_binding));
}

// Helper function to create CSR Vertex Subquery
unique_ptr<SubqueryExpression> CreateUndirectedCSRVertexSubquery(const shared_ptr<PropertyGraphTable> &edge_table,
                                                                 const string &binding) {
	return DuckPGQSQL::ParseScalarSubquery(CSRUndirectedCSRVertexSQL(*edge_table, binding));
}

// Function to create the CTE for the edges
unique_ptr<CommonTableExpressionInfo> MakeEdgesCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                                   const string &edge_query) {
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(string("rowid"), string("src_table")) << " AS src, "
	      << DuckPGQSQL::Column(string("rowid"), string("dst_table")) << " AS dst, "
	      << DuckPGQSQL::Column(string("rowid"), edge_table->table_name) << " AS edges FROM "
	      << CSREdgeTableRefSQL(*edge_table, edge_query) << " INNER JOIN "
	      << DuckPGQSQL::TableRef(*edge_table->source_pg_table, string("src_table")) << " ON "
	      << DuckPGQSQL::Column(edge_table->source_fk[0], edge_table->table_name) << " = "
	      << DuckPGQSQL::Column(edge_table->source_pk[0], string("src_table")) << " INNER JOIN "
	      << DuckPGQSQL::TableRef(*edge_table->destination_pg_table, string("dst_table")) << " ON "
	      << DuckPGQSQL::Column(edge_table->destination_fk[0], edge_table->table_name) << " = "
	      << DuckPGQSQL::Column(edge_table->destination_pk[0], string("dst_table"));
	return DuckPGQSQL::ParseCTE(query.str());
}

// Function to create the CTE for the Undirected CSR
unique_ptr<CommonTableExpressionInfo> CreateUndirectedCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                                             const unique_ptr<SelectNode> &select_node, int32_t csr_id,
                                                             const string &edge_query) {
	const auto edges_cte = EdgesCTEName(csr_id);
	if (select_node->cte_map.map.find(Identifier(edges_cte)) == select_node->cte_map.map.end()) {
		select_node->cte_map.map[Identifier(edges_cte)] = MakeEdgesCTE(edge_table, edge_query);
	}

	std::ostringstream query;
	query << "SELECT create_csr_edge(" << csr_id << ", ("
	      << CSRCountTableSQL(*edge_table->source_pg_table, edge_table->source_reference.GetIdentifierName(),
	                          edge_table->source_pk[0])
	      << "), CAST(("
	      << CSRUndirectedCSRVertexSQL(*edge_table, edge_table->source_reference.GetIdentifierName(), csr_id,
	                                   edge_query)
	      << ") AS BIGINT), (" << CSRCountUndirectedEdgeTableSQL(csr_id) << "), src, dst, edge) AS temp FROM ("
	      << "SELECT src, dst, any_value(edges) AS edge FROM ("
	      << "SELECT src, dst, edges FROM " << edges_cte << " UNION ALL SELECT dst, src, edges FROM " << edges_cte
	      << ") GROUP BY src, dst)";
	return DuckPGQSQL::ParseCTE(query.str());
}

unique_ptr<SubqueryExpression> GetCountUndirectedEdgeTable() {
	return DuckPGQSQL::ParseScalarSubquery(CSRCountUndirectedEdgeTableSQL());
}

unique_ptr<SubqueryExpression> GetCountEdgeTable(const shared_ptr<PropertyGraphTable> &edge_table) {
	return DuckPGQSQL::ParseScalarSubquery(CSRCountEdgeTableSQL(*edge_table));
}

// Function to create the CTE for the Directed CSR
unique_ptr<CommonTableExpressionInfo> CreateDirectedCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                                           const string &prev_binding, const string &edge_binding,
                                                           const string &next_binding, int32_t csr_id,
                                                           const string &edge_query, const string &weight_sql) {
	std::ostringstream query;
	query << "SELECT create_csr_edge(" << csr_id << ", ("
	      << CSRCountTableSQL(*edge_table->source_pg_table, prev_binding, edge_table->source_pk[0]) << "), CAST(("
	      << CSRDirectedCSRVertexSQL(*edge_table, prev_binding, csr_id, edge_query) << ") AS BIGINT), ("
	      << CSRCountEdgeTableSQL(*edge_table, edge_query) << "), " << DuckPGQSQL::Column(string("rowid"), prev_binding)
	      << ", " << DuckPGQSQL::Column(string("rowid"), next_binding) << ", "
	      << DuckPGQSQL::Column(string("rowid"), edge_binding);
	if (!weight_sql.empty()) {
		query << ", " << weight_sql;
	}
	query << ") AS temp FROM " << CSREdgeTableRefSQL(*edge_table, edge_query, edge_binding) << " INNER JOIN "
	      << DuckPGQSQL::TableRef(*edge_table->source_pg_table, prev_binding) << " ON "
	      << DuckPGQSQL::Column(edge_table->source_fk[0], edge_binding) << " = "
	      << DuckPGQSQL::Column(edge_table->source_pk[0], prev_binding) << " INNER JOIN "
	      << DuckPGQSQL::TableRef(*edge_table->destination_pg_table, next_binding) << " ON "
	      << DuckPGQSQL::Column(edge_table->destination_fk[0], edge_binding) << " = "
	      << DuckPGQSQL::Column(edge_table->destination_pk[0], next_binding);
	return DuckPGQSQL::ParseCTE(query.str());
}

string PathFindingSourceCountSQL(const PropertyGraphTable &edge_table) {
	return CSRCountTableSQL(*edge_table.source_pg_table, "__pgq_source", edge_table.source_pk[0]);
}

string PathFindingVertexCountSQL(const PropertyGraphTable &edge_table) {
	return "SELECT add((" + PathFindingSourceCountSQL(edge_table) + "), (" +
	       CSRCountTableSQL(*edge_table.destination_pg_table, "__pgq_destination", edge_table.destination_pk[0]) + "))";
}

// The rowid of a destination vertex, moved behind the source vertices.
static string HeterogeneousDestinationIdSQL(const PropertyGraphTable &edge_table, const string &binding) {
	return "add(" + DuckPGQSQL::Column(string("rowid"), binding) + ", (" + PathFindingSourceCountSQL(edge_table) + "))";
}

unique_ptr<CommonTableExpressionInfo>
CreateDirectedHeterogeneousCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table, const string &prev_binding,
                                  const string &edge_binding, const string &next_binding, int32_t csr_id,
                                  const string &edge_query) {
	// Only the source vertices have outgoing edges; the destination vertices keep a degree of 0.
	std::ostringstream vertex_query;
	vertex_query << "SELECT sum(create_csr_vertex(" << csr_id << ", (" << PathFindingVertexCountSQL(*edge_table)
	             << "), sub.dense_id, sub.cnt)) FROM (SELECT " << DuckPGQSQL::Column(string("rowid"), prev_binding)
	             << " AS dense_id, count(" << DuckPGQSQL::Column(edge_table->source_fk[0], edge_table->table_name)
	             << ") AS cnt FROM " << DuckPGQSQL::TableRef(*edge_table->source_pg_table, prev_binding)
	             << " LEFT JOIN " << CSREdgeTableRefSQL(*edge_table, edge_query) << " ON "
	             << DuckPGQSQL::Column(edge_table->source_fk[0], edge_table->table_name) << " = "
	             << DuckPGQSQL::Column(edge_table->source_pk[0], prev_binding) << " GROUP BY dense_id) sub";

	std::ostringstream query;
	query << "SELECT create_csr_edge(" << csr_id << ", (" << PathFindingVertexCountSQL(*edge_table) << "), CAST(("
	      << vertex_query.str() << ") AS BIGINT), (" << CSRCountEdgeTableSQL(*edge_table, edge_query) << "), "
	      << DuckPGQSQL::Column(string("rowid"), prev_binding) << ", "
	      << HeterogeneousDestinationIdSQL(*edge_table, next_binding) << ", "
	      << DuckPGQSQL::Column(string("rowid"), edge_binding) << ") AS temp FROM "
	      << CSREdgeTableRefSQL(*edge_table, edge_query, edge_binding) << " INNER JOIN "
	      << DuckPGQSQL::TableRef(*edge_table->source_pg_table, prev_binding) << " ON "
	      << DuckPGQSQL::Column(edge_table->source_fk[0], edge_binding) << " = "
	      << DuckPGQSQL::Column(edge_table->source_pk[0], prev_binding) << " INNER JOIN "
	      << DuckPGQSQL::TableRef(*edge_table->destination_pg_table, next_binding) << " ON "
	      << DuckPGQSQL::Column(edge_table->destination_fk[0], edge_binding) << " = "
	      << DuckPGQSQL::Column(edge_table->destination_pk[0], next_binding);
	return DuckPGQSQL::ParseCTE(query.str());
}

unique_ptr<CommonTableExpressionInfo>
CreateUndirectedHeterogeneousCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                    const unique_ptr<SelectNode> &select_node, int32_t csr_id,
                                    const string &edge_query) {
	const auto edges_cte = EdgesCTEName(csr_id);
	if (select_node->cte_map.map.find(Identifier(edges_cte)) == select_node->cte_map.map.end()) {
		std::ostringstream edges_query;
		edges_query << "SELECT " << DuckPGQSQL::Column(string("rowid"), string("src_table")) << " AS src, "
		            << HeterogeneousDestinationIdSQL(*edge_table, "dst_table") << " AS dst, "
		            << DuckPGQSQL::Column(string("rowid"), edge_table->table_name) << " AS edges FROM "
		            << CSREdgeTableRefSQL(*edge_table, edge_query) << " INNER JOIN "
		            << DuckPGQSQL::TableRef(*edge_table->source_pg_table, string("src_table")) << " ON "
		            << DuckPGQSQL::Column(edge_table->source_fk[0], edge_table->table_name) << " = "
		            << DuckPGQSQL::Column(edge_table->source_pk[0], string("src_table")) << " INNER JOIN "
		            << DuckPGQSQL::TableRef(*edge_table->destination_pg_table, string("dst_table")) << " ON "
		            << DuckPGQSQL::Column(edge_table->destination_fk[0], edge_table->table_name) << " = "
		            << DuckPGQSQL::Column(edge_table->destination_pk[0], string("dst_table"));
		select_node->cte_map.map[Identifier(edges_cte)] = DuckPGQSQL::ParseCTE(edges_query.str());
	}

	// Every vertex of either table gets the number of distinct neighbours over both directions. The source and
	// destination ranges do not overlap, so an edge and its reverse never coincide. Doubled like the edge count of
	// CSRCountUndirectedEdgeTableSQL, which it is compared with.
	std::ostringstream vertex_query;
	vertex_query
	    << "SELECT multiply(2, sum(create_csr_vertex(" << csr_id << ", (" << PathFindingVertexCountSQL(*edge_table)
	    << "), sub.dense_id, sub.cnt))) FROM (SELECT src AS dense_id, count() AS cnt FROM (SELECT src, dst FROM "
	    << edges_cte << " UNION SELECT dst AS src, src AS dst FROM " << edges_cte << ") GROUP BY src) sub";

	std::ostringstream query;
	query << "SELECT create_csr_edge(" << csr_id << ", (" << PathFindingVertexCountSQL(*edge_table) << "), CAST(("
	      << vertex_query.str() << ") AS BIGINT), (" << CSRCountUndirectedEdgeTableSQL(csr_id)
	      << "), src, dst, edge) AS temp FROM ("
	      << "SELECT src, dst, any_value(edges) AS edge FROM ("
	      << "SELECT src, dst, edges FROM " << edges_cte << " UNION ALL SELECT dst, src, edges FROM " << edges_cte
	      << ") GROUP BY src, dst)";
	return DuckPGQSQL::ParseCTE(query.str());
}

// Function to create a subquery for counting with CTE
unique_ptr<SubqueryRef> CreateCountCTESubquery() {
	return DuckPGQSQL::ParseSubqueryRef("SELECT multiply(0, count(csr_cte.temp)) AS temp FROM csr_cte", "__x");
}

} // namespace duckdb
