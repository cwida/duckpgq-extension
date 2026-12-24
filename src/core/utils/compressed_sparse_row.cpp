#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

namespace duckdb {

const int64_t *CSR::Offsets() const {
	static_assert(sizeof(atomic<int64_t>) == sizeof(int64_t) && std::atomic<int64_t>::is_always_lock_free,
	              "the offsets of a complete CSR are read as plain int64_t");
	return reinterpret_cast<const int64_t *>(v.get());
}

void CSR::InitializeWithoutEdges() {
	D_ASSERT(initialized_v && !initialized_e);
	// The degrees of v may count edges whose other end has no vertex; none of them was inserted
	std::fill(v.get(), v.get() + vsize, 0);
	initialized_e = true;
}

CSRWeightType CSR::WeightType() const {
	if (!initialized_w) {
		return CSRWeightType::UNWEIGHTED;
	}
	if (!w.empty()) {
		return CSRWeightType::INT64;
	}
	if (!w_double.empty()) {
		return CSRWeightType::DOUBLE;
	}
	throw InternalException("Corrupted weight vector");
}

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
		for (idx_t i = 0; i < VertexCount(); i++) {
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

//! left_alias.left_keys[i] = right_alias.right_keys[i] for every key column
static string KeyJoinSQL(const vector<Identifier> &left_keys, const string &left_alias,
                         const vector<Identifier> &right_keys, const string &right_alias) {
	if (left_keys.size() != right_keys.size()) {
		throw BinderException("Vertex columns and edge columns size mismatch");
	}
	vector<string> equalities;
	for (idx_t i = 0; i < left_keys.size(); i++) {
		equalities.push_back(DuckPGQSQL::Column(left_keys[i], left_alias) + " = " +
		                     DuckPGQSQL::Column(right_keys[i], right_alias));
	}
	return StringUtil::Join(equalities, " AND ");
}

string EdgeEndpointsJoinSQL(const PropertyGraphTable &edge_table, const string &edge_query, const string &edge_alias,
                            const string &source_alias, const string &destination_alias) {
	return CSREdgeTableRefSQL(edge_table, edge_query, edge_alias) + " INNER JOIN " +
	       DuckPGQSQL::TableRef(*edge_table.source_pg_table, source_alias) + " ON " +
	       KeyJoinSQL(edge_table.source_fk, edge_alias, edge_table.source_pk, source_alias) + " INNER JOIN " +
	       DuckPGQSQL::TableRef(*edge_table.destination_pg_table, destination_alias) + " ON " +
	       KeyJoinSQL(edge_table.destination_fk, edge_alias, edge_table.destination_pk, destination_alias);
}

//! The name under which the CSR builders refer to the edge table when they do not get a binding for it.
static string EdgeTableAlias(const PropertyGraphTable &edge_table) {
	return edge_table.table_name.GetIdentifierName();
}

//! SELECT query for the out-degree of every source vertex (named [vertex_binding]): its rowid as dense_id and the
//! number of edges that leave it as cnt. Vertices without edges count 0.
static string CSROutDegreeSQL(const PropertyGraphTable &edge_table, const string &vertex_binding,
                              const string &edge_query) {
	const auto edge_alias = EdgeTableAlias(edge_table);
	return "SELECT " + DuckPGQSQL::Column(string("rowid"), vertex_binding) + " AS dense_id, count(" +
	       DuckPGQSQL::Column(edge_table.source_fk[0], edge_alias) + ") AS cnt FROM " +
	       DuckPGQSQL::TableRef(*edge_table.source_pg_table, vertex_binding) + " LEFT JOIN " +
	       CSREdgeTableRefSQL(edge_table, edge_query) + " ON " +
	       KeyJoinSQL(edge_table.source_fk, edge_alias, edge_table.source_pk, vertex_binding) + " GROUP BY dense_id";
}

static string CSRCountEdgeTableSQL(const PropertyGraphTable &edge_table, const string &edge_query = "") {
	return "SELECT count() FROM " +
	       EdgeEndpointsJoinSQL(edge_table, edge_query, EdgeTableAlias(edge_table), "src", "dst");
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
	      << DuckPGQSQL::CountTable(*edge_table.source_pg_table, prev_binding, edge_table.source_pk[0])
	      << "), sub.dense_id, sub.cnt)) FROM (" << CSROutDegreeSQL(edge_table, prev_binding, edge_query) << ") sub";
	return query.str();
}

// The rowid of a destination vertex, moved behind the source vertices.
static string HeterogeneousDestinationIdSQL(const PropertyGraphTable &edge_table, const string &binding) {
	return "add(" + DuckPGQSQL::Column(string("rowid"), binding) + ", (" + PathFindingSourceCountSQL(edge_table) + "))";
}

//! SELECT query for the pairs of a source vertex (its rowid as dense_id) and the key of a neighbour (columns
//! neighbour_<i>) over the edges that leave it, or with [reverse] of a destination vertex over the edges that enter
//! it. Each edge is joined to the vertex of one end only, so that an edge whose other end does not resolve still
//! counts here and makes the degrees differ from the edge count. With [heterogeneous] the destination vertices are
//! numbered behind the source vertices.
static string CSRUniqueEdgesSQL(const PropertyGraphTable &edge_table, bool reverse, const string &edge_query,
                                bool heterogeneous) {
	const auto edge_alias = EdgeTableAlias(edge_table);
	const auto &vertex_table = reverse ? *edge_table.destination_pg_table : *edge_table.source_pg_table;
	const auto vertex_alias =
	    (reverse ? edge_table.destination_reference : edge_table.source_reference).GetIdentifierName();
	const auto &vertex_pk = reverse ? edge_table.destination_pk : edge_table.source_pk;
	const auto &vertex_fk = reverse ? edge_table.destination_fk : edge_table.source_fk;
	const auto &neighbour_fk = reverse ? edge_table.source_fk : edge_table.destination_fk;
	const auto dense_id = reverse && heterogeneous ? HeterogeneousDestinationIdSQL(edge_table, vertex_alias)
	                                               : DuckPGQSQL::Column(string("rowid"), vertex_alias);
	std::ostringstream query;
	query << "SELECT " << dense_id << " AS dense_id";
	for (idx_t i = 0; i < neighbour_fk.size(); i++) {
		query << ", " << DuckPGQSQL::Column(neighbour_fk[i], edge_alias) << " AS "
		      << DuckPGQSQL::Identifier("neighbour_" + std::to_string(i));
	}
	query << " FROM " << CSREdgeTableRefSQL(edge_table, edge_query) << " INNER JOIN "
	      << DuckPGQSQL::TableRef(vertex_table) << " ON " << KeyJoinSQL(vertex_fk, edge_alias, vertex_pk, vertex_alias);
	return query.str();
}

//! SELECT query for the undirected degree of every vertex with edges (dense_id, cnt): its number of distinct
//! neighbours over both directions.
static string CSRUndirectedDegreeSQL(const PropertyGraphTable &edge_table, const string &edge_query,
                                     bool heterogeneous) {
	return "SELECT dense_id, count() AS cnt FROM (" + CSRUniqueEdgesSQL(edge_table, false, edge_query, heterogeneous) +
	       " UNION BY NAME " + CSRUniqueEdgesSQL(edge_table, true, edge_query, heterogeneous) +
	       ") unique_edges GROUP BY dense_id";
}

//! SELECT query for the undirected degree of every vertex (dense_id, cnt), 0 for a vertex without edges. Every vertex
//! passes through create_csr_vertex this way, so that the CSR exists also when no edge row reaches create_csr_edge.
//! With [heterogeneous] the vertices of both tables, the destination vertices numbered behind the source vertices.
static string CSRUndirectedVertexDegreeSQL(const PropertyGraphTable &edge_table, const string &edge_query,
                                           bool heterogeneous) {
	const string vertex_alias = "__pgq_vertex";
	std::ostringstream vertex_ids;
	vertex_ids << "SELECT " << DuckPGQSQL::Column(string("rowid"), vertex_alias) << " AS dense_id FROM "
	           << DuckPGQSQL::TableRef(*edge_table.source_pg_table, vertex_alias);
	if (heterogeneous) {
		vertex_ids << " UNION ALL SELECT " << HeterogeneousDestinationIdSQL(edge_table, vertex_alias)
		           << " AS dense_id FROM " << DuckPGQSQL::TableRef(*edge_table.destination_pg_table, vertex_alias);
	}
	return "SELECT vertex_ids.dense_id, coalesce(degree.cnt, 0) AS cnt FROM (" + vertex_ids.str() +
	       ") vertex_ids LEFT JOIN (" + CSRUndirectedDegreeSQL(edge_table, edge_query, heterogeneous) +
	       ") degree ON degree.dense_id = vertex_ids.dense_id";
}

static string CSRUndirectedCSRVertexSQL(const PropertyGraphTable &edge_table, const string &binding, int32_t csr_id = 0,
                                        const string &edge_query = "") {
	std::ostringstream query;
	query << "SELECT multiply(2, sum(create_csr_vertex(" << csr_id << ", ("
	      << DuckPGQSQL::CountTable(*edge_table.source_pg_table, binding, edge_table.source_pk[0])
	      << "), sub.dense_id, sub.cnt))) FROM (" << CSRUndirectedVertexDegreeSQL(edge_table, edge_query, false)
	      << ") sub";
	return query.str();
}

//! The query of a CSR CTE, one row: create_csr_edge(csr_id, vertex count, degree sum, edge count, [edge_arguments]) for
//! every row of [edges_from]. [vertex_query] builds the vertices with create_csr_vertex and returns the degree sum.
//! The optimizer drops the SELECT over the edges, with every subquery in it, when the statistics prove that no edge
//! joins. The create_csr_vertex over the count, which always has a row and runs last, creates the CSR also then.
static string CSRQuerySQL(int32_t csr_id, const string &vertex_count_query, const string &vertex_query,
                          const string &edge_count_query, const string &edge_arguments, const string &edges_from) {
	const auto id = std::to_string(csr_id);
	return "SELECT create_csr_vertex(" + id + ", (" + vertex_count_query +
	       "), count(edges.temp)) AS temp FROM (SELECT create_csr_edge(" + id + ", (" + vertex_count_query +
	       "), CAST((" + vertex_query + ") AS BIGINT), (" + edge_count_query + "), " + edge_arguments +
	       ") AS temp FROM " + edges_from + ") AS edges";
}

//! FROM item for the edges (src, dst, edge) of an undirected CSR: those of [edges_cte] in both directions, one per pair
//! of vertices.
static string CSRUndirectedEdgesSQL(const string &edges_cte) {
	return "(SELECT src, dst, any_value(edges) AS edge FROM (SELECT src, dst, edges FROM " + edges_cte +
	       " UNION ALL SELECT dst, src, edges FROM " + edges_cte + ") GROUP BY src, dst)";
}

// Function to create a subquery expression for counting table entries
unique_ptr<SubqueryExpression> GetCountTable(const shared_ptr<PropertyGraphTable> &table, const string &table_alias,
                                             const Identifier &primary_key) {
	return DuckPGQSQL::ParseScalarSubquery(DuckPGQSQL::CountTable(*table, table_alias, primary_key));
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
	      << EdgeEndpointsJoinSQL(*edge_table, edge_query, EdgeTableAlias(*edge_table), "src_table", "dst_table");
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

	const auto &vertex_binding = edge_table->source_reference.GetIdentifierName();
	return DuckPGQSQL::ParseCTE(CSRQuerySQL(
	    csr_id, DuckPGQSQL::CountTable(*edge_table->source_pg_table, vertex_binding, edge_table->source_pk[0]),
	    CSRUndirectedCSRVertexSQL(*edge_table, vertex_binding, csr_id, edge_query),
	    CSRCountUndirectedEdgeTableSQL(csr_id), "src, dst, edge", CSRUndirectedEdgesSQL(edges_cte)));
}

unique_ptr<TableRef> CreateUndirectedAlgorithmQuery(ClientContext &context, const TableFunctionBindInput &input,
                                                    const string &function_name, const string &column_name,
                                                    const string &alias, const string &extra_arguments) {
	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, input, function_name);

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto select_node = CreateSelectNode(edge_pg_entry, function_name, column_name, csr_id, extra_arguments);

	auto cte = CreateUndirectedCSRCTE(edge_pg_entry, select_node, csr_id);
	return CreateTableFunctionSubquery(std::move(select_node), std::move(cte), "csr_cte", alias);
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
	auto edge_arguments = DuckPGQSQL::Column(string("rowid"), prev_binding) + ", " +
	                      DuckPGQSQL::Column(string("rowid"), next_binding) + ", " +
	                      DuckPGQSQL::Column(string("rowid"), edge_binding);
	if (!weight_sql.empty()) {
		edge_arguments += ", " + weight_sql;
	}
	return DuckPGQSQL::ParseCTE(CSRQuerySQL(
	    csr_id, DuckPGQSQL::CountTable(*edge_table->source_pg_table, prev_binding, edge_table->source_pk[0]),
	    CSRDirectedCSRVertexSQL(*edge_table, prev_binding, csr_id, edge_query),
	    CSRCountEdgeTableSQL(*edge_table, edge_query), edge_arguments,
	    EdgeEndpointsJoinSQL(*edge_table, edge_query, edge_binding, prev_binding, next_binding)));
}

unique_ptr<TableRef> CreateDirectedAlgorithmQuery(ClientContext &context, const TableFunctionBindInput &input,
                                                  const string &function_name, const string &column_name,
                                                  const string &alias, const string &extra_arguments) {
	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, input, function_name);

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto select_node = CreateSelectNode(edge_pg_entry, function_name, column_name, csr_id, extra_arguments);

	auto cte = CreateDirectedCSRCTE(edge_pg_entry, "src", "edge", "dst", csr_id);
	return CreateTableFunctionSubquery(std::move(select_node), std::move(cte), "csr_cte", alias);
}

string PathFindingSourceCountSQL(const PropertyGraphTable &edge_table) {
	return DuckPGQSQL::CountTable(*edge_table.source_pg_table, "__pgq_source", edge_table.source_pk[0]);
}

string PathFindingVertexCountSQL(const PropertyGraphTable &edge_table) {
	return "SELECT add((" + PathFindingSourceCountSQL(edge_table) + "), (" +
	       DuckPGQSQL::CountTable(*edge_table.destination_pg_table, "__pgq_destination", edge_table.destination_pk[0]) +
	       "))";
}

unique_ptr<CommonTableExpressionInfo>
CreateDirectedHeterogeneousCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table, const string &prev_binding,
                                  const string &edge_binding, const string &next_binding, int32_t csr_id,
                                  const string &edge_query) {
	// Only the source vertices have outgoing edges; the destination vertices keep a degree of 0.
	std::ostringstream vertex_query;
	vertex_query << "SELECT sum(create_csr_vertex(" << csr_id << ", (" << PathFindingVertexCountSQL(*edge_table)
	             << "), sub.dense_id, sub.cnt)) FROM (" << CSROutDegreeSQL(*edge_table, prev_binding, edge_query)
	             << ") sub";

	const auto edge_arguments = DuckPGQSQL::Column(string("rowid"), prev_binding) + ", " +
	                            HeterogeneousDestinationIdSQL(*edge_table, next_binding) + ", " +
	                            DuckPGQSQL::Column(string("rowid"), edge_binding);
	return DuckPGQSQL::ParseCTE(
	    CSRQuerySQL(csr_id, PathFindingVertexCountSQL(*edge_table), vertex_query.str(),
	                CSRCountEdgeTableSQL(*edge_table, edge_query), edge_arguments,
	                EdgeEndpointsJoinSQL(*edge_table, edge_query, edge_binding, prev_binding, next_binding)));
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
		            << EdgeEndpointsJoinSQL(*edge_table, edge_query, EdgeTableAlias(*edge_table), "src_table",
		                                    "dst_table");
		select_node->cte_map.map[Identifier(edges_cte)] = DuckPGQSQL::ParseCTE(edges_query.str());
	}

	// Every vertex of either table gets the number of distinct neighbours over both directions. The source and
	// destination ranges do not overlap, so an edge and its reverse never coincide. Doubled like the edge count of
	// CSRCountUndirectedEdgeTableSQL, which it is compared with.
	std::ostringstream vertex_query;
	vertex_query << "SELECT multiply(2, sum(create_csr_vertex(" << csr_id << ", ("
	             << PathFindingVertexCountSQL(*edge_table) << "), sub.dense_id, sub.cnt))) FROM ("
	             << CSRUndirectedVertexDegreeSQL(*edge_table, edge_query, true) << ") sub";

	return DuckPGQSQL::ParseCTE(CSRQuerySQL(csr_id, PathFindingVertexCountSQL(*edge_table), vertex_query.str(),
	                                        CSRCountUndirectedEdgeTableSQL(csr_id), "src, dst, edge",
	                                        CSRUndirectedEdgesSQL(edges_cte)));
}

} // namespace duckdb
