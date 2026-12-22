//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/compressed_sparse_row.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/function/function.hpp"
#include "duckdb/function/scalar_function.hpp"

#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"

#include "duckpgq/parser/property_graph_table.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"

namespace duckdb {

//! The kind of weights a CSR holds; the values are those csr_get_w_type returns.
enum class CSRWeightType : int32_t {
	UNWEIGHTED = 0,
	INT64 = 1,  //! weights in w
	DOUBLE = 2, //! weights in w_double
};

class CSR {
public:
	explicit CSR(ClientContext &context) : memory(context) {
	}
	~CSR() {
		delete[] v;
	}

	//! The bytes of v, e, edge_ids and the weights, counted against memory_limit.
	DuckPGQMemoryReservation memory;

	atomic<int64_t> *v {};

	vector<int64_t> e;
	vector<int64_t> edge_ids;

	vector<int64_t> w;
	vector<double> w_double;

	bool initialized_v = false;
	bool initialized_e = false;
	bool initialized_w = false;

	//! The number of entries of v: the vertex count plus two padding entries.
	size_t vsize {};

	//! The number of vertices of the CSR, without the padding entries of v.
	idx_t VertexCount() const {
		return vsize - 2;
	}

	//! Whether id names a vertex of the CSR; ids outside it, padding entries included, must not index v.
	bool IsVertex(int64_t id) const {
		return id >= 0 && static_cast<idx_t>(id) < VertexCount();
	}

	//! Completes a CSR whose vertices are built but that no edge was inserted into: every vertex gets degree 0.
	void InitializeWithoutEdges();

	//! Which of w and w_double holds the weights, if any.
	CSRWeightType WeightType() const;

	string ToString() const;
};

struct CSRFunctionData : FunctionData {
	CSRFunctionData(ClientContext &context, int32_t id, const LogicalType &weight_type);
	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
	static unique_ptr<FunctionData> CSRVertexBind(BindScalarFunctionInput &input);
	static unique_ptr<FunctionData> CSREdgeBind(BindScalarFunctionInput &input);
	static unique_ptr<FunctionData> CSRBind(BindScalarFunctionInput &input);

	ClientContext &context;
	const int32_t id;
	const LogicalType weight_type;
};

//! SELECT query for the rows of [edge_table] (named [edge_binding]) that satisfy [filter], with their rowid as a
//! column; empty when there is no filter. Passed as edge_query below, it builds the CSR over these edges only.
string CSRFilteredEdgesSQL(const PropertyGraphTable &edge_table, const string &edge_binding, const string &filter);

//! FROM items that join every edge of [edge_table] (named [edge_alias]; the edges of [edge_query] when it is not empty)
//! to its source vertex (named [source_alias]) and destination vertex (named [destination_alias]) on all key columns.
string EdgeEndpointsJoinSQL(const PropertyGraphTable &edge_table, const string &edge_query, const string &edge_alias,
                            const string &source_alias, const string &destination_alias);

// CSR BindReplace functions. csr_id is the id passed to create_csr_vertex/create_csr_edge; every CSR of a query takes
// its own id from DuckPGQState::NextCSRId. The undirected CSR also adds an edges CTE to select_node, named per id. A
// non-empty edge_query (see CSRFilteredEdgesSQL) takes the place of the edge table.
unique_ptr<CommonTableExpressionInfo> CreateUndirectedCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                                             const unique_ptr<SelectNode> &select_node, int32_t csr_id,
                                                             const string &edge_query = "");
//! The query of the graph algorithm [function_name] over an undirected CSR: the input checked by
//! ValidateVertexAndEdgeTable, a CSR with its own id, and every source vertex's key with
//! [function_name](csr_id, rowid[, extra_arguments]) AS [column_name], as a subquery named [alias].
unique_ptr<TableRef> CreateUndirectedAlgorithmQuery(ClientContext &context, const TableFunctionBindInput &input,
                                                    const string &function_name, const string &column_name,
                                                    const string &alias, const string &extra_arguments = "");
// A non-empty weight_sql (an expression over edge_binding of type BIGINT or DOUBLE) gives every edge that weight.
unique_ptr<CommonTableExpressionInfo> CreateDirectedCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                                           const string &prev_binding, const string &edge_binding,
                                                           const string &next_binding, int32_t csr_id,
                                                           const string &edge_query = "",
                                                           const string &weight_sql = "");
//! The query of the graph algorithm [function_name] over the directed CSR of the edge table, built like
//! CreateUndirectedAlgorithmQuery.
unique_ptr<TableRef> CreateDirectedAlgorithmQuery(ClientContext &context, const TableFunctionBindInput &input,
                                                  const string &function_name, const string &column_name,
                                                  const string &alias);

// Path-finding over an edge table between two different vertex tables numbers the vertices of both tables in one
// range: a source vertex keeps its rowid, a destination vertex gets count(source table) + its rowid.
//! SELECT query for the number of source vertices (the offset of the destination vertices).
string PathFindingSourceCountSQL(const PropertyGraphTable &edge_table);
//! SELECT query for the number of vertices of the CSR: source plus destination vertices.
string PathFindingVertexCountSQL(const PropertyGraphTable &edge_table);
unique_ptr<CommonTableExpressionInfo>
CreateDirectedHeterogeneousCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table, const string &prev_binding,
                                  const string &edge_binding, const string &next_binding, int32_t csr_id,
                                  const string &edge_query = "");
unique_ptr<CommonTableExpressionInfo>
CreateUndirectedHeterogeneousCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                    const unique_ptr<SelectNode> &select_node, int32_t csr_id,
                                    const string &edge_query = "");

// Helper functions
unique_ptr<CommonTableExpressionInfo> MakeEdgesCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                                   const string &edge_query = "");
unique_ptr<SubqueryExpression> CreateDirectedCSRVertexSubquery(const shared_ptr<PropertyGraphTable> &edge_table,
                                                               const string &binding);
unique_ptr<SubqueryExpression> CreateUndirectedCSRVertexSubquery(const shared_ptr<PropertyGraphTable> &edge_table,
                                                                 const string &binding);
unique_ptr<SubqueryExpression> GetCountTable(const shared_ptr<PropertyGraphTable> &table, const string &table_alias,
                                             const Identifier &primary_key);
unique_ptr<SubqueryExpression> GetCountUndirectedEdgeTable();
unique_ptr<SubqueryExpression> GetCountEdgeTable(const shared_ptr<PropertyGraphTable> &edge_table);

} // namespace duckdb
