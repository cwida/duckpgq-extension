#pragma once
#include "duckpgq_state.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"

namespace duckdb {

class TableCatalogEntry;
class BindScalarFunctionInput;
struct TableFunctionBindInput;

// MS-BFS lanes per wave. A working set holds three bitmaps of this width per vertex (96 bytes at 256), and the sweep
// of a level is memory bound, so a wider wave serves more sources per pass at more bytes per vertex. A build may
// override the width (cmake -DDUCKPGQ_LANE_LIMIT=128|512)
#ifndef LANE_LIMIT
#define LANE_LIMIT 256
#endif
#define VISIT_SIZE_DIVISOR 2
#define BUCKET_COUNT       256U
#define BUCKET_MASK        (BUCKET_COUNT - 1)

// Function to get DuckPGQState from ClientContext
shared_ptr<DuckPGQState> GetDuckPGQState(ClientContext &context, bool throw_error_not_found = false);
//! The CSR id in the first argument of a CSR scalar function, which must be a constant that is not NULL. The CSR is
//! registered to be dropped at the end of the query.
int32_t BindCSRId(BindScalarFunctionInput &input);
//! The value of argument [index] of the scalar function [function_name] in its bind. Throws an InvalidInputException
//! naming the function and [argument_name] when the argument is not a constant.
Value BindConstantArgument(BindScalarFunctionInput &input, idx_t index, const string &function_name,
                           const string &argument_name);
//! The catalog entry of the table an element table refers to, or null when nothing has its name. Throws a
//! CatalogException when the name is not a table (e.g. a view), a BinderException when its catalog does not exist.
optional_ptr<TableCatalogEntry> GetPropertyGraphTableEntry(ClientContext &context, const PropertyGraphTable &table);
//! The entry [name] resolves to in a lookup of [type], or null when there is none: also when its catalog does not exist
optional_ptr<CatalogEntry> TryGetCatalogEntry(ClientContext &context, CatalogType type, const QualifiedName &name);
//! The table [name] resolves to, or null when there is none: also when it is a view or its catalog does not exist
optional_ptr<TableCatalogEntry> TryGetTableEntry(ClientContext &context, const QualifiedName &name);
//! TryGetTableEntry for the table an element table refers to
optional_ptr<TableCatalogEntry> TryGetPropertyGraphTableEntry(ClientContext &context, const PropertyGraphTable &table);
//! The VARCHAR argument [index] of the table function [function_name]. Throws an InvalidInputException naming the
//! function and [argument_name] when it is NULL.
string GetStringArgument(const TableFunctionBindInput &input, idx_t index, const string &function_name,
                         const string &argument_name);
//! The named parameter [name] of a table function, cast to the type of [default_value], or [default_value] when it is
//! not given
Value GetNamedParameter(const TableFunctionBindInput &input, const string &name, const Value &default_value);
//! The input of the graph algorithm [function_name]: the edge table labelled by its third argument in the property
//! graph named by its first (qualified or not), checked to have the vertex table labelled by its second argument as
//! both its source and its destination. Throws an InvalidInputException when one of the three arguments is NULL, a
//! BinderException when any of them does not exist or the edge table has an endpoint in another vertex table.
shared_ptr<PropertyGraphTable> ValidateVertexAndEdgeTable(ClientContext &context, const TableFunctionBindInput &input,
                                                          const string &function_name);
//! ValidateVertexAndEdgeTable for a single-source algorithm whose source vertex key is argument [source_index]. Throws
//! an InvalidInputException when the source is NULL, after the checks of the three other arguments.
shared_ptr<PropertyGraphTable> ValidateSingleSourceEdgeTable(ClientContext &context,
                                                             const TableFunctionBindInput &input,
                                                             const string &function_name, idx_t source_index);
//! Scalar subquery of the rowid of the vertex of [vertex_table] whose [key] equals [source]; NULL when there is none
string SourceVertexRowidSQL(const PropertyGraphTable &vertex_table, const Identifier &key, const Value &source);
//! A column of an algorithm's result: [function_name](csr_id, rowid[, extra_arguments]) AS [alias]
struct AlgorithmColumn {
	string function_name;
	string alias;
};
//! SELECT of every source vertex's key and [function_name](csr_id, rowid[, extra_arguments]) AS [function_alias], made
//! to depend on the CSR CTE csr_cte
unique_ptr<SelectNode> CreateSelectNode(const shared_ptr<PropertyGraphTable> &edge_pg_entry,
                                        const string &function_name, const string &function_alias, int32_t csr_id,
                                        const string &extra_arguments = "");
//! CreateSelectNode with one column per entry of [columns], each called with the same arguments
unique_ptr<SelectNode> CreateSelectNode(const shared_ptr<PropertyGraphTable> &edge_pg_entry,
                                        const vector<AlgorithmColumn> &columns, int32_t csr_id,
                                        const string &extra_arguments = "");
unique_ptr<TableRef> CreateTableFunctionSubquery(unique_ptr<SelectNode> select_node,
                                                 unique_ptr<CommonTableExpressionInfo> cte, const string &cte_name,
                                                 const string &alias);
unique_ptr<BaseTableRef> CreateBaseTableRef(const string &table_name, const string &alias = "");
unique_ptr<ColumnRefExpression> CreateColumnRefExpression(const string &column_name, const string &table_name = "",
                                                          const string &alias = "");
unique_ptr<ColumnRefExpression> CreateColumnRefExpression(const Identifier &column_name, const string &table_name = "",
                                                          const string &alias = "");

//! Whether [vertex] is a vertex of a CSR with [v_size] vertices, i.e. lies in [0, v_size)
inline bool IsCSRVertex(int64_t vertex, int64_t v_size) {
	return vertex >= 0 && vertex < v_size;
}

//! The value of the vertex with the given rowid, none for a rowid that is not a vertex
template <class T>
optional<T> LookUpVertexValue(int64_t rowid, const vector<T> &values) {
	if (rowid < 0 || rowid >= NumericCast<int64_t>(values.size())) {
		return nullopt;
	}
	return values[NumericCast<idx_t>(rowid)];
}

//! Writes to result [project] of the value of the vertex of each rowid in rowids, NULL for a NULL rowid or one that is
//! not a vertex
template <class R, class T, class PROJECT>
void LookUpVertexValues(const Vector &rowids, idx_t count, const vector<T> &values, Vector &result, PROJECT project) {
	UnaryExecutor::Execute<int64_t, R>(rowids, result, count, [&](int64_t rowid) -> optional<R> {
		auto value = LookUpVertexValue(rowid, values);
		if (!value) {
			return nullopt;
		}
		return project(*value);
	});
}

//! Writes to result the value of the vertex of each rowid in rowids, NULL for a NULL rowid or one that is not a vertex
template <class T>
void LookUpVertexValues(const Vector &rowids, idx_t count, const vector<T> &values, Vector &result) {
	LookUpVertexValues<T>(rowids, count, values, result, [](const T &value) { return value; });
}

} // namespace duckdb
