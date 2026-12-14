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

#define LANE_LIMIT         512
#define VISIT_SIZE_DIVISOR 2

// Function to get DuckPGQState from ClientContext
shared_ptr<DuckPGQState> GetDuckPGQState(ClientContext &context, bool throw_error_not_found = false);
//! The catalog entry of the table a property graph table refers to, or null when it is not a table (e.g. a view)
optional_ptr<TableCatalogEntry> GetPropertyGraphTableEntry(ClientContext &context, const PropertyGraphTable &table);
CreatePropertyGraphInfo *GetPropertyGraphInfo(const shared_ptr<DuckPGQState> &duckpgq_state, const string &pg_name);
shared_ptr<PropertyGraphTable> ValidateSourceNodeAndEdgeTable(CreatePropertyGraphInfo *pg_info,
                                                              const std::string &node_table,
                                                              const std::string &edge_table);
unique_ptr<SelectNode> CreateSelectNode(const shared_ptr<PropertyGraphTable> &edge_pg_entry,
                                        const string &function_name, const string &function_alias,
                                        const string &extra_arguments = "");
unique_ptr<TableRef> CreateTableFunctionSubquery(unique_ptr<SelectNode> select_node,
                                                 unique_ptr<CommonTableExpressionInfo> cte, const string &cte_name,
                                                 const string &alias);
unique_ptr<BaseTableRef> CreateBaseTableRef(const string &table_name, const string &alias = "");
unique_ptr<ColumnRefExpression> CreateColumnRefExpression(const string &column_name, const string &table_name = "",
                                                          const string &alias = "");

//! Writes to result the value of the vertex of each rowid in rowids, NULL for a NULL rowid or one that is not a vertex
template <class T>
void LookUpVertexValues(const Vector &rowids, idx_t count, const vector<T> &values, Vector &result) {
	auto vertex_count = NumericCast<int64_t>(values.size());
	UnaryExecutor::Execute<int64_t, T>(rowids, result, count, [&](int64_t rowid) -> optional<T> {
		if (rowid < 0 || rowid >= vertex_count) {
			return nullopt;
		}
		return values[NumericCast<idx_t>(rowid)];
	});
}

} // namespace duckdb
