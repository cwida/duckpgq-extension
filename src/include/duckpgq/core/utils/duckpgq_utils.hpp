#pragma once
#include "duckpgq_state.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref.hpp"

namespace duckdb {

class TableCatalogEntry;

#define LANE_LIMIT         512
#define VISIT_SIZE_DIVISOR 2

// Function to get DuckPGQState from ClientContext
shared_ptr<DuckPGQState> GetDuckPGQState(ClientContext &context, bool throw_error_not_found = false);
//! The catalog entry of the table an element table refers to, or null when nothing has its name. Throws a
//! CatalogException when the name is not a table (e.g. a view), a BinderException when its catalog does not exist.
optional_ptr<TableCatalogEntry> GetPropertyGraphTableEntry(ClientContext &context, const PropertyGraphTable &table);
//! The table [name] resolves to, or null when there is none: also when it is a view or its catalog does not exist
optional_ptr<TableCatalogEntry> TryGetTableEntry(ClientContext &context, const QualifiedName &name);
//! TryGetTableEntry for the table an element table refers to
optional_ptr<TableCatalogEntry> TryGetPropertyGraphTableEntry(ClientContext &context, const PropertyGraphTable &table);
//! The edge table [edge_label] of the property graph [graph_name] (qualified or not), checked to have the vertex table
//! [node_label] as its source: the input of a graph algorithm. Throws a BinderException when any of them does not
//! exist.
shared_ptr<PropertyGraphTable> ValidateSourceNodeAndEdgeTable(ClientContext &context, const string &graph_name,
                                                              const string &node_label, const string &edge_label);
//! SELECT of every source vertex's key and [function_name](csr_id, rowid) AS [function_alias], made to depend on the
//! CSR CTE csr_cte
unique_ptr<SelectNode> CreateSelectNode(const shared_ptr<PropertyGraphTable> &edge_pg_entry,
                                        const string &function_name, const string &function_alias, int32_t csr_id);
unique_ptr<TableRef> CreateTableFunctionSubquery(unique_ptr<SelectNode> select_node,
                                                 unique_ptr<CommonTableExpressionInfo> cte, const string &cte_name,
                                                 const string &alias);
unique_ptr<BaseTableRef> CreateBaseTableRef(const string &table_name, const string &alias = "");
unique_ptr<ColumnRefExpression> CreateColumnRefExpression(const string &column_name, const string &table_name = "",
                                                          const string &alias = "");
unique_ptr<ColumnRefExpression> CreateColumnRefExpression(const Identifier &column_name, const string &table_name = "",
                                                          const string &alias = "");

} // namespace duckdb
