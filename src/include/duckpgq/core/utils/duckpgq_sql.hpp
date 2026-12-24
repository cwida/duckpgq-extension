#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckpgq/parser/property_graph_table.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

namespace duckdb {

struct DuckPGQSQL {
	static string Identifier(const string &identifier);
	static string Identifier(const duckdb::Identifier &identifier);
	static string StringLiteral(const string &value);
	static string StringLiteral(const duckdb::Identifier &value);
	//! A list literal of string literals, e.g. ['a', 'b''c']
	static string StringListLiteral(const vector<duckdb::Identifier> &values);
	static string QualifiedTableName(const string &catalog, const string &schema, const string &table);
	static string QualifiedTableName(const duckdb::Identifier &catalog, const duckdb::Identifier &schema,
	                                 const duckdb::Identifier &table);
	static string QualifiedTableName(const PropertyGraphTable &table);
	static string QualifiedTableName(const QualifiedName &name);
	static string TableRef(const string &catalog, const string &schema, const string &table, const string &alias = "");
	static string TableRef(const duckdb::Identifier &catalog, const duckdb::Identifier &schema,
	                       const duckdb::Identifier &table, const string &alias = "");
	static string TableRef(const PropertyGraphTable &table, const string &alias = "");
	static string TableRef(const PropertyGraphTable &table, const duckdb::Identifier &alias);
	static string Column(const string &column_name, const string &table_name = "");
	static string Column(const duckdb::Identifier &column_name, const string &table_name = "");
	static string Column(const string &column_name, const duckdb::Identifier &table_name);
	static string Column(const duckdb::Identifier &column_name, const duckdb::Identifier &table_name);

	//! SELECT count(<alias>.<key>) FROM <table> AS <alias>: the number of rows of an element table
	static string CountTable(const PropertyGraphTable &table, const string &alias, const duckdb::Identifier &key);
	//! The always-zero count over the CSR CTE [cte_name], which makes a query that reads it depend on the CTE
	static string CSRCountQuery(const string &cte_name);
	//! CSRCountQuery as a FROM item named [alias]
	static string CSRCountTableRef(const string &cte_name, const string &alias);
	//! The count of the CSRCountQuery named [alias]
	static string CSRCountColumn(const string &alias);

	static unique_ptr<SelectStatement> ParseSelect(const string &query, const string &context = "DuckPGQ query");
	static unique_ptr<CommonTableExpressionInfo> ParseCTE(const string &query, const string &context = "DuckPGQ query");
	static unique_ptr<SubqueryExpression> ParseScalarSubquery(const string &query,
	                                                          const string &context = "DuckPGQ query");
	static unique_ptr<SubqueryRef> ParseSubqueryRef(const string &query, const string &alias = "",
	                                                const string &context = "DuckPGQ query");
	static unique_ptr<duckdb::TableRef> ParseFromTableRef(const string &table_ref_sql,
	                                                      const string &context = "DuckPGQ query");
	static unique_ptr<ParsedExpression> ParseExpression(const string &expression,
	                                                    const string &context = "DuckPGQ expression");
	static unique_ptr<ParsedExpression> ParseExpression(const string &expression, const string &alias,
	                                                    const string &context);
};

} // namespace duckdb
