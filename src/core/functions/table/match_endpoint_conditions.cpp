#include "duckpgq/core/functions/table/match_endpoint_conditions.hpp"

#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/functions/table/match_element_labels.hpp"
#include "duckpgq/core/functions/table/match_path_finding.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

namespace duckdb {

namespace {

//! Decides which conditions mean the same in a shortest-path CTE, where of the element variables only the endpoints of
//! the searched edge are in scope, as in the translated MATCH.
class EndpointConditionMatcher {
public:
	EndpointConditionMatcher(ClientContext &context_p,
	                         const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables,
	                         const string &prev_binding, const string &edge_binding, const string &next_binding)
	    : context(context_p) {
		for (auto &element : element_tables) {
			auto &binding = element.first;
			if (StringUtil::CIEquals(binding, prev_binding) || StringUtil::CIEquals(binding, next_binding)) {
				endpoints.insert(element);
			} else if (StringUtil::CIEquals(binding, edge_binding)) {
				searched_edge.insert(binding);
			} else {
				others.insert(element);
			}
		}
	}

	//! Whether condition restricts an endpoint and can be evaluated in the CTE
	bool Matches(ParsedExpression &condition) {
		references_endpoint = false;
		return IsMovable(condition, false) && references_endpoint;
	}

private:
	bool IsMovable(ParsedExpression &expression, bool in_subquery) {
		switch (expression.GetExpressionClass()) {
		case ExpressionClass::COLUMN_REF:
			return IsMovableReference(expression.Cast<ColumnRefExpression>().ColumnNames(), in_subquery);
		case ExpressionClass::FUNCTION:
			if (!IsMovableFunction(expression.Cast<FunctionExpression>(), in_subquery)) {
				return false;
			}
			break;
		case ExpressionClass::SUBQUERY:
			if (!IsMovableSubquery(expression.Cast<SubqueryExpression>())) {
				return false;
			}
			break;
		case ExpressionClass::WINDOW:
			if (!in_subquery) {
				return false;
			}
			break;
		default:
			break;
		}
		bool movable = true;
		ParsedExpressionIterator::EnumerateChildren(
		    expression, [&](ParsedExpression &child) { movable = movable && IsMovable(child, in_subquery); });
		return movable;
	}

	bool IsMovableReference(const vector<Identifier> &names, bool in_subquery) {
		const auto &first_name = names[0].GetIdentifierName();
		if (endpoints.count(first_name)) {
			// DuckDB joins a correlated subquery above the cross product of the endpoints and keeps all pairs in
			// memory, which is worse than to search them all.
			references_endpoint = true;
			return !in_subquery;
		}
		if (others.count(first_name) || searched_edge.count(first_name)) {
			return false;
		}
		if (names.size() > 1 && StringUtil::StartsWith(StringUtil::Lower(first_name), PGQ_SHORTEST_PATH_CTE)) {
			// The shortest-path CTEs are joined to the MATCH and not visible in one another.
			return false;
		}
		// The first name can be an unqualified column, of which the further names are struct fields. It means the same
		// when the CTE has every element table with such a column, or two of them, so that it is ambiguous in both
		// places unless a subquery has a column of that name.
		const auto endpoint_count = CountTablesWithColumn(endpoints, names[0]);
		if (endpoint_count < 2 && CountTablesWithColumn(others, names[0]) > 0) {
			return false;
		}
		if (in_subquery) {
			// A column of an endpoint makes the subquery a correlated one, see above.
			return endpoint_count == 0 || MayBeSubqueryColumn(names[0]);
		}
		references_endpoint = references_endpoint || endpoint_count > 0;
		// Without an endpoint, a qualified name is a column of an outer table of a lateral GRAPH_TABLE.
		return endpoint_count > 0 || names.size() > 1;
	}

	bool IsMovableFunction(const FunctionExpression &function, bool in_subquery) {
		auto &name = function.GetQualifiedName();
		auto entry = TryGetCatalogEntry(context, CatalogType::SCALAR_FUNCTION_ENTRY, name);
		if (!entry && !name.Schema().empty()) {
			// A call on a column, c.title.lower(): the parser takes the column for the schema of the function.
			vector<Identifier> column_names;
			if (!name.Catalog().empty()) {
				column_names.push_back(name.Catalog());
			}
			column_names.push_back(name.Schema());
			if (!IsMovableReference(column_names, in_subquery)) {
				return false;
			}
			entry = TryGetCatalogEntry(context, CatalogType::SCALAR_FUNCTION_ENTRY, QualifiedName(name.Name()));
		}
		// In the CTE a volatile function would be evaluated for the pairs of endpoints instead of the rows of the
		// match. A subquery that can move is uncorrelated in either place, so there it makes no difference.
		return in_subquery || !entry || !MayBeVolatile(*entry);
	}

	static bool MayBeVolatile(const CatalogEntry &entry) {
		if (entry.type == CatalogType::MACRO_ENTRY) {
			// The macros of users can call anything.
			return !entry.internal;
		}
		if (entry.type != CatalogType::SCALAR_FUNCTION_ENTRY) {
			return false;
		}
		for (auto &function : entry.Cast<ScalarFunctionCatalogEntry>().functions.functions) {
			if (function->GetStability() == FunctionStability::VOLATILE) {
				return true;
			}
		}
		return false;
	}

	//! Whether name can be a column, or the name, of a table in the subqueries around the reference
	bool MayBeSubqueryColumn(const Identifier &name) const {
		for (auto &table_ref : subquery_tables) {
			if (MayHaveColumn(table_ref.get(), name)) {
				return true;
			}
		}
		return false;
	}

	bool MayHaveColumn(const TableRef &table_ref, const Identifier &name) const {
		if (table_ref.type == TableReferenceType::JOIN || table_ref.type == TableReferenceType::EMPTY_FROM) {
			// The sides of a join are in subquery_tables themselves.
			return false;
		}
		if (table_ref.type != TableReferenceType::BASE_TABLE || !table_ref.column_name_alias.empty()) {
			return true;
		}
		auto &table_name = table_ref.Cast<BaseTableRef>().GetQualifiedName();
		if (name == (table_ref.alias.empty() ? table_name.Name() : table_ref.alias)) {
			return true;
		}
		// Anything but a table, a view or a CTE for example, can have the column.
		auto table = TryGetTableEntry(context, table_name);
		return !table || table->ColumnExists(name);
	}

	bool IsMovableSubquery(SubqueryExpression &subquery) {
		const auto outer_table_count = subquery_tables.size();
		ParsedExpressionIterator::EnumerateQueryNodeChildren(
		    *subquery.SubqueryMutable()->node, [](unique_ptr<ParsedExpression> &) {},
		    [&](TableRef &table_ref) { subquery_tables.push_back(table_ref); });
		bool movable = true;
		ParsedExpressionIterator::EnumerateQueryNodeChildren(
		    *subquery.SubqueryMutable()->node,
		    [&](unique_ptr<ParsedExpression> &child) { movable = movable && IsMovable(*child, true); },
		    [&](TableRef &table_ref) { movable = movable && !IsGraphTable(table_ref); });
		subquery_tables.erase(subquery_tables.begin() + NumericCast<int64_t>(outer_table_count), subquery_tables.end());
		return movable;
	}

	//! Whether table_ref is a GRAPH_TABLE, whose pattern can reference variables of this MATCH that are not seen here
	static bool IsGraphTable(const TableRef &table_ref) {
		if (table_ref.type != TableReferenceType::TABLE_FUNCTION) {
			return false;
		}
		auto &function = table_ref.Cast<TableFunctionRef>().function;
		return function->GetExpressionClass() == ExpressionClass::FUNCTION &&
		       function->Cast<FunctionExpression>().FunctionName() == GraphTableRef::FUNCTION_NAME;
	}

	//! The number of element variables of tables whose table has the column name, exported as a property or not
	idx_t CountTablesWithColumn(const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &tables,
	                            const Identifier &name) const {
		idx_t count = 0;
		for (auto &element : tables) {
			auto table = TryGetPropertyGraphTableEntry(context, *element.second);
			if (table && table->ColumnExists(name)) {
				count++;
			}
		}
		return count;
	}

private:
	ClientContext &context;
	//! The vertex variables around the searched edge
	case_insensitive_map_t<shared_ptr<PropertyGraphTable>> endpoints;
	//! The variable of the searched edge, which binds no row of its table in the CTE nor in the translated MATCH
	case_insensitive_set_t searched_edge;
	//! The element variables that are not in scope in the CTE
	case_insensitive_map_t<shared_ptr<PropertyGraphTable>> others;
	//! The tables of the subqueries around the expression that is being checked
	vector<reference<TableRef>> subquery_tables;
	//! Whether the condition that is being checked references an endpoint
	bool references_endpoint = false;
};

//! Splits expression at its top-level ANDs.
void SplitConjunction(unique_ptr<ParsedExpression> expression, vector<unique_ptr<ParsedExpression>> &conjuncts) {
	if (expression->GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
		conjuncts.push_back(std::move(expression));
		return;
	}
	for (auto &child : expression->Cast<ConjunctionExpression>().GetChildrenMutable()) {
		SplitConjunction(std::move(child), conjuncts);
	}
}

} // namespace

void PGQTakeEndpointConditions(ClientContext &context, MatchExpression &ref, const CreatePropertyGraphInfo &pg_table,
                               const string &prev_binding, const string &edge_binding, const string &next_binding,
                               vector<unique_ptr<ParsedExpression>> &conditions) {
	if (!ref.where_clause) {
		return;
	}
	bool all_labels_known;
	auto element_tables = PGQElementTables(ref.path_patterns, pg_table, all_labels_known);
	if (!all_labels_known) {
		return;
	}
	EndpointConditionMatcher matcher(context, element_tables, prev_binding, edge_binding, next_binding);
	vector<unique_ptr<ParsedExpression>> conjuncts;
	SplitConjunction(std::move(ref.where_clause), conjuncts);
	vector<unique_ptr<ParsedExpression>> remaining;
	for (auto &conjunct : conjuncts) {
		auto &target = matcher.Matches(*conjunct) ? conditions : remaining;
		target.push_back(std::move(conjunct));
	}
	ref.where_clause = PGQMatchFunction::CreateWhereClause(remaining);
}

} // namespace duckdb
