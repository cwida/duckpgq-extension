#include "duckpgq/core/functions/table/match_property_refs.hpp"
#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/functions/table/match_element_predicates.hpp"
#include "duckpgq/core/functions/table/match_path_finding.hpp"

#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/between_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"

namespace duckdb {

static bool PGQNormalizeStructExtract(unique_ptr<ParsedExpression> &expression,
                                      const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map);

void PGQNormalizeGraphElementRefs(unique_ptr<ParsedExpression> &expression,
                                  const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	if (!expression) {
		return;
	}
	if (PGQNormalizeStructExtract(expression, alias_map)) {
		return;
	}
	switch (expression->GetExpressionClass()) {
	case ExpressionClass::OPERATOR: {
		auto &op = expression->Cast<OperatorExpression>();
		for (auto &child : op.GetChildrenMutable()) {
			PGQNormalizeGraphElementRefs(child, alias_map);
		}
		break;
	}
	case ExpressionClass::COMPARISON: {
		auto &comparison = expression->Cast<ComparisonExpression>();
		PGQNormalizeGraphElementRefs(comparison.LeftMutable(), alias_map);
		PGQNormalizeGraphElementRefs(comparison.RightMutable(), alias_map);
		break;
	}
	case ExpressionClass::CONJUNCTION: {
		auto &conjunction = expression->Cast<ConjunctionExpression>();
		for (auto &child : conjunction.GetChildrenMutable()) {
			PGQNormalizeGraphElementRefs(child, alias_map);
		}
		break;
	}
	case ExpressionClass::FUNCTION: {
		auto &function = expression->Cast<FunctionExpression>();
		for (auto &argument : function.GetArgumentsMutable()) {
			PGQNormalizeGraphElementRefs(argument.GetExpressionMutable(), alias_map);
		}
		PGQNormalizeGraphElementRefs(function.FilterMutable(), alias_map);
		break;
	}
	case ExpressionClass::BETWEEN: {
		auto &between = expression->Cast<BetweenExpression>();
		PGQNormalizeGraphElementRefs(between.InputMutable(), alias_map);
		PGQNormalizeGraphElementRefs(between.LowerBoundMutable(), alias_map);
		PGQNormalizeGraphElementRefs(between.UpperBoundMutable(), alias_map);
		break;
	}
	default:
		break;
	}
}

static bool PGQNormalizeStructExtract(unique_ptr<ParsedExpression> &expression,
                                      const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	if (expression->GetExpressionClass() != ExpressionClass::OPERATOR) {
		return false;
	}
	auto &op = expression->Cast<OperatorExpression>();
	if (op.GetExpressionType() != ExpressionType::STRUCT_EXTRACT) {
		return false;
	}
	auto &children = op.GetChildrenMutable();
	if (children.size() != 2 || children[0]->GetExpressionClass() != ExpressionClass::COLUMN_REF ||
	    children[1]->GetExpressionClass() != ExpressionClass::CONSTANT) {
		return false;
	}
	auto &alias_ref = children[0]->Cast<ColumnRefExpression>();
	if (alias_ref.ColumnNames().size() != 1) {
		return false;
	}
	auto alias = alias_ref.GetColumnName().GetIdentifierName();
	if (alias_map.find(alias) == alias_map.end()) {
		return false;
	}
	auto field = children[1]->Cast<ConstantExpression>().GetLiteral().ToValue();
	expression = CreateColumnRefExpression(field.GetValue<string>(), alias);
	return true;
}

// Rewrites the property reference <property name> to <element variable>.<column> when exactly one element variable
// has a property of that name (SQL/PGQ 11.26). A property named after its own column is left to DuckDB's binder, as
// is a name that no element variable has as a property.
static void PGQResolveBarePropertyRef(vector<Identifier> &column_names,
                                      const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	const auto &property = column_names[0];
	if (alias_map.count(property.GetIdentifierName())) {
		// A bare element variable.
		return;
	}
	vector<string> owners;
	const Identifier *owner_column = nullptr;
	bool renamed = false;
	for (const auto &entry : alias_map) {
		auto column = entry.second->FindPropertyColumn(property);
		if (!column) {
			continue;
		}
		owners.push_back(entry.first);
		owner_column = column;
		renamed = renamed || *column != property;
	}
	if (!renamed) {
		return;
	}
	if (owners.size() > 1) {
		std::sort(owners.begin(), owners.end());
		throw BinderException("Property %s is ambiguous: it is a property of %s; qualify it with an element variable",
		                      property.GetIdentifierName(), StringUtil::Join(owners, ", "));
	}
	column_names = {Identifier(owners[0]), *owner_column};
}

// Rewrites the property references in [expression], <element variable>.<property name> or a bare <property name>,
// into references to the columns those properties expose (SQL/PGQ 11.26). Other references are left as they are.
static void PGQResolvePropertyRefs(ParsedExpression &expression,
                                   const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &column_names = expression.Cast<ColumnRefExpression>().ColumnNamesMutable();
		if (column_names.size() == 1) {
			PGQResolveBarePropertyRef(column_names, alias_map);
			return;
		}
		if (column_names.size() != 2) {
			return;
		}
		auto table = alias_map.find(column_names[0].GetIdentifierName());
		if (table == alias_map.end()) {
			return;
		}
		auto column = table->second->FindPropertyColumn(column_names[1]);
		// A property named after its own column keeps the reference as written.
		if (column && *column != column_names[1]) {
			column_names[1] = *column;
		}
		return;
	}
	// The property name of PROPERTY_EXISTS(x, name) is a name, not a reference; PGQRewriteElementPredicate reads it.
	if (PGQIsPropertyExists(expression)) {
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](ParsedExpression &child) { PGQResolvePropertyRefs(child, alias_map); });
}

static string PGQExportedProperties(const PropertyGraphTable &table) {
	if (table.column_names.empty()) {
		return "no properties";
	}
	vector<string> properties;
	for (idx_t i = 0; i < table.column_names.size(); i++) {
		properties.push_back(table.PropertyName(i).GetIdentifierName());
	}
	return "properties " + StringUtil::Join(properties, ", ");
}

// 6.5 <property reference>: in <element variable>.<property name>, the name must be a property of the element's
// table, wherever in [expression] the reference occurs. A qualifier that is not an element variable is left to
// DuckDB's binder: it can be an outer table of a lateral GRAPH_TABLE.
static void PGQCheckPropertyRefs(const ParsedExpression &expression,
                                 const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	if (expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		ParsedExpressionIterator::EnumerateChildren(
		    expression, [&](const ParsedExpression &child) { PGQCheckPropertyRefs(child, alias_map); });
		return;
	}
	auto &column_names = expression.Cast<ColumnRefExpression>().ColumnNames();
	if (column_names.size() < 2) {
		return;
	}
	auto table = alias_map.find(column_names[0].GetIdentifierName());
	// 'rowid' is a column duckdb binds automatically; it is the element identity.
	if (table == alias_map.end() || column_names[1] == "rowid" || table->second->FindPropertyColumn(column_names[1])) {
		return;
	}
	throw BinderException("Property %s is never registered! Element %s (label %s) exports %s",
	                      StringUtil::Join(IdentifiersToStrings(column_names), "."),
	                      column_names[0].GetIdentifierName(), table->second->main_label.GetIdentifierName(),
	                      PGQExportedProperties(*table->second));
}

// Checks the property references in the element and subpath WHERE clauses of [path_list].
static void PGQCheckPropertyRefs(const vector<unique_ptr<PathReference>> &path_list,
                                 const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = path_reference->Cast<SubPath>();
		if (subpath.where_clause) {
			PGQCheckPropertyRefs(*subpath.where_clause, alias_map);
		}
		if (subpath.cost) {
			PGQCheckPropertyRefs(*subpath.cost, alias_map);
		}
		PGQCheckPropertyRefs(subpath.path_list, alias_map);
	}
}

// Checks every property reference of [ref]: in the element and subpath WHERE clauses, in every expression of the
// COLUMNS clause and in the graph-table WHERE clause.
void PGQCheckPropertyRefs(const MatchExpression &ref,
                          const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	for (auto &path_pattern : ref.path_patterns) {
		PGQCheckPropertyRefs(path_pattern->path_elements, alias_map);
	}
	for (auto &column : ref.column_list) {
		PGQCheckPropertyRefs(*column, alias_map);
	}
	if (ref.where_clause) {
		PGQCheckPropertyRefs(*ref.where_clause, alias_map);
	}
}

// Resolves the property references in the element and subpath WHERE clauses of [path_list].
static void PGQResolvePropertyRefs(vector<unique_ptr<PathReference>> &path_list,
                                   const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = *reinterpret_cast<SubPath *>(path_reference.get());
		if (subpath.where_clause) {
			PGQResolvePropertyRefs(*subpath.where_clause, alias_map);
		}
		if (subpath.cost) {
			PGQResolvePropertyRefs(*subpath.cost, alias_map);
		}
		PGQResolvePropertyRefs(subpath.path_list, alias_map);
	}
}

// Resolves every property reference of [ref], in the element and subpath WHERE clauses, the COLUMNS clause and the
// graph-table WHERE clause, to the column it exposes. A selected property that is not given an output name with AS is
// named after the property as written.
void PGQResolvePropertyRefs(MatchExpression &ref,
                            const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	for (auto &path_pattern : ref.path_patterns) {
		PGQResolvePropertyRefs(path_pattern->path_elements, alias_map);
	}
	for (auto &column : ref.column_list) {
		if (column->GetExpressionClass() != ExpressionClass::COLUMN_REF || column->HasAlias()) {
			PGQResolvePropertyRefs(*column, alias_map);
			continue;
		}
		auto written_name = column->Cast<ColumnRefExpression>().ColumnNames().back();
		PGQResolvePropertyRefs(*column, alias_map);
		if (column->Cast<ColumnRefExpression>().ColumnNames().back() != written_name) {
			column->SetAlias(written_name);
		}
	}
	if (ref.where_clause) {
		PGQResolvePropertyRefs(*ref.where_clause, alias_map);
	}
}

namespace {

// Get fully-qualified column names for the property graph [tbl], and insert
// into set [col_names].
void PopulateFullyQualifiedColName(const vector<shared_ptr<PropertyGraphTable>> &tbls,
                                   const case_insensitive_map_t<vector<string>> &tbl_name_to_aliases,
                                   case_insensitive_set_t &col_names) {
	for (const auto &cur_tbl : tbls) {
		for (idx_t i = 0; i < cur_tbl->column_names.size(); i++) {
			const auto &cur_col = cur_tbl->PropertyName(i);
			// It's legal to query by `<col>` instead of `<table>.<col>`.
			col_names.insert(cur_col.GetIdentifierName());

			const auto &tbl_name = cur_tbl->table_name.GetIdentifierName();
			auto iter = tbl_name_to_aliases.find(tbl_name);
			// Prefer to use table alias specified in the statement, otherwise use
			// table name.
			if (iter == tbl_name_to_aliases.end()) {
				col_names.insert(StringUtil::Format("%s.%s", tbl_name, cur_col.GetIdentifierName()));
			} else {
				const auto &all_aliases = iter->second;
				for (const auto &cur_alias : all_aliases) {
					col_names.insert(StringUtil::Format("%s.%s", cur_alias, cur_col.GetIdentifierName()));
				}
			}
		}
	}
}

// Get fully-qualified column names from property graph.
case_insensitive_set_t
GetFullyQualifiedColFromPg(const CreatePropertyGraphInfo &pg,
                           const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map) {
	case_insensitive_map_t<vector<string>> relation_name_to_aliases;
	for (const auto &entry : alias_map) {
		relation_name_to_aliases[entry.second->table_name.GetIdentifierName()].emplace_back(entry.first);
	}

	case_insensitive_set_t col_names;
	PopulateFullyQualifiedColName(pg.vertex_tables, relation_name_to_aliases, col_names);
	PopulateFullyQualifiedColName(pg.edge_tables, relation_name_to_aliases, col_names);
	return col_names;
}

} // namespace

void PGQMatchFunction::CheckColumnBinding(
    const CreatePropertyGraphInfo &pg_table, const MatchExpression &ref,
    const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_to_vertex_and_edge_tables) {
	// All fully-qualified column names for vertex tables and edge tables.
	const auto all_fq_col_names = GetFullyQualifiedColFromPg(pg_table, alias_to_vertex_and_edge_tables);

	for (auto &expression : ref.column_list) {
		// TODO(hjiang): `ColumnRefExpression` alone is not enough, we could have
		// more complicated expression.
		//
		// See issue for reference:
		// https://github.com/cwida/duckpgq-extension/issues/198
		auto *column_ref = dynamic_cast<ColumnRefExpression *>(expression.get());
		if (column_ref == nullptr) {
			continue;
		}
		const auto &column_names = column_ref->ColumnNames();
		// The shortest-path CTE is a special table populated by pgq.
		if (column_names[0] == PGQ_SHORTEST_PATH_CTE) {
			continue;
		}
		// 'rowid' is a column duckdb binds automatically.
		if (column_names.back() == "rowid") {
			continue;
		}
		// A bare element variable selects the whole element.
		if (column_names.size() == 1 && alias_to_vertex_and_edge_tables.count(column_names[0].GetIdentifierName())) {
			continue;
		}
		const auto cur_fq_col_name = StringUtil::Join(IdentifiersToStrings(column_names), /*separator=*/".");
		if (all_fq_col_names.find(cur_fq_col_name) == all_fq_col_names.end()) {
			throw BinderException("Property %s is never registered!", cur_fq_col_name);
		}
	}
}

} // namespace duckdb
