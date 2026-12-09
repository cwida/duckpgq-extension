#include <duckpgq_extension.hpp>
#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/parser/duckpgq_grammar.hpp"

#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckpgq/parser/tableref/matchref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"

#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/between_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"

#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/common/enums/subquery_type.hpp"
#include "duckdb/common/enums/joinref_type.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"

#include "duckpgq/parser/property_graph_table.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include <duckdb/common/enums/set_operation_type.hpp>
#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

static Identifier PGQIdentifier(const string &value) {
	return Identifier(value);
}

static Identifier PGQIdentifier(const Identifier &value) {
	return value;
}

static void SetExpressionAlias(ParsedExpression &expr, const string &alias) {
	expr.SetAlias(PGQIdentifier(alias));
}

static unique_ptr<ColumnRefExpression> PGQColumnRef(const string &column_name, const string &table_name) {
	return make_uniq<ColumnRefExpression>(PGQIdentifier(column_name), PGQIdentifier(table_name));
}

static unique_ptr<ColumnRefExpression> PGQColumnRef(const Identifier &column_name, const string &table_name) {
	return make_uniq<ColumnRefExpression>(column_name, PGQIdentifier(table_name));
}

static unique_ptr<ColumnRefExpression> PGQColumnRef(const string &table_name, const string &column_name,
                                                    bool qualified) {
	(void)qualified;
	vector<Identifier> column_names;
	column_names.push_back(PGQIdentifier(table_name));
	column_names.push_back(PGQIdentifier(column_name));
	return make_uniq<ColumnRefExpression>(std::move(column_names));
}

static unique_ptr<ColumnRefExpression> PGQColumnRef(const string &table_name, const Identifier &column_name,
                                                    bool qualified) {
	vector<Identifier> column_names;
	column_names.push_back(PGQIdentifier(table_name));
	column_names.push_back(column_name);
	return make_uniq<ColumnRefExpression>(std::move(column_names));
}

static string DuckPGQSQLCountTable(const PropertyGraphTable &table, const string &table_alias,
                                   const Identifier &primary_key) {
	std::ostringstream query;
	query << "SELECT count(" << DuckPGQSQL::Column(primary_key, table_alias) << ") FROM "
	      << DuckPGQSQL::TableRef(table, table_alias);
	return query.str();
}

static void PGQAppendCrossJoin(unique_ptr<TableRef> &from_clause, unique_ptr<TableRef> new_ref) {
	if (from_clause) {
		auto join = make_uniq<JoinRef>(JoinRefType::CROSS);
		join->left = std::move(from_clause);
		join->right = std::move(new_ref);
		from_clause = std::move(join);
	} else {
		from_clause = std::move(new_ref);
	}
}

static bool PGQNormalizeStructExtract(unique_ptr<ParsedExpression> &expression,
                                      const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map);

static void PGQCountBindings(const PathReference &path_reference, case_insensitive_map_t<idx_t> &binding_counts) {
	if (path_reference.path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
		binding_counts[path_reference.Cast<PathElement>().variable_binding]++;
		return;
	}
	for (auto &child : path_reference.Cast<SubPath>().path_list) {
		PGQCountBindings(*child, binding_counts);
	}
}

static bool PGQHasOptionalEdge(const vector<unique_ptr<PathReference>> &path_list) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = path_reference->Cast<SubPath>();
		if (subpath.optional || PGQHasOptionalEdge(subpath.path_list)) {
			return true;
		}
	}
	return false;
}

//! from_clause LEFT JOIN (<edge> JOIN <vertex> ON <edge-vertex keys>) ON <edge-prev keys> AND <segment conditions>
static void PGQAppendOptionalSegment(OptionalMatchSegment &segment, unique_ptr<TableRef> &from_clause) {
	vector<unique_ptr<ParsedExpression>> inner_conditions;
	vector<unique_ptr<ParsedExpression>> outer_conditions;
	for (auto &vertex_alias : segment.vertex_joins.order) {
		// Conditions on the vertex before the optional edge join the segment to from_clause; the rest stay inside.
		auto &conditions = segment.prev_binding == vertex_alias ? outer_conditions : inner_conditions;
		for (auto &reference : segment.vertex_joins.entries[vertex_alias].edge_references) {
			conditions.push_back(PGQMatchFunction::CreateMatchJoinExpression(reference.vertex_keys, reference.edge_keys,
			                                                                 vertex_alias, reference.edge_alias));
		}
	}
	for (auto &condition : segment.conditions) {
		outer_conditions.push_back(std::move(condition));
	}
	auto right = std::move(segment.from_clause);
	for (auto &entry : segment.alias_map) {
		PGQAppendCrossJoin(right, DuckPGQSQL::ParseFromTableRef(DuckPGQSQL::TableRef(*entry.second, entry.first)));
	}
	// The segment always holds an edge and a vertex relation, so right is a join.
	auto &inner_join = right->Cast<JoinRef>();
	inner_join.ref_type = JoinRefType::REGULAR;
	inner_join.type = JoinType::INNER;
	inner_join.condition = PGQMatchFunction::CreateWhereClause(inner_conditions);

	auto join = make_uniq<JoinRef>(JoinRefType::REGULAR);
	join->type = JoinType::LEFT;
	join->left = std::move(from_clause);
	join->right = std::move(right);
	join->condition = PGQMatchFunction::CreateWhereClause(outer_conditions);
	from_clause = std::move(join);
}

static void PGQCheckPathModeSupport(const PathReference &path_reference, bool shortest);

static void PGQCheckPathModeSupport(const PathPattern &path_pattern) {
	if (path_pattern.all && path_pattern.shortest) {
		throw NotImplementedException("ALL SHORTEST has not been implemented yet.");
	}
	if (path_pattern.topk) {
		throw NotImplementedException("TopK has not been implemented yet.");
	}
	for (auto &path_reference : path_pattern.path_elements) {
		PGQCheckPathModeSupport(*path_reference, path_pattern.shortest);
	}
}

static void PGQCheckPathModeSupport(const PathReference &path_reference, bool shortest) {
	if (path_reference.path_reference_type != PGQPathReferenceType::SUBPATH) {
		return;
	}
	auto &subpath = reinterpret_cast<const SubPath &>(path_reference);
	if (subpath.path_mode != PGQPathMode::NONE && subpath.path_mode != PGQPathMode::WALK) {
		throw NotImplementedException("Path modes other than WALK have not been implemented yet.");
	}
	if (!shortest && subpath.upper == NumericLimits<int64_t>::Maximum() &&
	    (subpath.path_mode == PGQPathMode::NONE || subpath.path_mode == PGQPathMode::WALK)) {
		throw ConstraintException("ALL unbounded with path mode WALK is not possible as this could lead to infinite "
		                          "results. Consider specifying an upper bound or path mode other than WALK");
	}
	for (auto &child : subpath.path_list) {
		PGQCheckPathModeSupport(*child, shortest);
	}
}

static void PGQNormalizeGraphElementRefs(unique_ptr<ParsedExpression> &expression,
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
	expression = PGQColumnRef(alias, field.GetValue<string>(), true);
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
	column_names = {PGQIdentifier(owners[0]), *owner_column};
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
		PGQCheckPropertyRefs(subpath.path_list, alias_map);
	}
}

// Checks every property reference of [ref]: in the element and subpath WHERE clauses, in every expression of the
// COLUMNS clause and in the graph-table WHERE clause.
static void PGQCheckPropertyRefs(const MatchExpression &ref,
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
		PGQResolvePropertyRefs(subpath.path_list, alias_map);
	}
}

// Resolves every property reference of [ref], in the element and subpath WHERE clauses, the COLUMNS clause and the
// graph-table WHERE clause, to the column it exposes. A selected property that is not given an output name with AS is
// named after the property as written.
static void PGQResolvePropertyRefs(MatchExpression &ref,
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

// Appends a reference to the column of every property of [tbl], bound to [alias] and named after the property.
void AppendPropertyColRefs(const PropertyGraphTable &tbl, const string &alias,
                           vector<unique_ptr<ColumnRefExpression>> &col_refs) {
	col_refs.reserve(col_refs.size() + tbl.column_names.size());
	for (idx_t i = 0; i < tbl.column_names.size(); i++) {
		auto col_ref = PGQColumnRef(alias, tbl.column_names[i], true);
		const auto &property_name = tbl.PropertyName(i);
		if (property_name != tbl.column_names[i]) {
			col_ref->SetAlias(property_name);
		}
		col_refs.push_back(std::move(col_ref));
	}
}

// Get all fully-qualified column names from the given property graph [pg] for
// the given relation [alias], only vertex table is selected.
//
// Return column reference expressions which represent columns to select.
vector<unique_ptr<ColumnRefExpression>>
GetColRefExprFromPg(const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map, const std::string &alias) {
	vector<unique_ptr<ColumnRefExpression>> registered_col_names;
	auto iter = alias_map.find(alias);
	D_ASSERT(iter != alias_map.end());
	const auto &tbl = iter->second;
	AppendPropertyColRefs(*tbl, alias, registered_col_names);
	return registered_col_names;
}

// Get all fully-qualified column names from the given property graph [pg] for
// all element variables. Anonymous elements are not element variables (10.6 NOTE 88), so the aliases in
// [anonymous_aliases] contribute no columns.
//
// Return column reference expressions which represent columns to select.
vector<unique_ptr<ColumnRefExpression>>
GetColRefExprFromPg(const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                    const case_insensitive_set_t &anonymous_aliases) {
	vector<unique_ptr<ColumnRefExpression>> registered_col_names;
	for (const auto &alias_and_table : alias_map) {
		const auto &alias = alias_and_table.first;
		const auto &tbl = alias_and_table.second;
		if (anonymous_aliases.count(alias)) {
			continue;
		}
		AppendPropertyColRefs(*tbl, alias, registered_col_names);
	}
	return registered_col_names;
}

bool IsSameGraphVertexReference(const PropertyGraphTable &edge_table) {
	if (edge_table.source_pg_table || edge_table.destination_pg_table) {
		return edge_table.source_pg_table && edge_table.destination_pg_table &&
		       edge_table.source_pg_table->SameTableIdentity(*edge_table.destination_pg_table);
	}
	return edge_table.source_catalog == edge_table.destination_catalog &&
	       edge_table.source_schema == edge_table.destination_schema &&
	       edge_table.source_reference == edge_table.destination_reference;
}

string CreateReverseSelfLoopFilter(const PropertyGraphTable &edge_table, const string &edge_binding) {
	if (!IsSameGraphVertexReference(edge_table)) {
		return "";
	}

	vector<string> equality_conditions;
	for (idx_t source_idx = 0; source_idx < edge_table.source_pk.size(); source_idx++) {
		for (idx_t destination_idx = 0; destination_idx < edge_table.destination_pk.size(); destination_idx++) {
			if (edge_table.source_pk[source_idx] != edge_table.destination_pk[destination_idx]) {
				continue;
			}
			equality_conditions.push_back(DuckPGQSQL::Column(edge_table.source_fk[source_idx], edge_binding) +
			                              " IS NOT DISTINCT FROM " +
			                              DuckPGQSQL::Column(edge_table.destination_fk[destination_idx], edge_binding));
			break;
		}
	}

	if (equality_conditions.size() != edge_table.source_pk.size()) {
		return "";
	}
	return " WHERE NOT (" + StringUtil::Join(equality_conditions, " AND ") + ")";
}

} // namespace

static void PGQFlattenPathElements(vector<unique_ptr<PathReference>> &path_list, vector<PathElement *> &elements) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
			elements.push_back(reinterpret_cast<PathElement *>(path_reference.get()));
		} else {
			PGQFlattenPathElements(reinterpret_cast<SubPath *>(path_reference.get())->path_list, elements);
		}
	}
}

// Edge variables that are not bound to an edge row: a {0,0} edge joins no edge table, and path-finding ({n,m} with
// m > 1) binds only the endpoints. The unqualified COLUMNS (*) has no columns to expand for them.
static void PGQCollectUnboundEdgeAliases(vector<unique_ptr<PathReference>> &path_list,
                                         case_insensitive_set_t &aliases) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = *reinterpret_cast<SubPath *>(path_reference.get());
		if (subpath.path_list.size() == 1 &&
		    subpath.path_list[0]->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
			auto &element = *reinterpret_cast<PathElement *>(subpath.path_list[0].get());
			if (element.match_type != PGQMatchType::MATCH_VERTEX && (subpath.upper == 0 || subpath.upper > 1)) {
				aliases.insert(element.variable_binding);
			}
			continue;
		}
		PGQCollectUnboundEdgeAliases(subpath.path_list, aliases);
	}
}

static vector<Identifier> PGQMainLabels(const vector<shared_ptr<PropertyGraphTable>> &tables) {
	vector<Identifier> labels;
	for (auto &table : tables) {
		labels.push_back(table->main_label);
	}
	return labels;
}

static bool PGQSameVertexTable(const shared_ptr<PropertyGraphTable> &reference,
                               const shared_ptr<PropertyGraphTable> &table) {
	return reference && reference->SameTableIdentity(*table);
}

// The number of vertices of the path-finding CSR of edge_table, as a SELECT query. See PathFindingVertexCountSQL for
// an edge table between two different vertex tables.
static string PGQPathFindingVertexCount(const PropertyGraphTable &edge_table, const string &binding) {
	if (IsSameGraphVertexReference(edge_table)) {
		return DuckPGQSQLCountTable(*edge_table.source_pg_table, binding, edge_table.source_pk[0]);
	}
	return PathFindingVertexCountSQL(edge_table);
}

// The id in the path-finding CSR of edge_table of the vertex bound to binding, a row of vertex_table.
static string PGQPathFindingVertexId(const PropertyGraphTable &edge_table,
                                     const shared_ptr<PropertyGraphTable> &vertex_table, const string &binding) {
	auto rowid = DuckPGQSQL::Column(string("rowid"), binding);
	if (IsSameGraphVertexReference(edge_table) || PGQSameVertexTable(edge_table.source_pg_table, vertex_table)) {
		return rowid;
	}
	if (PGQSameVertexTable(edge_table.destination_pg_table, vertex_table)) {
		return "add(" + rowid + ", (" + PathFindingSourceCountSQL(edge_table) + "))";
	}
	throw BinderException("Vertex table %s is neither the source nor the destination of edge table %s",
	                      vertex_table->table_name.GetIdentifierName(), edge_table.table_name.GetIdentifierName());
}

// A named element whose variable is a registered label keeps the historical DuckPGQ reading (a) == (a:a).
static bool PGQVariableIsLabel(const PathElement &element, const CreatePropertyGraphInfo &pg_table) {
	return !element.anonymous && pg_table.label_map.find(element.variable_binding) != pg_table.label_map.end();
}

// An unlabeled vertex pattern binds to the only vertex table of the graph.
static string PGQResolveVertexLabel(const PathElement &vertex, const CreatePropertyGraphInfo &pg_table) {
	if (pg_table.vertex_tables.size() != 1) {
		throw BinderException("Vertex pattern %s has no label and property graph %s has %s vertex tables (%s); "
		                      "specify a label",
		                      vertex.ToString(), pg_table.property_graph_name,
		                      std::to_string(pg_table.vertex_tables.size()),
		                      StringUtil::Join(PGQMainLabels(pg_table.vertex_tables), ", "));
	}
	return pg_table.vertex_tables[0]->main_label.GetIdentifierName();
}

// Whether edge_table connects prev_table and next_table in the direction of the edge pattern.
static bool PGQEdgeTableConnects(const PropertyGraphTable &edge_table, PGQMatchType direction,
                                 const shared_ptr<PropertyGraphTable> &prev_table,
                                 const shared_ptr<PropertyGraphTable> &next_table) {
	bool forward = PGQSameVertexTable(edge_table.source_pg_table, prev_table) &&
	               PGQSameVertexTable(edge_table.destination_pg_table, next_table);
	bool backward = PGQSameVertexTable(edge_table.source_pg_table, next_table) &&
	                PGQSameVertexTable(edge_table.destination_pg_table, prev_table);
	switch (direction) {
	case PGQMatchType::MATCH_EDGE_RIGHT:
		return forward;
	case PGQMatchType::MATCH_EDGE_LEFT:
		return backward;
	default:
		return forward || backward;
	}
}

// An unlabeled edge pattern binds to the only edge table that connects the tables of its (already resolved) endpoint
// vertex patterns.
static string PGQResolveEdgeLabel(const PathElement &edge, const PathElement &prev_vertex,
                                  const PathElement &next_vertex, CreatePropertyGraphInfo &pg_table) {
	auto prev_table = PGQMatchFunction::FindGraphTable(prev_vertex.label, pg_table);
	auto next_table = PGQMatchFunction::FindGraphTable(next_vertex.label, pg_table);
	vector<shared_ptr<PropertyGraphTable>> candidates;
	for (auto &edge_table : pg_table.edge_tables) {
		if (PGQEdgeTableConnects(*edge_table, edge.match_type, prev_table, next_table)) {
			candidates.push_back(edge_table);
		}
	}
	if (candidates.empty()) {
		throw BinderException("Edge pattern %s has no label and no edge table of property graph %s connects %s "
		                      "and %s in that direction",
		                      edge.ToString(), pg_table.property_graph_name, prev_vertex.label, next_vertex.label);
	}
	if (candidates.size() > 1) {
		throw BinderException("Edge pattern %s has no label and is ambiguous: edge tables %s all connect %s and %s; "
		                      "specify a label",
		                      edge.ToString(), StringUtil::Join(PGQMainLabels(candidates), ", "), prev_vertex.label,
		                      next_vertex.label);
	}
	return candidates[0]->main_label.GetIdentifierName();
}

// The rows of its table that the labels of the edge pattern [element] select, as SQL over the edge variable; empty when
// one of them is the table's main label. A label disjunction reaches this point with the labels that name this table
// only, see PGQExpandLabelDisjunctions; the edge matches a row that has any of them, as in CheckInheritance.
static string PGQSublabelFilter(const PathElement &element, const PropertyGraphTable &table) {
	vector<string> labels = element.label_disjunction;
	if (labels.empty()) {
		labels.push_back(element.label);
	}
	vector<string> conditions;
	for (auto &label : labels) {
		if (table.main_label == label) {
			return string();
		}
		auto sublabel = std::find(table.sub_labels.begin(), table.sub_labels.end(), label);
		if (table.discriminator.empty() || sublabel == table.sub_labels.end()) {
			// A label that is neither the main label nor a sublabel is reported by the path translation.
			return string();
		}
		auto bit = std::to_string(static_cast<int64_t>(std::pow(2, std::distance(table.sub_labels.begin(), sublabel))));
		conditions.push_back("(" + DuckPGQSQL::Column(table.discriminator, element.variable_binding) + " & " + bit +
		                     ") = " + bit);
	}
	return conditions.size() == 1 ? conditions[0] : "(" + StringUtil::Join(conditions, " OR ") + ")";
}

// The path translation applies a sublabel through CheckInheritance: for every vertex, for a bare edge and for an edge
// quantified with ?. It does not for an edge pattern with a WHERE or another quantifier, which is a single-element
// subpath, so there the sublabel was ignored. Its filter is added to the WHERE of that subpath instead, which makes
// it a join condition for a single edge and restricts the edges of the CSR under a quantifier.
static void PGQApplyEdgeSublabelFilters(vector<unique_ptr<PathReference>> &path_list,
                                        CreatePropertyGraphInfo &pg_table) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = path_reference->Cast<SubPath>();
		bool single_element = subpath.path_list.size() == 1 &&
		                      subpath.path_list[0]->path_reference_type == PGQPathReferenceType::PATH_ELEMENT;
		if (!single_element) {
			PGQApplyEdgeSublabelFilters(subpath.path_list, pg_table);
			continue;
		}
		auto &element = subpath.path_list[0]->Cast<PathElement>();
		auto table = pg_table.label_map.find(element.label);
		if (element.match_type == PGQMatchType::MATCH_VERTEX || subpath.optional || table == pg_table.label_map.end()) {
			continue;
		}
		auto filter = PGQSublabelFilter(element, *table->second);
		if (filter.empty()) {
			continue;
		}
		auto condition = DuckPGQSQL::ParseExpression(filter);
		if (subpath.where_clause) {
			subpath.where_clause = make_uniq<ConjunctionExpression>(
			    ExpressionType::CONJUNCTION_AND, std::move(subpath.where_clause), std::move(condition));
		} else {
			subpath.where_clause = std::move(condition);
		}
	}
}

// The label each variable of the MATCH is declared with. A variable that occurs more than once denotes the same
// element (4.7.4), so an occurrence without a label takes the label of a labelled occurrence, and the labels of all
// occurrences must belong to one table.
static case_insensitive_map_t<string> PGQDeclaredLabels(vector<unique_ptr<PathPattern>> &path_patterns,
                                                        CreatePropertyGraphInfo &pg_table) {
	case_insensitive_map_t<string> declared;
	for (auto &path_pattern : path_patterns) {
		vector<PathElement *> elements;
		PGQFlattenPathElements(path_pattern->path_elements, elements);
		for (auto element : elements) {
			if (element->anonymous || element->label.empty()) {
				continue;
			}
			auto existing = declared.find(element->variable_binding);
			if (existing == declared.end()) {
				declared[element->variable_binding] = element->label;
				continue;
			}
			auto previous = pg_table.label_map.find(existing->second);
			auto current = pg_table.label_map.find(element->label);
			// An unknown label is reported by the path translation.
			if (previous != pg_table.label_map.end() && current != pg_table.label_map.end() &&
			    !previous->second->SameTableIdentity(*current->second)) {
				throw BinderException("Variable %s is declared with labels %s and %s, which belong to different tables",
				                      element->variable_binding, existing->second, element->label);
			}
		}
	}
	return declared;
}

// Whether [element] got its label from another occurrence of its variable or, in the historical DuckPGQ reading
// (a) == (a:a), from its variable name.
static bool PGQTakeDeclaredLabel(PathElement &element, const case_insensitive_map_t<string> &declared_labels,
                                 const CreatePropertyGraphInfo &pg_table) {
	if (element.anonymous) {
		return false;
	}
	auto declared = declared_labels.find(element.variable_binding);
	if (declared != declared_labels.end()) {
		element.label = declared->second;
		return true;
	}
	if (PGQVariableIsLabel(element, pg_table)) {
		element.label = element.variable_binding;
		return true;
	}
	return false;
}

// Resolve element patterns without a label (10.6: the label is optional in the <element pattern filler>).
// Every element binds to exactly one table, so a pattern that could bind to more than one is ambiguous.
// Vertices are resolved first, because an unlabeled edge is resolved from the tables of its endpoints.
static void PGQResolveElementLabels(PathPattern &path_pattern, CreatePropertyGraphInfo &pg_table,
                                    const case_insensitive_map_t<string> &declared_labels) {
	vector<PathElement *> elements;
	PGQFlattenPathElements(path_pattern.path_elements, elements);
	for (auto element : elements) {
		if (element->match_type != PGQMatchType::MATCH_VERTEX || !element->label.empty()) {
			continue;
		}
		if (!PGQTakeDeclaredLabel(*element, declared_labels, pg_table)) {
			element->label = PGQResolveVertexLabel(*element, pg_table);
		}
	}
	for (idx_t i = 0; i < elements.size(); i++) {
		auto element = elements[i];
		if (element->match_type == PGQMatchType::MATCH_VERTEX || !element->label.empty()) {
			continue;
		}
		if (PGQTakeDeclaredLabel(*element, declared_labels, pg_table)) {
			continue;
		}
		bool between_vertices = i > 0 && i + 1 < elements.size() &&
		                        elements[i - 1]->match_type == PGQMatchType::MATCH_VERTEX &&
		                        elements[i + 1]->match_type == PGQMatchType::MATCH_VERTEX;
		if (!between_vertices) {
			throw BinderException("Vertex and edge patterns must be alternated.");
		}
		element->label = PGQResolveEdgeLabel(*element, *elements[i - 1], *elements[i + 1], pg_table);
	}
}

shared_ptr<PropertyGraphTable> PGQMatchFunction::FindGraphTable(const string &label,
                                                                CreatePropertyGraphInfo &pg_table) {
	const auto graph_table_entry = pg_table.label_map.find(label);
	if (graph_table_entry == pg_table.label_map.end()) {
		throw Exception(ExceptionType::BINDER,
		                "The label " + label + " is not registered in property graph " + pg_table.property_graph_name);
	}

	return graph_table_entry->second;
}

void PGQMatchFunction::CheckInheritance(const shared_ptr<PropertyGraphTable> &tableref, PathElement *element,
                                        vector<unique_ptr<ParsedExpression>> &conditions) {
	// A label disjunction reaches this point with the labels that name this table only, see PGQExpandLabelDisjunctions;
	// the element matches a row that has any of them.
	vector<string> labels = element->label_disjunction;
	if (labels.empty()) {
		labels.push_back(element->label);
	}
	for (auto &label : labels) {
		if (tableref->main_label == label) {
			return;
		}
	}
	vector<string> label_conditions;
	for (auto &label : labels) {
		if (tableref->discriminator.empty()) {
			throw BinderException("Label %s is not a sublabel of %s", label, tableref->main_label.GetIdentifierName());
		}
		const auto itr = std::find(tableref->sub_labels.begin(), tableref->sub_labels.end(), label);
		if (itr == tableref->sub_labels.end()) {
			throw BinderException("Label %s is not a sublabel of %s", label, tableref->main_label.GetIdentifierName());
		}
		const auto idx_of_label = std::distance(tableref->sub_labels.begin(), itr);
		std::ostringstream condition;
		condition << "(" << DuckPGQSQL::Column(tableref->discriminator, element->variable_binding)
		          << " & CAST(power(2, " << idx_of_label
		          << ") AS INTEGER)) = " << static_cast<int32_t>(std::pow(2, idx_of_label));
		label_conditions.push_back(condition.str());
	}
	auto condition =
	    label_conditions.size() == 1 ? label_conditions[0] : "(" + StringUtil::Join(label_conditions, " OR ") + ")";
	conditions.push_back(DuckPGQSQL::ParseExpression(condition));
}

void PGQMatchFunction::CheckEdgeTableConstraints(const Identifier &src_reference, const Identifier &dst_reference,
                                                 const shared_ptr<PropertyGraphTable> &edge_table) {
	if (src_reference != edge_table->source_reference) {
		throw BinderException("Label %s is not registered as a source reference "
		                      "for edge pattern of table %s",
		                      src_reference.GetIdentifierName(), edge_table->table_name.GetIdentifierName());
	}
	if (dst_reference != edge_table->destination_reference) {
		throw BinderException("Label %s is not registered as a destination "
		                      "reference for edge pattern of table %s",
		                      dst_reference.GetIdentifierName(), edge_table->table_name.GetIdentifierName());
	}
}

unique_ptr<ParsedExpression> PGQMatchFunction::CreateMatchJoinExpression(vector<Identifier> vertex_keys,
                                                                         vector<Identifier> edge_keys,
                                                                         const string &vertex_alias,
                                                                         const string &edge_alias) {
	vector<unique_ptr<ParsedExpression>> conditions;

	if (vertex_keys.size() != edge_keys.size()) {
		throw BinderException("Vertex columns and edge columns size mismatch");
	}
	for (idx_t i = 0; i < vertex_keys.size(); i++) {
		auto vertex_colref = PGQColumnRef(vertex_keys[i], vertex_alias);
		auto edge_colref = PGQColumnRef(edge_keys[i], edge_alias);
		conditions.push_back(make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, std::move(vertex_colref),
		                                                     std::move(edge_colref)));
	}
	unique_ptr<ParsedExpression> where_clause;

	for (auto &condition : conditions) {
		if (where_clause) {
			where_clause = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(where_clause),
			                                                std::move(condition));
		} else {
			where_clause = std::move(condition);
		}
	}

	return where_clause;
}

PathElement *PGQMatchFunction::GetPathElement(const unique_ptr<PathReference> &path_reference) {
	if (path_reference->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
		return reinterpret_cast<PathElement *>(path_reference.get());
	}
	if (path_reference->path_reference_type == PGQPathReferenceType::SUBPATH) {
		return nullptr;
	}
	throw InternalException("Unknown path reference type detected");
}

SubPath *PGQMatchFunction::GetSubPath(const unique_ptr<PathReference> &path_reference) {
	if (path_reference->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
		return nullptr;
	}
	if (path_reference->path_reference_type == PGQPathReferenceType::SUBPATH) {
		return reinterpret_cast<SubPath *>(path_reference.get());
	}
	throw InternalException("Unknown path reference type detected");
}

unique_ptr<SubqueryRef> PGQMatchFunction::CreateCountCTESubquery(const PathFindingCSR &csr) {
	return DuckPGQSQL::ParseSubqueryRef(
	    "SELECT multiply(0, count(" + csr.cte_name + ".temp)) AS temp FROM " + csr.cte_name, csr.count_alias);
}

// Throws unless every column [expression] references is a column of the edge [edge_binding] (or unqualified).
static void PGQCheckQuantifiedEdgeFilterRefs(ParsedExpression &expression, const string &edge_binding) {
	if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &column_names = expression.Cast<ColumnRefExpression>().ColumnNames();
		if (column_names.size() > 1 && !StringUtil::CIEquals(column_names[0].GetIdentifierName(), edge_binding)) {
			throw NotImplementedException(
			    "The WHERE clause of the quantified edge %s can only reference the properties "
			    "of %s, not %s.",
			    edge_binding, edge_binding, column_names[0].GetIdentifierName());
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](ParsedExpression &child) { PGQCheckQuantifiedEdgeFilterRefs(child, edge_binding); });
}

// The WHERE of a quantified edge, -[e WHERE ...]->*, holds for every edge of the walk, so the CSR the walk is searched
// in is built from the edges that satisfy it. Returns that WHERE as SQL over [edge_binding], empty without one.
static string PGQQuantifiedEdgeFilter(SubPath &edge_subpath, const string &edge_binding) {
	if (!edge_subpath.where_clause) {
		return string();
	}
	PGQCheckQuantifiedEdgeFilterRefs(*edge_subpath.where_clause, edge_binding);
	return edge_subpath.where_clause->ToString();
}

PathFindingCSR &PGQMatchFunction::GetPathFindingCSR(PathFindingCSRs &csrs, unique_ptr<SelectNode> &select_node,
                                                    const shared_ptr<PropertyGraphTable> &edge_table, bool directed,
                                                    const string &src_binding, const string &edge_binding,
                                                    const string &dst_binding, SubPath &edge_subpath) {
	const auto edge_filter = PGQQuantifiedEdgeFilter(edge_subpath, edge_binding);
	for (auto &csr : csrs.csrs) {
		if (csr.edge_table == edge_table && csr.directed == directed && csr.edge_filter == edge_filter) {
			return csr;
		}
	}
	PathFindingCSR csr;
	csr.edge_table = edge_table;
	csr.directed = directed;
	csr.edge_filter = edge_filter;
	const auto edge_query = CSRFilteredEdgesSQL(*edge_table, edge_binding, edge_filter);
	csr.csr_id = csrs.state.NextCSRId();
	// The CTE and alias names are scoped to this MATCH, so they are numbered per MATCH.
	const auto local_index = csrs.csrs.size();
	csr.cte_name = "cte" + std::to_string(local_index + 1);
	csr.count_alias = local_index == 0 ? string("__x") : "__x" + std::to_string(local_index);
	unique_ptr<CommonTableExpressionInfo> cte;
	if (!IsSameGraphVertexReference(*edge_table)) {
		// One vertex numbering over both vertex tables, see PathFindingVertexCountSQL.
		cte = directed ? CreateDirectedHeterogeneousCSRCTE(edge_table, src_binding, edge_binding, dst_binding,
		                                                   csr.csr_id, edge_query)
		               : CreateUndirectedHeterogeneousCSRCTE(edge_table, select_node, csr.csr_id, edge_query);
	} else if (directed) {
		cte = CreateDirectedCSRCTE(edge_table, src_binding, edge_binding, dst_binding, csr.csr_id, edge_query);
	} else {
		// Adds the edges CTE it reads from to select_node first, so that it precedes this CTE.
		cte = CreateUndirectedCSRCTE(edge_table, select_node, csr.csr_id, edge_query);
	}
	select_node->cte_map.map[Identifier(csr.cte_name)] = std::move(cte);
	csrs.csrs.push_back(std::move(csr));
	return csrs.csrs.back();
}

void PGQMatchFunction::RecordVertexJoin(VertexJoinMap &vertex_joins, const string &vertex_alias,
                                        const vector<Identifier> &vertex_keys, const string &edge_alias,
                                        const vector<Identifier> &edge_keys,
                                        const shared_ptr<PropertyGraphTable> &edge_table,
                                        const shared_ptr<PropertyGraphTable> &referenced_vertex_table,
                                        vector<vector<Identifier>> backing_keys) {
	if (vertex_keys.size() != edge_keys.size()) {
		throw BinderException("Vertex columns and edge columns size mismatch");
	}
	VertexEdgeKeyReference reference;
	reference.edge_alias = edge_alias;
	reference.edge_table = edge_table;
	reference.referenced_vertex_table = referenced_vertex_table;
	reference.edge_keys = edge_keys;
	reference.vertex_keys = vertex_keys;
	if (backing_keys.empty()) {
		backing_keys.push_back(edge_keys);
	}
	reference.backing_keys = std::move(backing_keys);
	vertex_joins.AddReference(vertex_alias, std::move(reference));
}

void PGQMatchFunction::EdgeTypeAny(const shared_ptr<PropertyGraphTable> &edge_table, const string &edge_binding,
                                   const string &prev_binding, const string &next_binding, VertexJoinMap &vertex_joins,
                                   unique_ptr<TableRef> &from_clause) {
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(edge_table->source_fk[0], edge_binding) << " AS "
	      << DuckPGQSQL::Identifier(edge_table->source_fk[0]) << ", "
	      << DuckPGQSQL::Column(edge_table->destination_fk[0], edge_binding) << " AS "
	      << DuckPGQSQL::Identifier(edge_table->destination_fk[0]) << ", * FROM "
	      << DuckPGQSQL::TableRef(*edge_table, edge_binding) << " UNION ALL SELECT "
	      << DuckPGQSQL::Column(edge_table->destination_fk[0], edge_binding) << " AS "
	      << DuckPGQSQL::Identifier(edge_table->source_fk[0]) << ", "
	      << DuckPGQSQL::Column(edge_table->source_fk[0], edge_binding) << " AS "
	      << DuckPGQSQL::Identifier(edge_table->destination_fk[0]) << ", * FROM "
	      << DuckPGQSQL::TableRef(*edge_table, edge_binding) << CreateReverseSelfLoopFilter(*edge_table, edge_binding);
	PGQAppendCrossJoin(from_clause, DuckPGQSQL::ParseSubqueryRef(query.str(), edge_binding));
	// The subquery exposes the source key under the source column name and the destination key under the destination
	// column name, each fed by both underlying columns.
	vector<vector<Identifier>> backing_keys {edge_table->source_fk, edge_table->destination_fk};
	// (a) src.key = edge.src
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->source_pk, edge_binding, edge_table->source_fk, edge_table,
	                 edge_table->source_pg_table, backing_keys);
	// (b) dst.key = edge.dst
	RecordVertexJoin(vertex_joins, next_binding, edge_table->destination_pk, edge_binding, edge_table->destination_fk,
	                 edge_table, edge_table->destination_pg_table, backing_keys);
}

void PGQMatchFunction::EdgeTypeLeft(const shared_ptr<PropertyGraphTable> &edge_table, const Identifier &next_table_name,
                                    const Identifier &prev_table_name, const string &edge_binding,
                                    const string &prev_binding, const string &next_binding,
                                    VertexJoinMap &vertex_joins) {
	CheckEdgeTableConstraints(next_table_name, prev_table_name, edge_table);
	RecordVertexJoin(vertex_joins, next_binding, edge_table->source_pk, edge_binding, edge_table->source_fk, edge_table,
	                 edge_table->source_pg_table);
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->destination_pk, edge_binding, edge_table->destination_fk,
	                 edge_table, edge_table->destination_pg_table);
}

void PGQMatchFunction::EdgeTypeRight(const shared_ptr<PropertyGraphTable> &edge_table,
                                     const Identifier &next_table_name, const Identifier &prev_table_name,
                                     const string &edge_binding, const string &prev_binding, const string &next_binding,
                                     VertexJoinMap &vertex_joins) {
	CheckEdgeTableConstraints(prev_table_name, next_table_name, edge_table);
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->source_pk, edge_binding, edge_table->source_fk, edge_table,
	                 edge_table->source_pg_table);
	RecordVertexJoin(vertex_joins, next_binding, edge_table->destination_pk, edge_binding, edge_table->destination_fk,
	                 edge_table, edge_table->destination_pg_table);
}

void PGQMatchFunction::EdgeTypeLeftRight(const shared_ptr<PropertyGraphTable> &edge_table, const string &edge_binding,
                                         const string &prev_binding, const string &next_binding,
                                         VertexJoinMap &vertex_joins,
                                         case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                                         int32_t &extra_alias_counter) {
	// One copy of the edge table per direction: edge_binding points from next to prev ...
	RecordVertexJoin(vertex_joins, next_binding, edge_table->source_pk, edge_binding, edge_table->source_fk, edge_table,
	                 edge_table->source_pg_table);
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->destination_pk, edge_binding, edge_table->destination_fk,
	                 edge_table, edge_table->destination_pg_table);

	const auto additional_edge_alias = edge_binding + std::to_string(extra_alias_counter);
	extra_alias_counter++;

	alias_map[additional_edge_alias] = edge_table;

	// ... and the additional alias from prev to next.
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->source_pk, additional_edge_alias, edge_table->source_fk,
	                 edge_table, edge_table->source_pg_table);
	RecordVertexJoin(vertex_joins, next_binding, edge_table->destination_pk, additional_edge_alias,
	                 edge_table->destination_fk, edge_table, edge_table->destination_pg_table);
}

PathElement *PGQMatchFunction::HandleNestedSubPath(unique_ptr<PathReference> &path_reference,
                                                   vector<unique_ptr<ParsedExpression>> &conditions,
                                                   idx_t element_idx) {
	auto subpath = reinterpret_cast<SubPath *>(path_reference.get());
	return GetPathElement(subpath->path_list[element_idx]);
}

unique_ptr<ParsedExpression> PGQMatchFunction::CreateWhereClause(vector<unique_ptr<ParsedExpression>> &conditions) {
	unique_ptr<ParsedExpression> where_clause;
	for (auto &condition : conditions) {
		if (where_clause) {
			where_clause = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(where_clause),
			                                                std::move(condition));
		} else {
			where_clause = std::move(condition);
		}
	}
	return where_clause;
}

unique_ptr<CommonTableExpressionInfo>
PGQMatchFunction::GenerateShortestPathCTE(CreatePropertyGraphInfo &pg_table, SubPath *edge_subpath,
                                          PathElement *previous_vertex_element, PathElement *next_vertex_element,
                                          vector<unique_ptr<ParsedExpression>> &path_finding_conditions,
                                          const PathFindingCSR &csr) {
	auto edge_element = GetPathElement(edge_subpath->path_list[0]);
	auto edge_table = FindGraphTable(edge_element->label, pg_table);

	// With a lower bound the shortest path may be shorter than allowed (a source reaches itself in zero steps), so
	// shortestpathbounded() builds the shortest walk within the bounds instead. The filter from
	// AddPathQuantifierCondition (iterativelengthbounded, which builds no path) drops the pairs without such a walk
	// first, so the path is built once, for the pairs that remain.
	const bool bounded = edge_subpath->lower > 0;
	const bool heterogeneous = !IsSameGraphVertexReference(*edge_table);
	// Over an edge table between two different vertex tables the endpoints can come from either table (in both
	// orders for an undirected edge), so take them from the vertex patterns.
	const auto previous_vertex_table =
	    heterogeneous ? FindGraphTable(previous_vertex_element->label, pg_table) : edge_table->source_pg_table;
	const auto next_vertex_table =
	    heterogeneous ? FindGraphTable(next_vertex_element->label, pg_table) : edge_table->destination_pg_table;
	const auto &previous_binding = previous_vertex_element->variable_binding;
	const auto &next_binding = next_vertex_element->variable_binding;
	// (prev)<-[e]-(next) is (next)-[e]->(prev): search the directed CSR from next to prev, and reverse the path that
	// is found so that it still reads from prev to next.
	const bool reversed = edge_element->match_type == PGQMatchType::MATCH_EDGE_LEFT;
	const auto &from_binding = reversed ? next_binding : previous_binding;
	const auto &to_binding = reversed ? previous_binding : next_binding;
	const auto &from_table = reversed ? next_vertex_table : previous_vertex_table;
	const auto &to_table = reversed ? previous_vertex_table : next_vertex_table;
	path_finding_conditions.push_back(
	    AddPathQuantifierCondition(from_binding, to_binding, from_table, to_table, edge_table, edge_subpath, csr));

	std::ostringstream path;
	path << (bounded ? "shortestpathbounded(" : "shortestpath(") << csr.csr_id << ", ("
	     << PGQPathFindingVertexCount(*edge_table, previous_binding) << "), "
	     << PGQPathFindingVertexId(*edge_table, from_table, from_binding) << ", "
	     << PGQPathFindingVertexId(*edge_table, to_table, to_binding);
	if (bounded) {
		// Adding the CSR count column (always 0) makes the call depend on the CSR CTE, which must run first.
		path << ", add(" << DuckPGQSQL::Column(string("temp"), csr.count_alias) << ", " << edge_subpath->lower << "), "
		     << edge_subpath->upper;
	}
	path << ")";

	std::ostringstream query;
	query << "SELECT " << (reversed ? "list_reverse(" : "");
	if (heterogeneous) {
		// The path lists CSR vertex ids at the odd positions; give the destination vertices their own rowids back.
		const auto offset = DuckPGQSQL::Column(string("n"), string("__pgq_offset"));
		query << "list_transform(" << path.str()
		      << ", lambda __pgq_element, __pgq_index: CASE WHEN __pgq_index % 2 = 1 AND __pgq_element >= " << offset
		      << " THEN __pgq_element - " << offset << " ELSE __pgq_element END)";
	} else {
		query << path.str();
	}
	query << (reversed ? ")" : "") << " AS path, " << DuckPGQSQL::Column(string("rowid"), previous_binding)
	      << " AS src_rowid, " << DuckPGQSQL::Column(string("rowid"), next_binding) << " AS dst_rowid FROM "
	      << DuckPGQSQL::TableRef(*previous_vertex_table, previous_binding) << " CROSS JOIN "
	      << DuckPGQSQL::TableRef(*next_vertex_table, next_binding) << " CROSS JOIN (SELECT multiply(0, count("
	      << csr.cte_name << ".temp)) AS temp FROM " << csr.cte_name << ") AS " << csr.count_alias;
	if (heterogeneous) {
		query << " CROSS JOIN (SELECT (" << PathFindingSourceCountSQL(*edge_table) << ") AS n) AS __pgq_offset";
	}

	auto select_statement = DuckPGQSQL::ParseSelect(query.str());
	select_statement->node->Cast<SelectNode>().where_clause = CreateWhereClause(path_finding_conditions);
	auto cte_info = make_uniq<CommonTableExpressionInfo>();
	cte_info->query_node = std::move(select_statement->node);
	return cte_info;
}

unique_ptr<ParsedExpression>
PGQMatchFunction::CreatePathFindingFunction(vector<unique_ptr<PathReference>> &path_list,
                                            CreatePropertyGraphInfo &pg_table, const string &path_variable,
                                            unique_ptr<SelectNode> &final_select_node,
                                            vector<unique_ptr<ParsedExpression>> &conditions, PathFindingCSRs &csrs) {
	// This method will return a SubqueryRef of a list of rowids
	// For every vertex and edge element, we add the rowid to the list using
	// list_append, or list_prepend The difficulty is that there may be a
	// (un)bounded path pattern at some point in the query This is computed using
	// the shortestpath() UDF and returns a list. This list will be part of the
	// full list of element rowids, using list_concat. For now we will only
	// support returning rowids

	unique_ptr<ParsedExpression> final_list;
	vector<unique_ptr<ParsedExpression>> path_finding_conditions;
	auto previous_vertex_element = GetPathElement(path_list[0]);
	SubPath *previous_vertex_subpath = nullptr; // NOLINT
	if (!previous_vertex_element) {
		// We hit a vertex element with a WHERE, but we only care about the rowid
		// here
		// In the future this might be a recursive path pattern
		previous_vertex_subpath = reinterpret_cast<SubPath *>(path_list[0].get());
		previous_vertex_element = GetPathElement(previous_vertex_subpath->path_list[0]);
	}

	for (idx_t idx_i = 1; idx_i < path_list.size(); idx_i = idx_i + 2) {
		auto next_vertex_element = GetPathElement(path_list[idx_i + 1]);
		SubPath *next_vertex_subpath = nullptr; // NOLINT
		if (!next_vertex_element) {
			next_vertex_subpath = reinterpret_cast<SubPath *>(path_list[idx_i + 1].get());
			next_vertex_element = GetPathElement(next_vertex_subpath->path_list[0]);
		}

		auto edge_element = GetPathElement(path_list[idx_i]);
		if (!edge_element) {
			auto edge_subpath = reinterpret_cast<SubPath *>(path_list[idx_i].get());
			if (edge_subpath->upper > 1) {
				// (un)bounded shortest path
				// Add the shortest path UDF as a CTE
				if (previous_vertex_subpath && previous_vertex_subpath->where_clause) {
					path_finding_conditions.push_back(std::move(previous_vertex_subpath->where_clause));
				}
				if (next_vertex_subpath && next_vertex_subpath->where_clause) {
					path_finding_conditions.push_back(std::move(next_vertex_subpath->where_clause));
				}
				edge_element = reinterpret_cast<PathElement *>(edge_subpath->path_list[0].get());
				if (edge_element->match_type == PGQMatchType::MATCH_EDGE_LEFT_RIGHT) {
					throw NotImplementedException("Cannot do shortest path for edge type %s", "MATCH_EDGE_LEFT_RIGHT");
				}
				// A left-pointing edge is searched from the next vertex to the previous one, as in AddPathFinding.
				const bool reversed = edge_element->match_type == PGQMatchType::MATCH_EDGE_LEFT;
				const auto &csr = GetPathFindingCSR(
				    csrs, final_select_node, FindGraphTable(edge_element->label, pg_table),
				    edge_element->match_type != PGQMatchType::MATCH_EDGE_ANY,
				    reversed ? next_vertex_element->variable_binding : previous_vertex_element->variable_binding,
				    edge_element->variable_binding,
				    reversed ? previous_vertex_element->variable_binding : next_vertex_element->variable_binding,
				    *edge_subpath);
				// Every quantified edge of the path gets its own shortest-path CTE; a second call for the same path
				// (element_id and path_length of one path, say) reuses it.
				auto shortest_path_entry = csrs.shortest_path_ctes.find(edge_element->variable_binding);
				string shortest_path_cte_name;
				if (shortest_path_entry != csrs.shortest_path_ctes.end()) {
					shortest_path_cte_name = shortest_path_entry->second;
				} else {
					const auto shortest_path_idx = csrs.shortest_path_ctes.size();
					shortest_path_cte_name = shortest_path_idx == 0
					                             ? string("shortest_path_cte")
					                             : "shortest_path_cte" + std::to_string(shortest_path_idx);
					csrs.shortest_path_ctes[edge_element->variable_binding] = shortest_path_cte_name;
					final_select_node->cte_map.map[PGQIdentifier(shortest_path_cte_name)] =
					    GenerateShortestPathCTE(pg_table, edge_subpath, previous_vertex_element, next_vertex_element,
					                            path_finding_conditions, csr);
					path_finding_conditions.clear();
					PGQAppendCrossJoin(final_select_node->from_table,
					                   DuckPGQSQL::ParseFromTableRef(shortest_path_cte_name));

					conditions.push_back(make_uniq<ComparisonExpression>(
					    ExpressionType::COMPARE_EQUAL, PGQColumnRef(string("src_rowid"), shortest_path_cte_name),
					    PGQColumnRef(string("rowid"), previous_vertex_element->variable_binding)));
					conditions.push_back(make_uniq<ComparisonExpression>(
					    ExpressionType::COMPARE_EQUAL, PGQColumnRef(string("dst_rowid"), shortest_path_cte_name),
					    PGQColumnRef(string("rowid"), next_vertex_element->variable_binding)));
				}
				auto shortest_path_ref = PGQColumnRef(string("path"), shortest_path_cte_name);
				if (!final_list) {
					final_list = std::move(shortest_path_ref);
				} else {
					auto pop_front_shortest_path_children = vector<unique_ptr<ParsedExpression>>();
					pop_front_shortest_path_children.push_back(std::move(shortest_path_ref));
					auto pop_front =
					    make_uniq<FunctionExpression>("array_pop_front", std::move(pop_front_shortest_path_children));

					auto final_list_children = vector<unique_ptr<ParsedExpression>>();
					final_list_children.push_back(std::move(final_list));
					final_list_children.push_back(std::move(pop_front));
					final_list = make_uniq<FunctionExpression>("list_concat", std::move(final_list_children));
				}
				// Set next vertex to be previous
				previous_vertex_element = next_vertex_element;
				previous_vertex_subpath = next_vertex_subpath;
				continue;
			}
			// A previous call for the same path (element_id and path_length, say) may have moved the clauses already.
			if (previous_vertex_subpath && previous_vertex_subpath->where_clause) {
				conditions.push_back(std::move(previous_vertex_subpath->where_clause));
			}
			if (next_vertex_subpath && next_vertex_subpath->where_clause) {
				conditions.push_back(std::move(next_vertex_subpath->where_clause));
			}
			edge_element = GetPathElement(edge_subpath->path_list[0]);
			if (edge_subpath->upper == 0) {
				// {0,0} traverses no edge: the path stays at the previous vertex, which is also the next one.
				if (!final_list) {
					auto single_vertex_children = vector<unique_ptr<ParsedExpression>>();
					single_vertex_children.push_back(
					    PGQColumnRef(string("rowid"), previous_vertex_element->variable_binding));
					final_list = make_uniq<FunctionExpression>("list_value", std::move(single_vertex_children));
				}
				previous_vertex_element = next_vertex_element;
				previous_vertex_subpath = next_vertex_subpath;
				continue;
			}
		}
		auto previous_rowid = PGQColumnRef(string("rowid"), previous_vertex_element->variable_binding);
		auto edge_rowid = PGQColumnRef(string("rowid"), edge_element->variable_binding);
		auto next_rowid = PGQColumnRef(string("rowid"), next_vertex_element->variable_binding);
		auto starting_list_children = vector<unique_ptr<ParsedExpression>>();

		if (!final_list) {
			starting_list_children.push_back(std::move(previous_rowid));
			starting_list_children.push_back(std::move(edge_rowid));
			starting_list_children.push_back(std::move(next_rowid));
			final_list = make_uniq<FunctionExpression>("list_value", std::move(starting_list_children));
		} else {
			starting_list_children.push_back(std::move(edge_rowid));
			starting_list_children.push_back(std::move(next_rowid));
			auto next_elements_list = make_uniq<FunctionExpression>("list_value", std::move(starting_list_children));
			auto final_list_children = vector<unique_ptr<ParsedExpression>>();
			final_list_children.push_back(std::move(final_list));
			final_list_children.push_back(std::move(next_elements_list));
			final_list = make_uniq<FunctionExpression>("list_concat", std::move(final_list_children));
		}
		previous_vertex_element = next_vertex_element;
		previous_vertex_subpath = next_vertex_subpath;
	}

	return final_list;
}

void PGQMatchFunction::AddEdgeJoins(const shared_ptr<PropertyGraphTable> &edge_table,
                                    const shared_ptr<PropertyGraphTable> &previous_vertex_table,
                                    const shared_ptr<PropertyGraphTable> &next_vertex_table, PGQMatchType edge_type,
                                    const string &edge_binding, const string &prev_binding, const string &next_binding,
                                    VertexJoinMap &vertex_joins,
                                    case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                                    int32_t &extra_alias_counter, unique_ptr<TableRef> &from_clause) {
	if (edge_type != PGQMatchType::MATCH_EDGE_ANY) {
		alias_map[edge_binding] = edge_table;
	}
	switch (edge_type) {
	case PGQMatchType::MATCH_EDGE_ANY: {
		EdgeTypeAny(edge_table, edge_binding, prev_binding, next_binding, vertex_joins, from_clause);
		break;
	}
	case PGQMatchType::MATCH_EDGE_LEFT:
		EdgeTypeLeft(edge_table, next_vertex_table->table_name, previous_vertex_table->table_name, edge_binding,
		             prev_binding, next_binding, vertex_joins);
		break;
	case PGQMatchType::MATCH_EDGE_RIGHT:
		EdgeTypeRight(edge_table, next_vertex_table->table_name, previous_vertex_table->table_name, edge_binding,
		              prev_binding, next_binding, vertex_joins);
		break;
	case PGQMatchType::MATCH_EDGE_LEFT_RIGHT: {
		EdgeTypeLeftRight(edge_table, edge_binding, prev_binding, next_binding, vertex_joins, alias_map,
		                  extra_alias_counter);
		break;
	}
	default:
		throw InternalException("Unknown match type found");
	}
}

unique_ptr<ParsedExpression> PGQMatchFunction::AddPathQuantifierCondition(
    const string &prev_binding, const string &next_binding, const shared_ptr<PropertyGraphTable> &prev_table,
    const shared_ptr<PropertyGraphTable> &next_table, const shared_ptr<PropertyGraphTable> &edge_table,
    const SubPath *subpath, const PathFindingCSR &csr) {
	const auto vertex_count = PGQPathFindingVertexCount(*edge_table, prev_binding);
	const auto prev_id = PGQPathFindingVertexId(*edge_table, prev_table, prev_binding);
	const auto next_id = PGQPathFindingVertexId(*edge_table, next_table, next_binding);
	std::ostringstream expression;
	if (subpath->lower > 0) {
		// The shortest path may be shorter than the lower bound while a longer walk fits: ask for a walk within the
		// bounds instead of filtering on the shortest length. Only its length is computed, no path is built.
		expression << "iterativelengthbounded(" << csr.csr_id << ", (" << vertex_count << "), " << prev_id << ", "
		           << next_id << ", add(" << DuckPGQSQL::Column(string("temp"), csr.count_alias) << ", "
		           << subpath->lower << "), " << subpath->upper << ") IS NOT NULL";
		return DuckPGQSQL::ParseExpression(expression.str());
	}
	expression << "add(" << DuckPGQSQL::Column(string("temp"), csr.count_alias) << ", iterativelength(" << csr.csr_id
	           << ", (" << vertex_count << "), " << prev_id << ", " << next_id << "))";
	if (subpath->upper == NumericLimits<int64_t>::Maximum()) {
		expression << " >= " << subpath->lower;
		return DuckPGQSQL::ParseExpression(expression.str());
	}
	expression << " BETWEEN " << subpath->lower << " AND " << subpath->upper;
	return DuckPGQSQL::ParseExpression(expression.str());
}

void PGQMatchFunction::AddPathFinding(unique_ptr<SelectNode> &select_node,
                                      vector<unique_ptr<ParsedExpression>> &conditions, const string &prev_binding,
                                      const string &edge_binding, const string &next_binding,
                                      const shared_ptr<PropertyGraphTable> &prev_table,
                                      const shared_ptr<PropertyGraphTable> &next_table,
                                      const shared_ptr<PropertyGraphTable> &edge_table,
                                      CreatePropertyGraphInfo &pg_table, SubPath *subpath, PGQMatchType edge_type,
                                      VertexJoinMap &vertex_joins, PathFindingCSRs &csrs) {
	// Path-finding needs the endpoint tables for their row ids and the CSR; never eliminate them.
	vertex_joins.MarkRequired(prev_binding);
	vertex_joins.MarkRequired(next_binding);
	if (edge_type == PGQMatchType::MATCH_EDGE_LEFT_RIGHT) {
		throw NotImplementedException("Cannot do shortest path for edge type %s", "MATCH_EDGE_LEFT_RIGHT");
	}
	// (prev)<-[e]-(next) is (next)-[e]->(prev): search the directed CSR from next to prev.
	const bool reversed = edge_type == PGQMatchType::MATCH_EDGE_LEFT;
	const auto &src_binding = reversed ? next_binding : prev_binding;
	const auto &dst_binding = reversed ? prev_binding : next_binding;
	const auto &src_table = reversed ? next_table : prev_table;
	const auto &dst_table = reversed ? prev_table : next_table;
	//! START
	//! FROM (SELECT count(cte<n>.temp) * 0 as temp from cte<n>) __x<n>
	auto &csr = GetPathFindingCSR(csrs, select_node, edge_table, edge_type != PGQMatchType::MATCH_EDGE_ANY, src_binding,
	                              edge_binding, dst_binding, *subpath);
	if (csrs.shortest_path_ctes.find(edge_binding) != csrs.shortest_path_ctes.end()) {
		// A shortest-path CTE of a named path already applies the quantifier to this edge.
		return;
	}
	if (!csr.joined_in_main_query) {
		PGQAppendCrossJoin(select_node->from_table, CreateCountCTESubquery(csr));
		csr.joined_in_main_query = true;
	}
	//! END
	//! FROM (SELECT count(cte<n>.temp) * 0 as temp from cte<n>) __x<n>

	//! START
	//! WHERE __x<n>.temp + iterativelength(<csr_id>, (SELECT count(c.id)
	//!       from dst c, a.rowid, b.rowid) between lower and upper
	conditions.push_back(
	    AddPathQuantifierCondition(src_binding, dst_binding, src_table, dst_table, edge_table, subpath, csr));
	//! END
	//! WHERE __x<n>.temp + iterativelength(<csr_id>, (SELECT count(s.id)
	//! from src s, a.rowid, b.rowid) between lower and upper
}

void PGQMatchFunction::CheckNamedSubpath(SubPath &subpath, MatchExpression &original_ref,
                                         CreatePropertyGraphInfo &pg_table, unique_ptr<SelectNode> &final_select_node,
                                         vector<unique_ptr<ParsedExpression>> &conditions, PathFindingCSRs &csrs) {
	for (idx_t idx_i = 0; idx_i < original_ref.column_list.size(); idx_i++) {
		auto parsed_ref = dynamic_cast<FunctionExpression *>(original_ref.column_list[idx_i].get());
		if (parsed_ref == nullptr) {
			continue;
		}
		if (parsed_ref->GetArgumentsMutable().empty()) {
			continue;
		}
		auto column_ref =
		    dynamic_cast<ColumnRefExpression *>(parsed_ref->GetArgumentsMutable()[0].GetExpressionMutable().get());
		if (column_ref == nullptr) {
			continue;
		}

		if (column_ref->ColumnNames()[0] != subpath.path_variable) {
			continue;
		}
		// Trying to check parsed_ref->alias directly leads to a segfault
		string column_alias = parsed_ref->GetAlias().GetIdentifierName();
		if (parsed_ref->FunctionName() == "element_id") {
			// Check subpath name matches the column referenced in the function -->
			// element_id(named_subpath)
			auto shortest_path_function = CreatePathFindingFunction(subpath.path_list, pg_table, subpath.path_variable,
			                                                        final_select_node, conditions, csrs);

			if (column_alias.empty()) {
				SetExpressionAlias(*shortest_path_function, "element_id(" + subpath.path_variable + ")");
			} else {
				SetExpressionAlias(*shortest_path_function, column_alias);
			}
			original_ref.column_list.erase(original_ref.column_list.begin() + static_cast<int64_t>(idx_i));
			original_ref.column_list.insert(original_ref.column_list.begin() + static_cast<int64_t>(idx_i),
			                                std::move(shortest_path_function));
		} else if (parsed_ref->FunctionName() == "path_length") {
			auto shortest_path_function = CreatePathFindingFunction(subpath.path_list, pg_table, subpath.path_variable,
			                                                        final_select_node, conditions, csrs);
			auto path_len_children = vector<unique_ptr<ParsedExpression>>();
			path_len_children.push_back(std::move(shortest_path_function));
			auto path_len = make_uniq<FunctionExpression>("len", std::move(path_len_children));
			auto constant_two = ConstantExpression::Integer(2);
			vector<unique_ptr<ParsedExpression>> div_children;
			div_children.push_back(std::move(path_len));
			div_children.push_back(std::move(constant_two));
			auto path_length_function = make_uniq<FunctionExpression>("//", std::move(div_children));
			SetExpressionAlias(*path_length_function,
			                   column_alias.empty() ? "path_length(" + subpath.path_variable + ")" : column_alias);
			original_ref.column_list.erase(original_ref.column_list.begin() + static_cast<int64_t>(idx_i));
			original_ref.column_list.insert(original_ref.column_list.begin() + static_cast<int64_t>(idx_i),
			                                std::move(path_length_function));
		} else if (parsed_ref->FunctionName() == "vertices" || parsed_ref->FunctionName() == "edges") {
			auto list_slice_children = vector<unique_ptr<ParsedExpression>>();
			auto shortest_path_function = CreatePathFindingFunction(subpath.path_list, pg_table, subpath.path_variable,
			                                                        final_select_node, conditions, csrs);
			list_slice_children.push_back(std::move(shortest_path_function));

			if (parsed_ref->FunctionName() == "vertices") {
				list_slice_children.push_back(ConstantExpression::Integer(1));
			} else {
				list_slice_children.push_back(ConstantExpression::Integer(2));
			}
			auto slice_end = ConstantExpression::Integer(-1);
			auto slice_step = ConstantExpression::Integer(2);

			list_slice_children.push_back(std::move(slice_end));
			list_slice_children.push_back(std::move(slice_step));
			auto list_slice = make_uniq<FunctionExpression>("list_slice", std::move(list_slice_children));
			if (parsed_ref->FunctionName() == "vertices") {
				SetExpressionAlias(*list_slice,
				                   column_alias.empty() ? "vertices(" + subpath.path_variable + ")" : column_alias);
			} else {
				SetExpressionAlias(*list_slice,
				                   column_alias.empty() ? "edges(" + subpath.path_variable + ")" : column_alias);
			}
			original_ref.column_list.erase(original_ref.column_list.begin() + static_cast<int64_t>(idx_i));
			original_ref.column_list.insert(original_ref.column_list.begin() + static_cast<int64_t>(idx_i),
			                                std::move(list_slice));
		}
	}
}

void PGQMatchFunction::ProcessPathList(vector<unique_ptr<PathReference>> &path_list,
                                       vector<unique_ptr<ParsedExpression>> &conditions,
                                       unique_ptr<SelectNode> &final_select_node,
                                       case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                                       CreatePropertyGraphInfo &pg_table, int32_t &extra_alias_counter,
                                       MatchExpression &original_ref, VertexJoinMap &vertex_joins,
                                       PathFindingCSRs &csrs, OptionalMatches &optional_matches) {
	PathElement *previous_vertex_element = GetPathElement(path_list[0]);
	if (!previous_vertex_element) {
		const auto previous_vertex_subpath = reinterpret_cast<SubPath *>(path_list[0].get());
		if (previous_vertex_subpath->where_clause) {
			conditions.push_back(std::move(previous_vertex_subpath->where_clause));
		}
		if (!previous_vertex_subpath->path_variable.empty() && previous_vertex_subpath->path_list.size() > 1) {
			if (PGQHasOptionalEdge(previous_vertex_subpath->path_list)) {
				throw NotImplementedException("A path variable over an edge quantified with ? is not supported yet.");
			}
			CheckNamedSubpath(*previous_vertex_subpath, original_ref, pg_table, final_select_node, conditions, csrs);
		}
		if (previous_vertex_subpath->path_list.size() == 1) {
			previous_vertex_element = GetPathElement(previous_vertex_subpath->path_list[0]);
		} else {
			// Add the shortest path if the name is found in the column_list
			ProcessPathList(previous_vertex_subpath->path_list, conditions, final_select_node, alias_map, pg_table,
			                extra_alias_counter, original_ref, vertex_joins, csrs, optional_matches);
			return;
		}
	}
	auto previous_vertex_table = FindGraphTable(previous_vertex_element->label, pg_table);
	CheckInheritance(previous_vertex_table, previous_vertex_element, conditions);
	alias_map[previous_vertex_element->variable_binding] = previous_vertex_table;

	for (idx_t idx_j = 1; idx_j < path_list.size(); idx_j = idx_j + 2) {
		auto optional_edge = GetSubPath(path_list[idx_j]);
		if (optional_edge && optional_edge->optional) {
			// Always the last edge of the path list, see AddOptionalSegment.
			AddOptionalSegment(path_list, idx_j, *previous_vertex_element, previous_vertex_table, pg_table,
			                   extra_alias_counter, vertex_joins, optional_matches);
			return;
		}
		PathElement *next_vertex_element = GetPathElement(path_list[idx_j + 1]);
		if (!next_vertex_element) {
			auto next_vertex_subpath = reinterpret_cast<SubPath *>(path_list[idx_j + 1].get());
			if (next_vertex_subpath->path_list.size() > 1) {
				throw NotImplementedException("Recursive patterns are not yet supported.");
			}
			if (next_vertex_subpath->where_clause) {
				conditions.push_back(std::move(next_vertex_subpath->where_clause));
			}
			next_vertex_element = GetPathElement(next_vertex_subpath->path_list[0]);
		}
		if (next_vertex_element->match_type != PGQMatchType::MATCH_VERTEX ||
		    previous_vertex_element->match_type != PGQMatchType::MATCH_VERTEX) {
			throw BinderException("Vertex and edge patterns must be alternated.");
		}
		auto next_vertex_table = FindGraphTable(next_vertex_element->label, pg_table);
		CheckInheritance(next_vertex_table, next_vertex_element, conditions);
		alias_map[next_vertex_element->variable_binding] = next_vertex_table;

		PathElement *edge_element = GetPathElement(path_list[idx_j]);
		if (!edge_element) {
			// We are dealing with a subpath
			auto edge_subpath = reinterpret_cast<SubPath *>(path_list[idx_j].get());
			// With zero iterations the edge pattern is never evaluated, so its WHERE does not apply. With more than one
			// iteration the edge variable is not bound in this query: the WHERE filters the edges of the CSR instead,
			// see PGQQuantifiedEdgeFilter.
			if (edge_subpath->where_clause && edge_subpath->upper == 1) {
				conditions.push_back(std::move(edge_subpath->where_clause));
			}
			if (edge_subpath->path_list.size() > 1) {
				throw NotImplementedException("Subpath on an edge is not yet supported.");
			}
			edge_element = GetPathElement(edge_subpath->path_list[0]);
			auto edge_table = FindGraphTable(edge_element->label, pg_table);

			if (edge_subpath->upper == 0) {
				// {0,0} traverses no edge, so the next vertex is the previous vertex itself.
				vertex_joins.MarkRequired(previous_vertex_element->variable_binding);
				vertex_joins.MarkRequired(next_vertex_element->variable_binding);
				if (previous_vertex_table == next_vertex_table) {
					conditions.push_back(make_uniq<ComparisonExpression>(
					    ExpressionType::COMPARE_EQUAL,
					    PGQColumnRef(string("rowid"), previous_vertex_element->variable_binding),
					    PGQColumnRef(string("rowid"), next_vertex_element->variable_binding)));
				} else {
					// Vertices of different tables are never the same vertex.
					conditions.push_back(ConstantExpression::Boolean(false));
				}
			} else if (edge_subpath->upper > 1) {
				// Add the path-finding
				AddPathFinding(final_select_node, conditions, previous_vertex_element->variable_binding,
				               edge_element->variable_binding, next_vertex_element->variable_binding,
				               previous_vertex_table, next_vertex_table, edge_table, pg_table, edge_subpath,
				               edge_element->match_type, vertex_joins, csrs);
			} else {
				AddEdgeJoins(edge_table, previous_vertex_table, next_vertex_table, edge_element->match_type,
				             edge_element->variable_binding, previous_vertex_element->variable_binding,
				             next_vertex_element->variable_binding, vertex_joins, alias_map, extra_alias_counter,
				             final_select_node->from_table);
			}
		} else {
			// The edge element is a path element without WHERE or path-finding.
			auto edge_table = FindGraphTable(edge_element->label, pg_table);
			CheckInheritance(edge_table, edge_element, conditions);
			// check aliases
			AddEdgeJoins(edge_table, previous_vertex_table, next_vertex_table, edge_element->match_type,
			             edge_element->variable_binding, previous_vertex_element->variable_binding,
			             next_vertex_element->variable_binding, vertex_joins, alias_map, extra_alias_counter,
			             final_select_node->from_table);
			// Check the edge type
			// If (a)-[b]->(c) 	-> 	b.src = a.id AND b.dst = c.id
			// If (a)<-[b]-(c) 	-> 	b.dst = a.id AND b.src = c.id
			// If (a)-[b]-(c)  	-> 	(b.src = a.id AND b.dst = c.id)
			//              FROM (src, dst, * from b UNION ALL dst, src, * from b)
			// If (a)<-[b]->(c)	->  (b.src = a.id AND b.dst = c.id) AND
			//						(b.dst = a.id AND b.src
			//= c.id)
		}
		previous_vertex_element = next_vertex_element;
		previous_vertex_table = next_vertex_table;
	}
}

void PGQMatchFunction::AddOptionalSegment(vector<unique_ptr<PathReference>> &path_list, idx_t edge_idx,
                                          const PathElement &prev_vertex_element,
                                          const shared_ptr<PropertyGraphTable> &prev_vertex_table,
                                          CreatePropertyGraphInfo &pg_table, int32_t &extra_alias_counter,
                                          VertexJoinMap &vertex_joins, OptionalMatches &optional_matches) {
	auto &edge_subpath = *GetSubPath(path_list[edge_idx]);
	if (edge_subpath.path_list.size() != 1 || !GetPathElement(edge_subpath.path_list[0])) {
		throw NotImplementedException("Subpath on an edge is not yet supported.");
	}
	auto &edge_element = *GetPathElement(edge_subpath.path_list[0]);
	// path_list alternates vertex, edge, vertex, ...: the vertex after the edge must be the last element.
	// Joins that continue from the optional vertex would have to be optional too; only a trailing edge is supported.
	const idx_t next_vertex_idx = edge_idx + 1;
	const bool edge_is_last_in_path = next_vertex_idx == path_list.size() - 1;
	if (!edge_is_last_in_path) {
		throw NotImplementedException("An edge quantified with ? must be the last edge of its path pattern. Start a "
		                              "separate path pattern from the vertex before it instead.");
	}
	OptionalMatchSegment segment;
	segment.prev_binding = Identifier(prev_vertex_element.variable_binding);
	PathElement *next_vertex_element = GetPathElement(path_list[next_vertex_idx]);
	if (!next_vertex_element) {
		auto next_vertex_subpath = GetSubPath(path_list[next_vertex_idx]);
		if (next_vertex_subpath->path_list.size() > 1) {
			throw NotImplementedException("Recursive patterns are not yet supported.");
		}
		if (next_vertex_subpath->where_clause) {
			segment.conditions.push_back(std::move(next_vertex_subpath->where_clause));
		}
		next_vertex_element = GetPathElement(next_vertex_subpath->path_list[0]);
	}
	if (next_vertex_element->match_type != PGQMatchType::MATCH_VERTEX) {
		throw BinderException("Vertex and edge patterns must be alternated.");
	}
	for (auto binding : {&edge_element.variable_binding, &next_vertex_element->variable_binding}) {
		if (optional_matches.binding_counts[*binding] > 1) {
			throw NotImplementedException("The variable %s of an edge quantified with ? or of the vertex after it "
			                              "cannot be used elsewhere in the pattern.",
			                              *binding);
		}
	}
	auto next_vertex_table = FindGraphTable(next_vertex_element->label, pg_table);
	CheckInheritance(next_vertex_table, next_vertex_element, segment.conditions);
	segment.alias_map[next_vertex_element->variable_binding] = next_vertex_table;

	if (edge_subpath.where_clause) {
		segment.conditions.push_back(std::move(edge_subpath.where_clause));
	}
	auto edge_table = FindGraphTable(edge_element.label, pg_table);
	CheckInheritance(edge_table, &edge_element, segment.conditions);
	AddEdgeJoins(edge_table, prev_vertex_table, next_vertex_table, edge_element.match_type,
	             edge_element.variable_binding, prev_vertex_element.variable_binding,
	             next_vertex_element->variable_binding, segment.vertex_joins, segment.alias_map, extra_alias_counter,
	             segment.from_clause);
	// The LEFT JOIN condition references the vertex before the edge by its key.
	vertex_joins.MarkRequired(prev_vertex_element.variable_binding);
	optional_matches.segments.push_back(std::move(segment));
}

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
		// 'shortest_path_cte' is a special table populated by pgq.
		if (column_names[0] == "shortest_path_cte") {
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

//------------------------------------------------------------------------------
// Label disjunctions
//------------------------------------------------------------------------------
namespace {

// The labels of a label disjunction that name one element table, in the order written.
struct PGQLabelGroup {
	shared_ptr<PropertyGraphTable> table;
	vector<string> labels;
};

// An element variable with a label disjunction A|B|...: the label expression as written and its labels grouped by
// element table.
struct PGQDisjunctionVariable {
	vector<string> label_disjunction;
	vector<PGQLabelGroup> groups;
};

// The most combinations of element tables a MATCH with label disjunctions is translated into.
constexpr idx_t PGQ_MAX_LABEL_COMBINATIONS = 1024;

void PGQSetLabels(PathElement &element, const PGQLabelGroup &group) {
	element.label = group.labels[0];
	element.label_disjunction.clear();
	if (group.labels.size() > 1) {
		element.label_disjunction = group.labels;
	}
}

void PGQCheckNoDisjunction(PathReference &path_reference, const string &message) {
	if (path_reference.path_reference_type == PGQPathReferenceType::SUBPATH) {
		for (auto &child : reinterpret_cast<SubPath &>(path_reference).path_list) {
			PGQCheckNoDisjunction(*child, message);
		}
		return;
	}
	auto &element = reinterpret_cast<PathElement &>(path_reference);
	if (!element.label_disjunction.empty()) {
		throw NotImplementedException(message, element.ToString());
	}
}

// A label disjunction that names several element tables is translated as one MATCH per table, so it cannot occur
// where the rows of the element are not independent of each other: on a quantified edge, whose path may mix edges of
// the tables, and on an edge quantified with ? and the vertex after it, which are LEFT JOINed.
void PGQCheckDisjunctionPositions(vector<unique_ptr<PathReference>> &path_list) {
	for (idx_t i = 0; i < path_list.size(); i++) {
		if (path_list[i]->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = reinterpret_cast<SubPath &>(*path_list[i]);
		bool quantified = subpath.lower != 1 || subpath.upper != 1 || subpath.optional;
		if (!quantified) {
			PGQCheckDisjunctionPositions(subpath.path_list);
			continue;
		}
		PGQCheckNoDisjunction(subpath, "Label disjunction on the quantified edge %s is not supported yet");
		if (subpath.optional && i + 1 < path_list.size()) {
			PGQCheckNoDisjunction(
			    *path_list[i + 1],
			    "Label disjunction on the vertex %s after an edge quantified with ? is not supported yet");
		}
	}
}

// Whether every edge of the branch can connect the tables its endpoint vertices are bound to. A combination of element
// tables that no edge table connects matches no rows.
bool PGQBranchConnects(MatchExpression &branch, const CreatePropertyGraphInfo &pg_table) {
	for (auto &path_pattern : branch.path_patterns) {
		vector<PathElement *> elements;
		PGQFlattenPathElements(path_pattern->path_elements, elements);
		for (idx_t i = 1; i + 1 < elements.size(); i++) {
			auto &edge = *elements[i];
			auto &prev_vertex = *elements[i - 1];
			auto &next_vertex = *elements[i + 1];
			if (edge.match_type == PGQMatchType::MATCH_VERTEX || prev_vertex.match_type != PGQMatchType::MATCH_VERTEX ||
			    next_vertex.match_type != PGQMatchType::MATCH_VERTEX) {
				continue;
			}
			auto prev_entry = pg_table.label_map.find(prev_vertex.label);
			auto next_entry = pg_table.label_map.find(next_vertex.label);
			if (prev_entry == pg_table.label_map.end() || next_entry == pg_table.label_map.end()) {
				// Unlabeled or unknown: left to the translation.
				continue;
			}
			auto edge_label =
			    edge.label.empty() && PGQVariableIsLabel(edge, pg_table) ? edge.variable_binding : edge.label;
			vector<shared_ptr<PropertyGraphTable>> edge_tables;
			if (edge_label.empty()) {
				edge_tables = pg_table.edge_tables;
			} else {
				auto edge_entry = pg_table.label_map.find(edge_label);
				if (edge_entry == pg_table.label_map.end()) {
					continue;
				}
				edge_tables.push_back(edge_entry->second);
			}
			bool connects = false;
			for (auto &edge_table : edge_tables) {
				if (edge.match_type == PGQMatchType::MATCH_EDGE_LEFT_RIGHT) {
					connects = PGQEdgeTableConnects(*edge_table, PGQMatchType::MATCH_EDGE_RIGHT, prev_entry->second,
					                                next_entry->second) &&
					           PGQEdgeTableConnects(*edge_table, PGQMatchType::MATCH_EDGE_LEFT, prev_entry->second,
					                                next_entry->second);
				} else {
					connects =
					    PGQEdgeTableConnects(*edge_table, edge.match_type, prev_entry->second, next_entry->second);
				}
				if (connects) {
					break;
				}
			}
			if (!connects) {
				return false;
			}
		}
	}
	return true;
}

// In one branch, a property reference <variable>.<property> whose variable is bound to a table without that property,
// while another table of its label disjunction has it, is the null value (SQL/PGQ 11.26).
void PGQNullMissingProperties(unique_ptr<ParsedExpression> &expression,
                              const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &branch_tables,
                              const case_insensitive_map_t<PGQDisjunctionVariable> &variables, bool selected) {
	if (!expression) {
		return;
	}
	if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &column_names = expression->Cast<ColumnRefExpression>().ColumnNames();
		if (column_names.size() != 2) {
			return;
		}
		auto variable = column_names[0].GetIdentifierName();
		auto branch_table = branch_tables.find(variable);
		if (branch_table == branch_tables.end() || branch_table->second->FindPropertyColumn(column_names[1])) {
			return;
		}
		bool known = false;
		for (auto &group : variables.at(variable).groups) {
			known = known || group.table->FindPropertyColumn(column_names[1]);
		}
		if (!known) {
			return;
		}
		auto alias = expression->HasAlias() ? expression->GetAlias() : column_names[1];
		expression = ConstantExpression::Null();
		if (selected) {
			expression->SetAlias(alias);
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(*expression, [&](unique_ptr<ParsedExpression> &child) {
		PGQNullMissingProperties(child, branch_tables, variables, false);
	});
}

void PGQNullMissingProperties(vector<unique_ptr<PathReference>> &path_list,
                              const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &branch_tables,
                              const case_insensitive_map_t<PGQDisjunctionVariable> &variables) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = reinterpret_cast<SubPath &>(*path_reference);
		PGQNullMissingProperties(subpath.where_clause, branch_tables, variables, false);
		PGQNullMissingProperties(subpath.path_list, branch_tables, variables);
	}
}

// UNION BY NAME rejects duplicate names, such as the id of two element variables. Name the later ones name_1,
// name_2, ... as DuckDB names the columns of a subquery, so that the branches still align.
void PGQMakeOutputNamesUnique(SelectNode &node) {
	case_insensitive_set_t names;
	for (auto &expression : node.select_list) {
		if (expression->GetExpressionClass() == ExpressionClass::STAR) {
			return;
		}
		names.insert(expression->GetName().GetIdentifierName());
	}
	case_insensitive_set_t seen;
	for (auto &expression : node.select_list) {
		auto name = expression->GetName().GetIdentifierName();
		if (seen.insert(name).second) {
			continue;
		}
		string unique_name;
		for (idx_t suffix = 1;; suffix++) {
			unique_name = name + "_" + std::to_string(suffix);
			if (!names.count(unique_name) && !seen.count(unique_name)) {
				break;
			}
		}
		seen.insert(unique_name);
		SetExpressionAlias(*expression, unique_name);
	}
}

} // namespace

// Label disjunctions (10.8 <label disjunction>, `(a:A|B)`): an element matches the rows of every element table one of
// its labels names. Labels of one table stay together on the element and are checked by CheckInheritance. When the
// labels of an element variable name several tables, the MATCH is copied once per combination of tables of these
// variables and returned as branches, whose translations are unioned. Combinations that no edge table connects are
// left out. Returns no branches when every element binds to one table; ref is then updated in place.
static vector<unique_ptr<MatchExpression>> PGQExpandLabelDisjunctions(MatchExpression &ref,
                                                                      CreatePropertyGraphInfo &pg_table) {
	vector<PathElement *> elements;
	for (auto &path_pattern : ref.path_patterns) {
		PGQFlattenPathElements(path_pattern->path_elements, elements);
	}
	case_insensitive_map_t<PGQDisjunctionVariable> variables;
	vector<string> variable_order;
	for (auto *element : elements) {
		if (element->label_disjunction.empty()) {
			continue;
		}
		auto entry = variables.find(element->variable_binding);
		if (entry != variables.end()) {
			if (entry->second.label_disjunction != element->label_disjunction) {
				throw NotImplementedException("Element variable %s is used with different label expressions; repeat "
				                              "the same label disjunction",
				                              element->variable_binding);
			}
			continue;
		}
		PGQDisjunctionVariable variable;
		variable.label_disjunction = element->label_disjunction;
		for (auto &label : element->label_disjunction) {
			auto table = PGQMatchFunction::FindGraphTable(label, pg_table);
			auto group = std::find_if(variable.groups.begin(), variable.groups.end(),
			                          [&](const PGQLabelGroup &candidate) { return candidate.table == table; });
			if (group == variable.groups.end()) {
				variable.groups.push_back(PGQLabelGroup {table, {label}});
			} else if (std::find(group->labels.begin(), group->labels.end(), label) == group->labels.end()) {
				group->labels.push_back(label);
			}
		}
		variables[element->variable_binding] = std::move(variable);
		variable_order.push_back(element->variable_binding);
	}
	if (variables.empty()) {
		return {};
	}
	for (auto *element : elements) {
		if (element->label_disjunction.empty() && !element->label.empty() &&
		    variables.count(element->variable_binding)) {
			throw NotImplementedException("Element variable %s is used with different label expressions; repeat the "
			                              "same label disjunction",
			                              element->variable_binding);
		}
	}
	for (auto &path_pattern : ref.path_patterns) {
		PGQCheckDisjunctionPositions(path_pattern->path_elements);
	}

	idx_t combination_count = 1;
	for (auto &variable : variable_order) {
		combination_count *= variables[variable].groups.size();
		if (combination_count > PGQ_MAX_LABEL_COMBINATIONS) {
			throw NotImplementedException("The label disjunctions of the pattern combine more than %llu element tables",
			                              PGQ_MAX_LABEL_COMBINATIONS);
		}
	}
	if (combination_count == 1) {
		for (auto *element : elements) {
			auto entry = variables.find(element->variable_binding);
			if (entry != variables.end()) {
				PGQSetLabels(*element, entry->second.groups[0]);
			}
		}
		return {};
	}

	vector<unique_ptr<MatchExpression>> branches;
	for (idx_t combination = 0; combination < combination_count; combination++) {
		case_insensitive_map_t<shared_ptr<PropertyGraphTable>> branch_tables;
		case_insensitive_map_t<const PGQLabelGroup *> branch_groups;
		auto remainder = combination;
		for (auto &variable_name : variable_order) {
			auto &groups = variables[variable_name].groups;
			auto &group = groups[remainder % groups.size()];
			remainder /= groups.size();
			branch_tables[variable_name] = group.table;
			branch_groups[variable_name] = &group;
		}
		auto branch = unique_ptr_cast<ParsedExpression, MatchExpression>(ref.Copy());
		vector<PathElement *> branch_elements;
		for (auto &path_pattern : branch->path_patterns) {
			PGQFlattenPathElements(path_pattern->path_elements, branch_elements);
		}
		for (auto *element : branch_elements) {
			auto group = branch_groups.find(element->variable_binding);
			if (group != branch_groups.end()) {
				PGQSetLabels(*element, *group->second);
			}
		}
		if (!PGQBranchConnects(*branch, pg_table)) {
			continue;
		}
		for (auto &path_pattern : branch->path_patterns) {
			PGQNullMissingProperties(path_pattern->path_elements, branch_tables, variables);
		}
		for (auto &column : branch->column_list) {
			PGQNullMissingProperties(column, branch_tables, variables, true);
		}
		PGQNullMissingProperties(branch->where_clause, branch_tables, variables, false);
		branches.push_back(std::move(branch));
	}
	if (branches.empty()) {
		throw BinderException("No combination of the labels of the label disjunctions in the pattern is connected by "
		                      "the edge tables of property graph %s",
		                      pg_table.property_graph_name);
	}
	return branches;
}

//------------------------------------------------------------------------------
// ELEMENT_ID and MATCHNUM
//------------------------------------------------------------------------------
// How an element variable of the MATCH is bound, as far as ELEMENT_ID (6.6) is concerned.
struct PGQElementBinding {
	//! Bound to one element per match. The variable of a quantified edge is a group variable instead.
	bool singleton = true;
	//! An undirected edge -[e]-, which is matched through a subquery without the edge's rowid.
	bool undirected_edge = false;
};

struct PGQMatchFunctionContext {
	const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> *element_tables = nullptr;
	case_insensitive_map_t<PGQElementBinding> element_bindings;
	case_insensitive_set_t path_variables;
	//! The expression MATCHNUM() is replaced with; empty when it is not rewritten in this pass.
	string matchnum_sql;
};

static void PGQCollectElementBindings(const vector<unique_ptr<PathReference>> &path_list,
                                      PGQMatchFunctionContext &context, bool in_quantifier) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
			auto &element = path_reference->Cast<PathElement>();
			auto &binding = context.element_bindings[element.variable_binding];
			binding.singleton = binding.singleton && !in_quantifier;
			if (element.match_type == PGQMatchType::MATCH_EDGE_ANY) {
				binding.undirected_edge = true;
			}
			continue;
		}
		auto &subpath = path_reference->Cast<SubPath>();
		if (!subpath.path_variable.empty()) {
			context.path_variables.insert(subpath.path_variable);
		}
		// `?` binds its variables to at most one element (a conditional singleton); any other quantifier makes them
		// group variables. A subpath {1,1} also wraps an element with a WHERE, so it cannot count as quantified.
		const bool quantified = !subpath.optional && (subpath.lower != 1 || subpath.upper != 1);
		PGQCollectElementBindings(subpath.path_list, context, in_quantifier || quantified);
	}
}

// ELEMENT_ID(x) of the element variable x: the element table's main label and the element's rowid, which together
// identify the element within the property graph. NULL when x is not bound, on the optional side of `?`.
static unique_ptr<ParsedExpression> PGQElementIdExpression(const string &variable, const PropertyGraphTable &table) {
	auto rowid = DuckPGQSQL::Column(string("rowid"), variable);
	return DuckPGQSQL::ParseExpression("CASE WHEN " + rowid + " IS NULL THEN NULL ELSE struct_pack(label := " +
	                                       DuckPGQSQL::StringLiteral(table.main_label) + ", rowid := " + rowid +
	                                       ") END",
	                                   "DuckPGQ MATCH element_id");
}

// Replaces [expression] with [replacement], keeping the alias of the function call it replaces. Without one, a whole
// column of the COLUMNS clause ([top_level]) is named [default_alias].
static void PGQReplaceMatchFunction(unique_ptr<ParsedExpression> &expression, unique_ptr<ParsedExpression> replacement,
                                    bool top_level, const string &default_alias) {
	auto alias = expression->GetAlias().GetIdentifierName();
	expression = std::move(replacement);
	if (!alias.empty()) {
		SetExpressionAlias(*expression, alias);
	} else if (top_level) {
		SetExpressionAlias(*expression, default_alias);
	}
}

// Rewrites the call MATCHNUM() in [expression]; see PGQRewriteMatchFunctions for the flags.
static void PGQRewriteMatchnum(unique_ptr<ParsedExpression> &expression, const PGQMatchFunctionContext &context,
                               bool column, bool top_level) {
	auto &function = expression->Cast<FunctionExpression>();
	if (!function.GetArgumentsMutable().empty()) {
		throw BinderException("MATCHNUM() takes no arguments");
	}
	// 6.7: the match number is a property of a whole match, available only in the COLUMNS clause.
	if (!column) {
		throw BinderException("MATCHNUM() can only be used in the COLUMNS clause of GRAPH_TABLE");
	}
	PGQReplaceMatchFunction(expression, DuckPGQSQL::ParseExpression(context.matchnum_sql, "DuckPGQ MATCH matchnum"),
	                        top_level, "matchnum()");
}

// Rewrites the call ELEMENT_ID(<variable>) in [expression]; see PGQRewriteMatchFunctions for the flags.
static void PGQRewriteElementId(unique_ptr<ParsedExpression> &expression, const PGQMatchFunctionContext &context,
                                bool column, bool top_level, const string &local_edge) {
	auto &arguments = expression->Cast<FunctionExpression>().GetArgumentsMutable();
	if (arguments.size() != 1 ||
	    arguments[0].GetExpressionMutable()->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		throw BinderException("element_id takes one argument, an element variable or a path variable");
	}
	auto &variable_ref = arguments[0].GetExpressionMutable()->Cast<ColumnRefExpression>();
	if (variable_ref.ColumnNames().size() != 1) {
		throw BinderException("element_id takes one argument, an element variable or a path variable");
	}
	auto variable = variable_ref.ColumnNames()[0].GetIdentifierName();
	if (context.path_variables.count(variable)) {
		// The path form is a DuckDB extension, translated by CheckNamedSubpath for a whole column only.
		if (!top_level || !column) {
			throw NotImplementedException("element_id(%s) of the path variable %s is only supported as a whole "
			                              "column of the COLUMNS clause",
			                              variable, variable);
		}
		return;
	}
	auto table = context.element_tables->find(variable);
	auto binding = context.element_bindings.find(variable);
	if (table == context.element_tables->end() || binding == context.element_bindings.end()) {
		throw BinderException("element_id(%s): %s is neither an element variable nor a path variable of the MATCH",
		                      variable, variable);
	}
	if (!binding->second.singleton && !StringUtil::CIEquals(variable, local_edge)) {
		throw BinderException("element_id(%s): %s is the variable of a quantified edge, which is bound to a list "
		                      "of edges; element_id needs a variable bound to one element",
		                      variable, variable);
	}
	if (binding->second.undirected_edge) {
		throw NotImplementedException("element_id(%s) of the undirected edge %s is not supported yet", variable,
		                              variable);
	}
	PGQReplaceMatchFunction(expression, PGQElementIdExpression(variable, *table->second), top_level,
	                        "element_id(" + variable + ")");
}

// Rewrites ELEMENT_ID(<element variable>) and MATCHNUM() in [expression]. [column] is set for an expression of the
// COLUMNS clause, [top_level] for the whole expression of a column. Inside the WHERE of a quantified edge,
// [local_edge] is that edge's variable, which there denotes the one edge the WHERE is evaluated for.
static void PGQRewriteMatchFunctions(unique_ptr<ParsedExpression> &expression, const PGQMatchFunctionContext &context,
                                     bool column, bool top_level, const string &local_edge) {
	if (!expression) {
		return;
	}
	auto recurse = [&]() {
		ParsedExpressionIterator::EnumerateChildren(*expression, [&](unique_ptr<ParsedExpression> &child) {
			PGQRewriteMatchFunctions(child, context, column, false, local_edge);
		});
	};
	if (expression->GetExpressionClass() != ExpressionClass::FUNCTION) {
		recurse();
		return;
	}
	auto function_name = StringUtil::Lower(expression->Cast<FunctionExpression>().FunctionName().GetIdentifierName());
	if (function_name == "matchnum" && !context.matchnum_sql.empty()) {
		PGQRewriteMatchnum(expression, context, column, top_level);
		return;
	}
	if (function_name == "element_id" && context.element_tables) {
		PGQRewriteElementId(expression, context, column, top_level, local_edge);
		return;
	}
	recurse();
}

static void PGQRewriteMatchFunctions(vector<unique_ptr<PathReference>> &path_list,
                                     const PGQMatchFunctionContext &context) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = path_reference->Cast<SubPath>();
		string local_edge;
		if (subpath.path_list.size() == 1 &&
		    subpath.path_list[0]->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
			local_edge = subpath.path_list[0]->Cast<PathElement>().variable_binding;
		}
		PGQRewriteMatchFunctions(subpath.where_clause, context, false, false, local_edge);
		PGQRewriteMatchFunctions(subpath.path_list, context);
	}
}

// Rewrites ELEMENT_ID and MATCHNUM in every expression of [ref].
static void PGQRewriteMatchFunctions(MatchExpression &ref, const PGQMatchFunctionContext &context) {
	for (auto &path_pattern : ref.path_patterns) {
		PGQRewriteMatchFunctions(path_pattern->path_elements, context);
	}
	for (auto &column : ref.column_list) {
		PGQRewriteMatchFunctions(column, context, true, true, string());
	}
	PGQRewriteMatchFunctions(ref.where_clause, context, false, false, string());
}

// MATCHNUM() (6.7): a number unique per match within the GRAPH_TABLE. With label disjunctions the matches are the
// union of [branch_count] translations, so the row number of each is spread over its own residue class.
static string PGQMatchNumberSQL(idx_t branch_idx, idx_t branch_count) {
	if (branch_count <= 1) {
		return "row_number() OVER ()";
	}
	return "(row_number() OVER () - 1) * " + std::to_string(branch_count) + " + " + std::to_string(branch_idx + 1);
}

unique_ptr<TableRef> PGQMatchFunction::MatchBindReplace(ClientContext &context, TableFunctionBindInput &bind_input) {
	auto duckpgq_state = GetDuckPGQState(context);

	auto match_info = dynamic_cast<DuckPGQMatchInfo *>(bind_input.ref.bind_info.get());
	if (!match_info) {
		throw BinderException("duckpgq_match can only be used through GRAPH_TABLE");
	}
	// Rewrite a copy: the expansion consumes the expression, and a prepared statement can be bound again.
	auto match_expression = unique_ptr_cast<ParsedExpression, MatchExpression>(match_info->match->Copy());
	auto *ref = match_expression.get();
	QualifiedName graph_name(Identifier(ref->pg_catalog), Identifier(ref->pg_schema), Identifier(ref->pg_name));
	auto *pg_table = duckpgq_state->GetPropertyGraph(context, graph_name);

	auto branches = PGQExpandLabelDisjunctions(*ref, *pg_table);
	unique_ptr<QueryNode> node;
	if (branches.empty()) {
		node = TranslateMatch(context, *duckpgq_state, *ref, *pg_table, PGQMatchNumberSQL(0, 1));
	} else if (branches.size() == 1) {
		node = TranslateMatch(context, *duckpgq_state, *branches[0], *pg_table, PGQMatchNumberSQL(0, 1));
	} else {
		// One translation per combination of element tables, matched rows are the union of their rows. BY NAME
		// aligns the columns of element variables whose tables have different properties, filling in NULL.
		auto union_node = make_uniq<SetOperationNode>();
		union_node->setop_type = SetOperationType::UNION_BY_NAME;
		union_node->setop_all = true;
		for (idx_t branch_idx = 0; branch_idx < branches.size(); branch_idx++) {
			auto branch_node = TranslateMatch(context, *duckpgq_state, *branches[branch_idx], *pg_table,
			                                  PGQMatchNumberSQL(branch_idx, branches.size()));
			PGQMakeOutputNamesUnique(*branch_node);
			union_node->children.push_back(std::move(branch_node));
		}
		node = std::move(union_node);
	}

	auto subquery = make_uniq<SelectStatement>();
	subquery->node = std::move(node);
	auto result = make_uniq<SubqueryRef>(std::move(subquery), PGQIdentifier(ref->alias));
	return std::move(result);
}

unique_ptr<SelectNode> PGQMatchFunction::TranslateMatch(ClientContext &context, DuckPGQState &duckpgq_state,
                                                        MatchExpression &match_ref,
                                                        CreatePropertyGraphInfo &pg_table_ref,
                                                        const string &matchnum_sql) {
	auto *ref = &match_ref;
	auto *pg_table = &pg_table_ref;
	vector<unique_ptr<ParsedExpression>> conditions;

	auto final_select_node = make_uniq<SelectNode>();
	case_insensitive_map_t<shared_ptr<PropertyGraphTable>> alias_map;
	VertexJoinMap vertex_joins;

	int32_t extra_alias_counter = 0;
	PathFindingCSRs csrs(duckpgq_state);
	OptionalMatches optional_matches;
	for (auto &path_pattern : ref->path_patterns) {
		for (auto &path_reference : path_pattern->path_elements) {
			PGQCountBindings(*path_reference, optional_matches.binding_counts);
		}
	}
	const auto declared_labels = PGQDeclaredLabels(ref->path_patterns, *pg_table);
	for (auto &path_pattern : ref->path_patterns) {
		PGQResolveElementLabels(*path_pattern, *pg_table, declared_labels);
		PGQCheckPathModeSupport(*path_pattern);
	}

	// Maps from graph element alias to table, including vertex and edge tables.
	case_insensitive_map_t<shared_ptr<PropertyGraphTable>> alias_to_vertex_and_edge_tables;
	bool all_labels_known = true;
	for (auto &path_pattern : ref->path_patterns) {
		vector<PathElement *> elements;
		PGQFlattenPathElements(path_pattern->path_elements, elements);
		for (auto *element : elements) {
			auto table = pg_table->label_map.find(element->label);
			if (table == pg_table->label_map.end()) {
				all_labels_known = false;
				continue;
			}
			alias_to_vertex_and_edge_tables[element->variable_binding] = table->second;
		}
	}

	// Properties: check the selected ones against the property names, then resolve every property reference of the
	// MATCH to its column. This happens before the path translation, which consumes the element WHERE clauses, so
	// everything after this point sees column references only. An unknown label is reported by the path translation.
	if (all_labels_known) {
		for (auto &column : ref->column_list) {
			PGQNormalizeGraphElementRefs(column, alias_to_vertex_and_edge_tables);
		}
		PGQNormalizeGraphElementRefs(ref->where_clause, alias_to_vertex_and_edge_tables);
		PGQCheckPropertyRefs(*ref, alias_to_vertex_and_edge_tables);
		CheckColumnBinding(*pg_table, *ref, alias_to_vertex_and_edge_tables);
		PGQResolvePropertyRefs(*ref, alias_to_vertex_and_edge_tables);

		// ELEMENT_ID of an element variable becomes an expression over its rowid, before the path translation consumes
		// the element WHERE clauses and before vertex-join elimination, which keeps a vertex whose rowid is used.
		PGQMatchFunctionContext function_context;
		function_context.element_tables = &alias_to_vertex_and_edge_tables;
		function_context.matchnum_sql = matchnum_sql;
		for (auto &path_pattern : ref->path_patterns) {
			PGQCollectElementBindings(path_pattern->path_elements, function_context, false);
		}
		PGQRewriteMatchFunctions(*ref, function_context);
	}

	// After the property references are resolved: a sublabel filter references the discriminator column, which need
	// not be a property.
	for (auto &path_pattern : ref->path_patterns) {
		PGQApplyEdgeSublabelFilters(path_pattern->path_elements, *pg_table);
	}

	for (idx_t idx_i = 0; idx_i < ref->path_patterns.size(); idx_i++) {
		auto &path_pattern = ref->path_patterns[idx_i];
		// Check if the element is PathElement or a Subpath with potentially many
		// items
		ProcessPathList(path_pattern->path_elements, conditions, final_select_node, alias_map, *pg_table,
		                extra_alias_counter, *ref, vertex_joins, csrs, optional_matches);
	}

	if (ref->where_clause) {
		conditions.push_back(std::move(ref->where_clause));
	}

	// Generated aliases of anonymous elements, which the unqualified COLUMNS (*) does not expand.
	case_insensitive_set_t anonymous_aliases;
	for (auto &path_pattern : ref->path_patterns) {
		vector<PathElement *> elements;
		PGQFlattenPathElements(path_pattern->path_elements, elements);
		for (auto *element : elements) {
			if (element->anonymous) {
				anonymous_aliases.insert(element->variable_binding);
			}
		}
	}
	// COLUMNS (*) also skips edge variables that are not bound to an edge row.
	auto unexpanded_aliases = anonymous_aliases;
	for (auto &path_pattern : ref->path_patterns) {
		PGQCollectUnboundEdgeAliases(path_pattern->path_elements, unexpanded_aliases);
	}

	// Expand the stars of the column list into a reference to every property of the element variables, so vertex-join
	// elimination below judges each column like an explicit reference: a vertex whose properties are all key columns
	// can still be left out. A star that cannot be expanded is kept and disqualifies the vertices it may cover.
	vector<unique_ptr<ParsedExpression>> expanded_column_list;
	for (auto &expression : ref->column_list) {
		if (expression->GetExpressionClass() != ExpressionClass::STAR) {
			expanded_column_list.push_back(std::move(expression));
			continue;
		}
		auto &star_expression = expression->Cast<StarExpression>();
		auto &relation_name = star_expression.RelationName();
		if (!relation_name.empty()) {
			auto tbl_iter = alias_to_vertex_and_edge_tables.find(relation_name.GetIdentifierName());
			if (tbl_iter == alias_to_vertex_and_edge_tables.end()) {
				continue;
			}
		}

		auto selected_col_exprs =
		    relation_name.empty()
		        ? GetColRefExprFromPg(alias_to_vertex_and_edge_tables, unexpanded_aliases)
		        : GetColRefExprFromPg(alias_to_vertex_and_edge_tables, relation_name.GetIdentifierName());

		// Without element variables there is nothing to expand; falling back to the plain star would expose the
		// columns of the anonymous elements.
		if (selected_col_exprs.empty() && relation_name.empty() && !anonymous_aliases.empty()) {
			throw BinderException("COLUMNS (*) has no element variable to expand: every element of the pattern is "
			                      "anonymous");
		}
		// Fallback to star expression if cannot figure out the columns to query.
		if (selected_col_exprs.empty()) {
			expanded_column_list.push_back(std::move(expression));
			continue;
		}
		for (auto &expr : selected_col_exprs) {
			expanded_column_list.push_back(std::move(expr));
		}
	}
	ref->column_list = std::move(expanded_column_list);

	// Vertex-join elimination: at this point every expression of the translated query is either in the column list
	// or in conditions, so the planner can see all references to each vertex variable.
	// The conditions of optional segments end up in their LEFT JOIN, but may reference other vertices; let the planner
	// see and rewrite them along with the WHERE conditions, then take them back.
	const auto mandatory_condition_count = conditions.size();
	for (auto &segment : optional_matches.segments) {
		for (auto &condition : segment.conditions) {
			conditions.push_back(std::move(condition));
		}
	}
	VertexEliminationPlanner vertex_elimination(context, vertex_joins, alias_map, pg_table->verified);
	vertex_elimination.Plan(ref->column_list, conditions);
	vertex_elimination.RewriteReferences(ref->column_list, conditions);
	auto segment_condition_idx = mandatory_condition_count;
	for (auto &segment : optional_matches.segments) {
		for (auto &condition : segment.conditions) {
			condition = std::move(conditions[segment_condition_idx++]);
		}
	}
	conditions.erase(conditions.begin() + static_cast<int64_t>(mandatory_condition_count), conditions.end());
	vertex_elimination.EmitJoinConditions(conditions);

	// Go through all aliases encountered
	for (auto &table_alias_entry : alias_map) {
		if (vertex_elimination.IsEliminated(table_alias_entry.first)) {
			continue;
		}
		auto table_ref =
		    DuckPGQSQL::ParseFromTableRef(DuckPGQSQL::TableRef(*table_alias_entry.second, table_alias_entry.first));
		PGQAppendCrossJoin(final_select_node->from_table, std::move(table_ref));
	}
	for (auto &segment : optional_matches.segments) {
		PGQAppendOptionalSegment(segment, final_select_node->from_table);
	}

	std::vector<unique_ptr<ParsedExpression>> final_column_list;

	for (auto &expression : ref->column_list) {
		unordered_set<string> named_subpaths;

		// Handle ColumnRefExpression.
		auto *column_ref = dynamic_cast<ColumnRefExpression *>(expression.get());
		if (column_ref != nullptr) {
			auto &column_names = column_ref->ColumnNames();
			if (named_subpaths.count(column_names[0].GetIdentifierName()) && column_names.size() == 1) {
				final_column_list.emplace_back(make_uniq<ColumnRefExpression>("path", column_names[0]));
			} else {
				final_column_list.push_back(std::move(expression));
			}
			continue;
		}

		// Handle FunctionExpression.
		auto *function_ref = dynamic_cast<FunctionExpression *>(expression.get());
		if (function_ref != nullptr) {
			if (function_ref->FunctionName() == "path_length") {
				if (function_ref->GetArgumentsMutable().empty()) {
					continue;
				}
				column_ref = dynamic_cast<ColumnRefExpression *>(
				    function_ref->GetArgumentsMutable()[0].GetExpressionMutable().get());
				if (column_ref == nullptr) {
					continue;
				}
				auto &column_names = column_ref->ColumnNames();
				if (named_subpaths.count(column_names[0].GetIdentifierName()) && column_names.size() == 1) {
					auto path_name = column_names[0].GetIdentifierName();
					final_column_list.emplace_back(DuckPGQSQL::ParseExpression(
					    "len(" + DuckPGQSQL::Column(string("path"), path_name) + ") // 2", "path_length_" + path_name,
					    "DuckPGQ MATCH path_length projection"));
				}
			} else {
				final_column_list.push_back(std::move(expression));
			}

			continue;
		}

		// By default, directly handle expression without further processing.
		final_column_list.emplace_back(std::move(expression));
	}

	final_select_node->where_clause = CreateWhereClause(conditions);
	final_select_node->select_list = std::move(final_column_list);
	return final_select_node;
}

//------------------------------------------------------------------------------
// Vertex-join elimination
//------------------------------------------------------------------------------
VertexJoinInfo &VertexJoinMap::GetOrCreate(const string &vertex_alias) {
	auto entry = entries.find(vertex_alias);
	if (entry == entries.end()) {
		order.push_back(vertex_alias);
		entry = entries.emplace(vertex_alias, VertexJoinInfo()).first;
	}
	return entry->second;
}

void VertexJoinMap::AddReference(const string &vertex_alias, VertexEdgeKeyReference reference) {
	GetOrCreate(vertex_alias).edge_references.push_back(std::move(reference));
}

void VertexJoinMap::MarkRequired(const string &vertex_alias) {
	GetOrCreate(vertex_alias).required = true;
}

VertexEliminationPlanner::VertexEliminationPlanner(
    ClientContext &context_p, VertexJoinMap &vertex_joins_p,
    const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map_p, bool graph_verified_p)
    : context(context_p), vertex_joins(vertex_joins_p), alias_map(alias_map_p), graph_verified(graph_verified_p) {
	Value value;
	if (context.TryGetCurrentSetting(Identifier(SETTING_NAME), value)) {
		enabled = BooleanValue::Get(value);
	}
}

bool VertexEliminationPlanner::IsEliminated(const string &vertex_alias) const {
	return eliminated.find(vertex_alias) != eliminated.end();
}

void VertexEliminationPlanner::Plan(const vector<unique_ptr<ParsedExpression>> &column_list,
                                    const vector<unique_ptr<ParsedExpression>> &conditions) {
	if (!enabled || !graph_verified || vertex_joins.entries.empty()) {
		return;
	}
	for (auto &expression : column_list) {
		CollectReferences(*expression);
	}
	for (auto &expression : conditions) {
		CollectReferences(*expression);
	}
	for (auto &vertex_alias : vertex_joins.order) {
		EliminatedVertex plan;
		if (TryPlanVertex(vertex_alias, vertex_joins.entries[vertex_alias], plan)) {
			eliminated[vertex_alias] = std::move(plan);
		}
	}
}

void VertexEliminationPlanner::Disqualify(const string &vertex_alias) {
	disqualified.insert(vertex_alias);
}

void VertexEliminationPlanner::DisqualifyAll() {
	for (auto &vertex_alias : vertex_joins.order) {
		disqualified.insert(vertex_alias);
	}
}

bool VertexEliminationPlanner::IsVertexKey(const VertexJoinInfo &info, const Identifier &column) const {
	for (auto &reference : info.edge_references) {
		if (KeyPosition(reference.vertex_keys, column) != DConstants::INVALID_INDEX) {
			return true;
		}
	}
	return false;
}

bool VertexEliminationPlanner::TableHasColumn(const string &vertex_alias, const Identifier &column) {
	auto table_entry = alias_map.find(vertex_alias);
	if (table_entry == alias_map.end()) {
		return true;
	}
	auto table = LookupTable(*table_entry->second);
	// Without catalog information assume the column may belong to the table.
	return !table || table->ColumnExists(column);
}

void VertexEliminationPlanner::CollectReferences(const ParsedExpression &expression) {
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &column_ref = expression.Cast<ColumnRefExpression>();
		auto &names = column_ref.ColumnNames();
		if (names.size() == 1) {
			auto &name = names[0].GetIdentifierName();
			if (vertex_joins.entries.find(name) != vertex_joins.entries.end()) {
				// The vertex itself, e.g. element_id(v) or v as a struct.
				Disqualify(name);
				return;
			}
			// An unqualified column may resolve to any vertex table that has a column of that name.
			for (auto &vertex_alias : vertex_joins.order) {
				if (TableHasColumn(vertex_alias, names[0])) {
					Disqualify(vertex_alias);
				}
			}
			return;
		}
		auto &vertex_alias = names[0].GetIdentifierName();
		auto entry = vertex_joins.entries.find(vertex_alias);
		if (entry == vertex_joins.entries.end()) {
			return;
		}
		if (names.size() != 2 || !IsVertexKey(entry->second, names[1])) {
			// A property, rowid, a struct field of a property, ...
			Disqualify(vertex_alias);
		}
		return;
	}
	case ExpressionClass::STAR: {
		auto &star = expression.Cast<StarExpression>();
		if (star.RelationName().empty()) {
			DisqualifyAll();
		} else {
			Disqualify(star.RelationName().GetIdentifierName());
		}
		// REPLACE / COLUMNS(...) expressions may reference other variables
		ParsedExpressionIterator::EnumerateChildren(expression,
		                                            [&](const ParsedExpression &child) { CollectReferences(child); });
		return;
	}
	case ExpressionClass::SUBQUERY:
	case ExpressionClass::LAMBDA:
		// A correlated subquery could reference anything, and a subquery alias or lambda parameter could shadow a
		// vertex variable, so references inside them cannot be classified.
		DisqualifyAll();
		return;
	default:
		ParsedExpressionIterator::EnumerateChildren(expression,
		                                            [&](const ParsedExpression &child) { CollectReferences(child); });
	}
}

optional_ptr<TableCatalogEntry> VertexEliminationPlanner::LookupTable(const PropertyGraphTable &table) {
	auto cache_key = DuckPGQSQL::QualifiedTableName(table);
	auto cached = table_cache.find(cache_key);
	if (cached != table_cache.end()) {
		return cached->second;
	}
	optional_ptr<TableCatalogEntry> result;
	try {
		result = GetPropertyGraphTableEntry(context, table);
	} catch (CatalogException &) {
		// Views and tables outside the catalog cannot be checked for constraints: keep the join.
		result = nullptr;
	} catch (BinderException &) {
		result = nullptr;
	}
	table_cache[cache_key] = result;
	return result;
}

bool VertexEliminationPlanner::SameKeySet(const vector<Identifier> &left, const vector<Identifier> &right) {
	if (left.size() != right.size()) {
		return false;
	}
	for (idx_t i = 0; i < left.size(); i++) {
		if (KeyPosition(right, left[i]) == DConstants::INVALID_INDEX) {
			return false;
		}
		for (idx_t j = i + 1; j < left.size(); j++) {
			if (left[i] == left[j]) {
				return false;
			}
		}
	}
	return true;
}

idx_t VertexEliminationPlanner::KeyPosition(const vector<Identifier> &keys, const Identifier &key) {
	for (idx_t i = 0; i < keys.size(); i++) {
		if (keys[i] == key) {
			return i;
		}
	}
	return DConstants::INVALID_INDEX;
}

bool VertexEliminationPlanner::HasUniqueConstraint(const TableCatalogEntry &table, const vector<Identifier> &keys) {
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type != ConstraintType::UNIQUE) {
			continue;
		}
		auto &unique = constraint->Cast<UniqueConstraint>();
		vector<Identifier> columns;
		if (unique.HasIndex()) {
			columns.push_back(table.GetColumn(unique.GetIndex()).Name());
		} else {
			columns = unique.GetColumnNames();
		}
		if (SameKeySet(columns, keys)) {
			return true;
		}
	}
	return false;
}

bool VertexEliminationPlanner::IsNotNull(const TableCatalogEntry &table, const Identifier &column) {
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type != ConstraintType::NOT_NULL) {
			continue;
		}
		auto &not_null = constraint->Cast<NotNullConstraint>();
		if (table.GetColumn(not_null.index).Name() == column) {
			return true;
		}
	}
	return false;
}

bool VertexEliminationPlanner::TryPlanVertex(const string &vertex_alias, const VertexJoinInfo &info,
                                             EliminatedVertex &result) {
	if (info.required || info.edge_references.empty() || disqualified.find(vertex_alias) != disqualified.end()) {
		return false;
	}
	auto table_entry = alias_map.find(vertex_alias);
	if (table_entry == alias_map.end() || !table_entry->second->is_vertex_table) {
		return false;
	}
	auto vertex_table = LookupTable(*table_entry->second);
	if (!vertex_table) {
		return false;
	}
	auto &representative = info.edge_references[0];
	auto &keys = representative.vertex_keys;
	// Every incident edge must reference this vertex table (undirected and bidirectional edges are not checked
	// against the labels when the pattern is translated; the join did that), join on the same vertex key, and the
	// key must be unique.
	for (auto &reference : info.edge_references) {
		if (!reference.referenced_vertex_table ||
		    !reference.referenced_vertex_table->SameTableIdentity(*table_entry->second)) {
			return false;
		}
		if (!SameKeySet(reference.vertex_keys, keys)) {
			return false;
		}
		for (auto &backing : reference.backing_keys) {
			if (backing.size() != reference.edge_keys.size()) {
				return false;
			}
		}
	}
	for (auto &key : keys) {
		if (!vertex_table->ColumnExists(key)) {
			return false;
		}
	}
	if (!HasUniqueConstraint(*vertex_table, keys)) {
		return false;
	}
	// Every edge column must exist in the catalog, for the type and NOT NULL checks below.
	for (auto &reference : info.edge_references) {
		auto edge_table = LookupTable(*reference.edge_table);
		if (!edge_table) {
			return false;
		}
		for (auto &backing : reference.backing_keys) {
			for (auto &column : backing) {
				if (!edge_table->ColumnExists(column)) {
					return false;
				}
			}
		}
	}
	// The first edge provides the replacement for the vertex key.
	result.representative_alias = representative.edge_alias;
	auto representative_table = LookupTable(*representative.edge_table);
	for (auto &key : keys) {
		auto position = KeyPosition(representative.vertex_keys, key);
		result.representative_column[key.GetIdentifierName()] = representative.edge_keys[position];
		auto &vertex_column = vertex_table->GetColumn(key);
		result.output_name[key.GetIdentifierName()] = vertex_column.Name();
		auto &vertex_type = vertex_column.Type();
		for (auto &backing : representative.backing_keys) {
			auto &column = representative_table->GetColumn(backing[position]);
			if (column.Type() != vertex_type) {
				result.cast_type[key.GetIdentifierName()] = vertex_type;
			}
			if (!IsNotNull(*representative_table, column.Name())) {
				result.nullable_keys.insert(key.GetIdentifierName());
			}
		}
	}
	return true;
}

void VertexEliminationPlanner::RewriteReferences(vector<unique_ptr<ParsedExpression>> &column_list,
                                                 vector<unique_ptr<ParsedExpression>> &conditions) {
	if (eliminated.empty()) {
		return;
	}
	for (auto &expression : column_list) {
		RewriteExpression(expression, true);
	}
	for (auto &expression : conditions) {
		RewriteExpression(expression, false);
	}
}

void VertexEliminationPlanner::RewriteExpression(unique_ptr<ParsedExpression> &expression, bool preserve_name) {
	if (expression->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		ParsedExpressionIterator::EnumerateChildren(
		    *expression, [&](unique_ptr<ParsedExpression> &child) { RewriteExpression(child, false); });
		return;
	}
	auto &column_ref = expression->Cast<ColumnRefExpression>();
	auto &names = column_ref.ColumnNames();
	if (names.size() != 2) {
		return;
	}
	auto plan = eliminated.find(names[0].GetIdentifierName());
	if (plan == eliminated.end()) {
		return;
	}
	auto replacement_column = plan->second.representative_column.find(names[1].GetIdentifierName());
	if (replacement_column == plan->second.representative_column.end()) {
		throw InternalException("Vertex-join elimination: %s.%s is not a key of the eliminated vertex %s",
		                        names[0].GetIdentifierName(), names[1].GetIdentifierName(),
		                        names[0].GetIdentifierName());
	}
	auto &key_name = names[1].GetIdentifierName();
	unique_ptr<ParsedExpression> replacement =
	    PGQColumnRef(replacement_column->second, plan->second.representative_alias);
	auto cast_type = plan->second.cast_type.find(key_name);
	if (cast_type != plan->second.cast_type.end()) {
		replacement = make_uniq<CastExpression>(cast_type->second, std::move(replacement));
	}
	// Reproduce the result column name the vertex column would have had: the alias as written, or the catalog
	// spelling of the vertex column when the reference has no alias, so COLUMNS (v.ID) yields id and
	// COLUMNS (v.id AS ID) yields ID.
	if (expression->HasAlias()) {
		replacement->SetAlias(expression->GetAlias());
	} else if (preserve_name) {
		replacement->SetAlias(plan->second.output_name[key_name]);
	}
	expression = std::move(replacement);
}

void VertexEliminationPlanner::EmitJoinConditions(vector<unique_ptr<ParsedExpression>> &conditions) {
	for (auto &vertex_alias : vertex_joins.order) {
		auto &info = vertex_joins.entries[vertex_alias];
		auto plan = eliminated.find(vertex_alias);
		if (plan == eliminated.end()) {
			for (auto &reference : info.edge_references) {
				conditions.push_back(PGQMatchFunction::CreateMatchJoinExpression(
				    reference.vertex_keys, reference.edge_keys, vertex_alias, reference.edge_alias));
			}
			continue;
		}
		auto &representative = info.edge_references[0];
		for (auto &key : representative.vertex_keys) {
			auto &key_name = key.GetIdentifierName();
			auto representative_column = plan->second.representative_column[key_name];
			// A NULL edge key never joined with the vertex; keep dropping it.
			if (plan->second.nullable_keys.find(key_name) != plan->second.nullable_keys.end()) {
				conditions.push_back(
				    make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL,
				                                  PGQColumnRef(representative_column, representative.edge_alias)));
			}
			// The other edges meet the representative at the vertex key.
			for (idx_t i = 1; i < info.edge_references.size(); i++) {
				auto &reference = info.edge_references[i];
				auto position = KeyPosition(reference.vertex_keys, key);
				conditions.push_back(make_uniq<ComparisonExpression>(
				    ExpressionType::COMPARE_EQUAL, PGQColumnRef(reference.edge_keys[position], reference.edge_alias),
				    PGQColumnRef(representative_column, representative.edge_alias)));
			}
		}
	}
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterMatchTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(PGQMatchFunction());
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.AddExtensionOption(Identifier(VertexEliminationPlanner::SETTING_NAME),
	                          "Leave vertex tables out of the MATCH translation when the query only uses their key, "
	                          "joining the incident edge tables to each other instead",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true));
}

} // namespace duckdb
