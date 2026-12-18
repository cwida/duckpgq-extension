#include "duckpgq/core/functions/table/match_column_stars.hpp"

#include "duckpgq/core/functions/table/match_element_labels.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/path_pattern.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"

namespace duckdb {

namespace {

// Appends a reference to the column of every property of [tbl], bound to [alias] and named after the property.
void AppendPropertyColRefs(const PropertyGraphTable &tbl, const string &alias,
                           vector<unique_ptr<ColumnRefExpression>> &col_refs) {
	col_refs.reserve(col_refs.size() + tbl.column_names.size());
	for (idx_t i = 0; i < tbl.column_names.size(); i++) {
		auto col_ref = CreateColumnRefExpression(tbl.column_names[i], alias);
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
// all element variables, in the order of [element_variables]. Anonymous elements are not element variables
// (10.6 NOTE 88), so the aliases in [anonymous_aliases] contribute no columns.
//
// Return column reference expressions which represent columns to select.
vector<unique_ptr<ColumnRefExpression>>
GetColRefExprFromPg(const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                    const vector<string> &element_variables, const case_insensitive_set_t &anonymous_aliases) {
	vector<unique_ptr<ColumnRefExpression>> registered_col_names;
	for (const auto &alias : element_variables) {
		auto table = alias_map.find(alias);
		if (table == alias_map.end() || anonymous_aliases.count(alias)) {
			continue;
		}
		AppendPropertyColRefs(*table->second, alias, registered_col_names);
	}
	return registered_col_names;
}

// Edge variables that are not bound to an edge row: a {0,0} edge joins no edge table, and path-finding ({n,m} with
// m > 1) binds only the endpoints. The unqualified COLUMNS (*) has no columns to expand for them.
void PGQCollectUnboundEdgeAliases(vector<unique_ptr<PathReference>> &path_list, case_insensitive_set_t &aliases) {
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

} // namespace

void PGQExpandColumnStars(MatchExpression &match,
                          const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables) {
	// The element variables in the order of their first occurrence in the pattern, which is the order of their
	// columns in the unqualified COLUMNS (*), and the generated aliases of anonymous elements, which it does not
	// expand.
	vector<string> element_variables;
	case_insensitive_set_t seen_variables;
	case_insensitive_set_t anonymous_aliases;
	for (auto &path_pattern : match.path_patterns) {
		vector<PathElement *> elements;
		PGQFlattenPathElements(path_pattern->path_elements, elements);
		for (auto *element : elements) {
			if (element->anonymous) {
				anonymous_aliases.insert(element->variable_binding);
			}
			if (seen_variables.insert(element->variable_binding).second) {
				element_variables.push_back(element->variable_binding);
			}
		}
	}
	// COLUMNS (*) also skips edge variables that are not bound to an edge row.
	auto unexpanded_aliases = anonymous_aliases;
	for (auto &path_pattern : match.path_patterns) {
		PGQCollectUnboundEdgeAliases(path_pattern->path_elements, unexpanded_aliases);
	}

	// Expand the stars of the column list into a reference to every property of the element variables, so vertex-join
	// elimination below judges each column like an explicit reference: a vertex whose properties are all key columns
	// can still be left out. A star that cannot be expanded is kept and disqualifies the vertices it may cover.
	vector<unique_ptr<ParsedExpression>> expanded_column_list;
	bool star_without_properties = false;
	for (auto &expression : match.column_list) {
		if (expression->GetExpressionClass() != ExpressionClass::STAR) {
			expanded_column_list.push_back(std::move(expression));
			continue;
		}
		auto &star_expression = expression->Cast<StarExpression>();
		auto &relation_name = star_expression.RelationName();
		if (!relation_name.empty()) {
			auto tbl_iter = element_tables.find(relation_name.GetIdentifierName());
			if (tbl_iter == element_tables.end()) {
				continue;
			}
		}

		auto selected_col_exprs = relation_name.empty()
		                              ? GetColRefExprFromPg(element_tables, element_variables, unexpanded_aliases)
		                              : GetColRefExprFromPg(element_tables, relation_name.GetIdentifierName());

		// Without element variables there is nothing to expand; falling back to the plain star would expose the
		// columns of the anonymous elements.
		if (selected_col_exprs.empty() && relation_name.empty() && !anonymous_aliases.empty()) {
			throw BinderException("COLUMNS (*) has no element variable to expand: every element of the pattern is "
			                      "anonymous");
		}
		// A star over elements that export no properties selects nothing; the plain star would expose the columns of
		// the translation, such as the oriented keys of an undirected edge.
		star_without_properties = star_without_properties || selected_col_exprs.empty();
		for (auto &expr : selected_col_exprs) {
			expanded_column_list.push_back(std::move(expr));
		}
	}
	if (star_without_properties && expanded_column_list.empty()) {
		throw BinderException("COLUMNS selects no column: the elements its stars cover export no properties");
	}
	match.column_list = std::move(expanded_column_list);
}

} // namespace duckdb
