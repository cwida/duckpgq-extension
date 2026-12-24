#include "duckpgq/core/functions/table/match_operator_columns.hpp"
#include "duckpgq/core/functions/table/match_element_labels.hpp"
#include "duckpgq/core/functions/table/match_element_rewrite.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"

namespace duckdb {

bool PGQContainsSubquery(const ParsedExpression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { found = found || PGQContainsSubquery(child); });
	return found;
}

bool PGQContainsWindow(const ParsedExpression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::WINDOW) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { found = found || PGQContainsWindow(child); });
	return found;
}

string PGQEnsureColumnAlias(ParsedExpression &column) {
	string alias = column.GetAlias().GetIdentifierName();
	if (alias.empty()) {
		if (column.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			alias = column.Cast<ColumnRefExpression>().ColumnNames().back().GetIdentifierName();
		} else {
			alias = column.GetName().GetIdentifierName();
		}
		column.SetAlias(Identifier(alias));
	}
	return alias;
}

vector<string> PGQLambdaParameters(const LambdaExpression &lambda) {
	string error;
	vector<string> parameters;
	for (auto &parameter : lambda.ExtractColumnRefExpressions(error)) {
		auto &names = parameter.get().Cast<ColumnRefExpression>().ColumnNames();
		if (names.size() > 1) {
			return {};
		}
		parameters.push_back(names[0].GetIdentifierName());
	}
	return parameters;
}

bool PGQIsColumnAlias(const vector<Identifier> &column_names, const case_insensitive_set_t &column_aliases) {
	return column_aliases.count(StringUtil::Join(IdentifiersToStrings(column_names), ".")) > 0;
}

bool PGQHasUnresolvedReference(const ParsedExpression &expression, const case_insensitive_set_t &local_names,
                               const case_insensitive_set_t &path_variables) {
	if (!PGQGetPathFunctionCall(expression, path_variables).function_name.empty()) {
		return false;
	}
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::SUBQUERY:
	case ExpressionClass::STAR:
		return true;
	case ExpressionClass::COLUMN_REF: {
		auto &names = expression.Cast<ColumnRefExpression>().ColumnNames();
		return names.size() < 2 && !local_names.count(names[0].GetIdentifierName());
	}
	case ExpressionClass::LAMBDA: {
		auto &lambda = expression.Cast<LambdaExpression>();
		if (lambda.GetLambdaSyntaxType() != LambdaSyntaxType::LAMBDA_KEYWORD) {
			break;
		}
		auto body_names = local_names;
		for (auto &parameter : PGQLambdaParameters(lambda)) {
			body_names.insert(parameter);
		}
		return PGQHasUnresolvedReference(lambda.Right(), body_names, path_variables);
	}
	default:
		break;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expression, [&](const ParsedExpression &child) {
		found = found || PGQHasUnresolvedReference(child, local_names, path_variables);
	});
	return found;
}

bool PGQReferencesOtherThan(const ParsedExpression &expression, const string &binding,
                            const case_insensitive_set_t &column_aliases,
                            const case_insensitive_set_t &path_variables) {
	if (!PGQGetPathFunctionCall(expression, path_variables).function_name.empty()) {
		return false;
	}
	if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &names = expression.Cast<ColumnRefExpression>().ColumnNames();
		return !PGQIsColumnAlias(names, column_aliases) &&
		       (names.size() < 2 || !StringUtil::CIEquals(names[0].GetIdentifierName(), binding));
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expression, [&](const ParsedExpression &child) {
		found = found || PGQReferencesOtherThan(child, binding, column_aliases, path_variables);
	});
	return found;
}

bool PGQReferencesBinding(const ParsedExpression &expression, const string &binding) {
	if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &names = expression.Cast<ColumnRefExpression>().ColumnNames();
		return names.size() >= 2 && StringUtil::CIEquals(names[0].GetIdentifierName(), binding);
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expression, [&](const ParsedExpression &child) {
		if (!found) {
			found = PGQReferencesBinding(child, binding);
		}
	});
	return found;
}

namespace {

//! Resolves unqualified names against the element tables that the translated MATCH reads.
class OperatorColumnResolver {
public:
	OperatorColumnResolver(const CreatePropertyGraphInfo &pg_table_p, PathFindingOperatorPlan &plan_p)
	    : pg_table(pg_table_p), plan(plan_p) {
	}

	//! Collects the element variables that are bound to a row in the translated MATCH, and the path variables.
	void CollectVariables(const PathReference &path_reference) {
		if (path_reference.path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
			auto &element = path_reference.Cast<PathElement>();
			auto table = pg_table.label_map.find(element.label);
			if (table != pg_table.label_map.end()) {
				tables[element.variable_binding] = table->second;
			}
			return;
		}
		auto &subpath = path_reference.Cast<SubPath>();
		if (!subpath.path_variable.empty()) {
			plan.match_path_variables.insert(subpath.path_variable);
		}
		if (subpath.upper > 1) {
			// The edge variable of a searched edge binds no row.
			return;
		}
		for (auto &child : subpath.path_list) {
			CollectVariables(*child);
		}
	}

	//! Records the alias of [column] under the names by which another column can refer to it: `x`, unless that is a
	//! column of an element table, which takes precedence, and `alias.x`.
	void CollectAlias(const ParsedExpression &column) {
		if (!column.HasAlias()) {
			return;
		}
		auto &alias = column.GetAlias();
		if (Owners(alias).empty()) {
			plan.column_aliases.insert(alias.GetIdentifierName());
		}
		const string alias_qualifier = "alias";
		if (!tables.count(alias_qualifier)) {
			plan.column_aliases.insert(alias_qualifier + "." + alias.GetIdentifierName());
		}
	}

	//! Qualifies the unqualified names in [column] that exactly one element table has. The column keeps its name.
	void Qualify(ParsedExpression &column) {
		const auto name = column.GetName();
		if (QualifyReferences(column, {}) && !column.HasAlias()) {
			column.SetAlias(name);
		}
	}

private:
	//! The element variables whose table has the column [name], exported as a property or not
	vector<string> Owners(const Identifier &name) const {
		vector<string> owners;
		for (auto &element : tables) {
			auto table = TryGetPropertyGraphTableEntry(plan.context, *element.second);
			if (table && table->ColumnExists(name)) {
				owners.push_back(element.first);
			}
		}
		return owners;
	}

	//! [lambda_parameters] are the parameters of the lambdas around [expression]. Returns whether a name was qualified.
	bool QualifyReferences(ParsedExpression &expression, const case_insensitive_set_t &lambda_parameters) {
		if (!PGQGetPathFunctionCall(expression, plan.match_path_variables).function_name.empty()) {
			return false;
		}
		if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &names = expression.Cast<ColumnRefExpression>().ColumnNamesMutable();
			if (names.size() > 1 || lambda_parameters.count(names[0].GetIdentifierName())) {
				return false;
			}
			auto owners = Owners(names[0]);
			if (owners.size() != 1) {
				return false;
			}
			names.insert(names.begin(), Identifier(owners[0]));
			return true;
		}
		if (expression.GetExpressionClass() == ExpressionClass::LAMBDA) {
			auto &lambda = expression.Cast<LambdaExpression>();
			auto parameters = PGQLambdaParameters(lambda);
			if (!parameters.empty()) {
				auto body_parameters = lambda_parameters;
				body_parameters.insert(parameters.begin(), parameters.end());
				return QualifyReferences(*lambda.RightMutable(), body_parameters);
			}
		}
		bool qualified = false;
		ParsedExpressionIterator::EnumerateChildren(expression, [&](ParsedExpression &child) {
			qualified = QualifyReferences(child, lambda_parameters) || qualified;
		});
		return qualified;
	}

private:
	const CreatePropertyGraphInfo &pg_table;
	PathFindingOperatorPlan &plan;
	case_insensitive_map_t<shared_ptr<PropertyGraphTable>> tables;
};

//! Whether [expression] refers to one of [column_aliases], also from inside a subquery. A column of a table in the
//! subquery that has the name of an alias counts as well.
bool ReferencesColumnAlias(ParsedExpression &expression, const case_insensitive_set_t &column_aliases) {
	if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		return PGQIsColumnAlias(expression.Cast<ColumnRefExpression>().ColumnNames(), column_aliases);
	}
	bool found = false;
	if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		ParsedExpressionIterator::EnumerateQueryNodeChildren(
		    *expression.Cast<SubqueryExpression>().SubqueryMutable()->node, [&](unique_ptr<ParsedExpression> &child) {
			    found = found || ReferencesColumnAlias(*child, column_aliases);
		    });
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](ParsedExpression &child) { found = found || ReferencesColumnAlias(child, column_aliases); });
	return found;
}

//! Whether [expression] calls an aggregate function, or a macro, which may expand to one.
bool ContainsAggregate(ClientContext &context, const ParsedExpression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::WINDOW) {
		return false;
	}
	if (expression.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto entry = TryGetCatalogEntry(context, CatalogType::SCALAR_FUNCTION_ENTRY,
		                                expression.Cast<FunctionExpression>().GetQualifiedName());
		if (entry && entry->type != CatalogType::SCALAR_FUNCTION_ENTRY) {
			return true;
		}
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { found = found || ContainsAggregate(context, child); });
	return found;
}

} // namespace

void PGQPrepareOperatorColumns(MatchExpression &ref, const CreatePropertyGraphInfo &pg_table,
                               PathFindingOperatorPlan &plan) {
	if (!plan.enabled) {
		return;
	}
	OperatorColumnResolver resolver(pg_table, plan);
	for (auto &path_pattern : ref.path_patterns) {
		for (auto &path_reference : path_pattern->path_elements) {
			resolver.CollectVariables(*path_reference);
		}
	}
	for (auto &column : ref.column_list) {
		resolver.CollectAlias(*column);
	}
	// A window function, an aggregate and a reference to another column are computed after the operator, a column with
	// an unresolved reference before it. An aggregate makes the query after the operator an aggregation, which cannot
	// pass on any column that was computed before.
	bool has_aggregate = false;
	bool has_unresolved = false;
	for (auto &column : ref.column_list) {
		resolver.Qualify(*column);
		has_aggregate = has_aggregate || ContainsAggregate(plan.context, *column);
		if (!PGQHasUnresolvedReference(*column, plan.column_aliases, plan.match_path_variables)) {
			continue;
		}
		has_unresolved = true;
		if (PGQContainsWindow(*column) || ReferencesColumnAlias(*column, plan.column_aliases)) {
			plan.enabled = false;
		}
	}
	if (has_aggregate && has_unresolved) {
		plan.enabled = false;
	}
}

} // namespace duckdb
