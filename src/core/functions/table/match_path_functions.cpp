#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/functions/table/match_cheapest_path.hpp"
#include "duckpgq/core/functions/table/match_element_rewrite.hpp"
#include "duckpgq/core/functions/table/match_path_finding.hpp"

#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"

#include <functional>

namespace duckdb {

// The translation of path_length, vertices or edges of a path, given [path] as the list of the path's rowids: vertex,
// edge, vertex and so on. element_id of a path is that list itself. With [vertex_key_values] the vertices of
// vertices and element_id are keys instead of rowids, see PGQMatchFunction::PathVertexKeyValues.
static unique_ptr<ParsedExpression> PGQPathFunctionExpression(const string &function_name,
                                                              unique_ptr<ParsedExpression> path,
                                                              const vector<string> &vertex_key_values) {
	if (function_name == "path_length") {
		vector<unique_ptr<ParsedExpression>> len_children;
		len_children.push_back(std::move(path));
		vector<unique_ptr<ParsedExpression>> div_children;
		div_children.push_back(make_uniq<FunctionExpression>("len", std::move(len_children)));
		div_children.push_back(ConstantExpression::Integer(2));
		return make_uniq<FunctionExpression>("//", std::move(div_children));
	}
	if (function_name == "vertices" || function_name == "edges") {
		vector<unique_ptr<ParsedExpression>> slice_children;
		slice_children.push_back(std::move(path));
		slice_children.push_back(ConstantExpression::Integer(function_name == "vertices" ? 1 : 2));
		slice_children.push_back(ConstantExpression::Integer(-1));
		slice_children.push_back(ConstantExpression::Integer(2));
		unique_ptr<ParsedExpression> slice = make_uniq<FunctionExpression>("list_slice", std::move(slice_children));
		if (function_name == "vertices") {
			return PGQMatchFunction::PathWithVertexKeys(std::move(slice), vertex_key_values, false);
		}
		return slice;
	}
	return PGQMatchFunction::PathWithVertexKeys(std::move(path), vertex_key_values, true);
}

// The translation of a path function of a fixed-length path, from the rowid columns of its elements: the length is a
// constant and the lists are list_value of the columns, so that no list of the whole path is built. With
// [vertex_key_values] the vertices are keys, as in PGQPathFunctionExpression.
static unique_ptr<ParsedExpression> PGQFixedLengthPathFunctionExpression(const string &function_name,
                                                                         vector<unique_ptr<ParsedExpression>> rowids,
                                                                         const vector<string> &vertex_key_values) {
	if (function_name == "path_length") {
		const auto edge_count = static_cast<int64_t>(rowids.size() / 2);
		return make_uniq<CastExpression>(LogicalType::BIGINT, ConstantExpression::Integer(edge_count));
	}
	if (function_name == "vertices" || function_name == "edges") {
		// Vertices are at the even positions of the path, edges at the odd ones.
		vector<unique_ptr<ParsedExpression>> elements;
		for (idx_t i = function_name == "vertices" ? 0 : 1; i < rowids.size(); i += 2) {
			elements.push_back(std::move(rowids[i]));
		}
		auto list = PGQRowidList(std::move(elements));
		if (function_name == "vertices") {
			return PGQMatchFunction::PathWithVertexKeys(std::move(list), vertex_key_values, false);
		}
		return list;
	}
	return PGQMatchFunction::PathWithVertexKeys(PGQRowidList(std::move(rowids)), vertex_key_values, true);
}

//! Builds the translation of a call of the path function named by its argument (in lower case).
using PGQPathFunctionTranslator = std::function<unique_ptr<ParsedExpression>(const string &function_name)>;

// Declared ahead of its definition below because it and PGQReplacePathFunctionsInLambda call each other.
static bool PGQReplacePathFunctions(unique_ptr<ParsedExpression> &expression,
                                    const case_insensitive_set_t &path_variables,
                                    const PGQPathFunctionTranslator &translate);

// Replaces the path-function calls in the body of [lambda], in which its parameters shadow the path variables of the
// same name, as in PGQRewriteLambda.
static bool PGQReplacePathFunctionsInLambda(LambdaExpression &lambda, const case_insensitive_set_t &path_variables,
                                            const PGQPathFunctionTranslator &translate) {
	string error;
	auto parameters = lambda.ExtractColumnRefExpressions(error);
	if (!error.empty()) {
		// DuckDB reports the invalid parameter list.
		return false;
	}
	auto body_variables = path_variables;
	for (auto &parameter : parameters) {
		body_variables.erase(parameter.get().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
	}
	if (body_variables.empty()) {
		return false;
	}
	return PGQReplacePathFunctions(lambda.RightMutable(), body_variables, translate);
}

// Replaces every call of a path function on [path_variables] in [expression], nested calls included, by what
// [translate] builds for it. Returns whether a call was replaced.
static bool PGQReplacePathFunctions(unique_ptr<ParsedExpression> &expression,
                                    const case_insensitive_set_t &path_variables,
                                    const PGQPathFunctionTranslator &translate) {
	auto call = PGQGetPathFunctionCall(*expression, path_variables);
	if (!call.function_name.empty()) {
		auto alias = expression->GetAlias();
		expression = translate(call.function_name);
		expression->SetAlias(alias);
		return true;
	}
	if (expression->GetExpressionClass() == ExpressionClass::LAMBDA) {
		return PGQReplacePathFunctionsInLambda(expression->Cast<LambdaExpression>(), path_variables, translate);
	}
	bool replaced = false;
	ParsedExpressionIterator::EnumerateChildren(*expression, [&](unique_ptr<ParsedExpression> &child) {
		replaced = PGQReplacePathFunctions(child, path_variables, translate) || replaced;
	});
	return replaced;
}

void PGQMatchFunction::CheckNamedSubpath(SubPath &subpath, MatchExpression &original_ref,
                                         CreatePropertyGraphInfo &pg_table, unique_ptr<SelectNode> &final_select_node,
                                         vector<unique_ptr<ParsedExpression>> &conditions, PathFindingCSRs &csrs,
                                         PathFindingOperatorPlan &operator_plan) {
	if (DeferPathFunctions(subpath, original_ref, pg_table, operator_plan)) {
		return;
	}
	// With duckpgq_path_finding_operator, vertices(p) and element_id(p) name a vertex by its key, also for a path
	// that the operator leaves to this translation, so that the setting decides the form and not the route.
	// Without the setting they list rowids.
	const auto vertex_key_values =
	    GetPathFindingOption(operator_plan.context) ? PathVertexKeyValues(subpath, pg_table) : vector<string>();
	PGQPathFunctionTranslator translate = [&](const string &function_name) {
		if (function_name == PGQ_PATH_COST_FUNCTION) {
			throw BinderException("path_cost(%s) requires an ANY CHEAPEST path pattern", subpath.path_variable);
		}
		auto path_rowids =
		    CreatePathRowids(subpath.path_list, original_ref, pg_table, final_select_node, conditions, csrs);
		if (path_rowids.IsFixedLength()) {
			return PGQFixedLengthPathFunctionExpression(function_name, path_rowids.TakeRowidColumns(),
			                                            vertex_key_values);
		}
		return PGQPathFunctionExpression(function_name, path_rowids.TakeList(), vertex_key_values);
	};
	if (PGQIsCheapestPath(subpath.path_list)) {
		// The search of ANY CHEAPEST computes the cost of the cheapest walk, not the walk itself.
		translate = [&](const string &function_name) {
			if (function_name != PGQ_PATH_COST_FUNCTION) {
				throw NotImplementedException("%s(%s) of the ANY CHEAPEST path %s is not supported; path_cost(%s) "
				                              "gives its cost",
				                              function_name, subpath.path_variable, subpath.path_variable,
				                              subpath.path_variable);
			}
			return NamedCheapestPathCost(subpath.path_list, pg_table, final_select_node, csrs);
		};
	}
	const case_insensitive_set_t path_variables {subpath.path_variable};
	for (auto &column : original_ref.column_list) {
		// A column without AS keeps the name of the expression as written, path_length(p) or (path_length(p) * 2).
		auto column_name = column->GetAlias().GetIdentifierName().empty() ? column->ToString() : string();
		if (PGQReplacePathFunctions(column, path_variables, translate) && !column_name.empty()) {
			column->SetAlias(Identifier(column_name));
		}
	}
}

} // namespace duckdb
