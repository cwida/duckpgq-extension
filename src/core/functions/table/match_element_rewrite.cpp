#include "duckpgq/core/functions/table/match_element_rewrite.hpp"
#include "duckpgq/core/functions/table/match_cheapest_path.hpp"
#include "duckpgq/core/functions/table/match_element_predicates.hpp"

#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/path_pattern.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"

namespace duckdb {

struct PGQMatchFunctionContext {
	PGQMatchFunctionContext(const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables,
	                        const CreatePropertyGraphInfo &pg_table)
	    : element_tables(element_tables), pg_table(pg_table) {
	}

	const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables;
	const CreatePropertyGraphInfo &pg_table;
	case_insensitive_map_t<PGQElementBinding> element_bindings;
	//! The struct a bare element variable is replaced with, per variable whose table is in the catalog.
	case_insensitive_map_t<string> element_struct_sql;
	case_insensitive_set_t path_variables;
	//! The expression MATCHNUM() is replaced with; empty when it is not rewritten in this pass.
	string matchnum_sql;

	PGQElementScope Scope(const string &local_edge) const {
		return PGQElementScope {element_tables, element_bindings, pg_table, local_edge};
	}
};

bool PGQElementScope::BindsOneElement(const string &variable) const {
	auto binding = element_bindings.find(variable);
	if (binding == element_bindings.end()) {
		return false;
	}
	return binding->second.singleton || StringUtil::CIEquals(variable, local_edge);
}

const PropertyGraphTable &PGQSingletonElement(const ParsedExpression &argument, const PGQElementScope &scope,
                                              const string &what, string &variable) {
	if (argument.GetExpressionClass() != ExpressionClass::COLUMN_REF ||
	    argument.Cast<ColumnRefExpression>().ColumnNames().size() != 1) {
		throw BinderException("%s: the operand %s is not an element variable", what, argument.ToString());
	}
	variable = argument.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
	auto table = scope.element_tables.find(variable);
	if (table == scope.element_tables.end() || !scope.element_bindings.count(variable)) {
		throw BinderException("%s: %s is not an element variable of the MATCH", what, variable);
	}
	if (!scope.BindsOneElement(variable)) {
		throw BinderException("%s: %s is the variable of a quantified edge, which is bound to a list of edges; a "
		                      "variable bound to one element is required",
		                      what, variable);
	}
	return *table->second;
}

static void PGQCollectElementBindings(const vector<unique_ptr<PathReference>> &path_list,
                                      PGQMatchFunctionContext &context, bool in_quantifier, bool in_optional) {
	// The vertex after an edge quantified with ? is unmatched together with the edge (AddOptionalSegment).
	bool after_optional = false;
	for (auto &path_reference : path_list) {
		const bool optional = in_optional || after_optional;
		after_optional = false;
		if (path_reference->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
			auto &element = path_reference->Cast<PathElement>();
			auto &binding = context.element_bindings[element.variable_binding];
			binding.singleton = binding.singleton && !in_quantifier;
			binding.conditional = binding.conditional || optional;
			continue;
		}
		auto &subpath = path_reference->Cast<SubPath>();
		if (!subpath.path_variable.empty()) {
			context.path_variables.insert(subpath.path_variable);
		}
		// `?` binds its variables to at most one element (a conditional singleton); any other quantifier makes them
		// group variables. A subpath {1,1} also wraps an element with a WHERE, so it cannot count as quantified.
		const bool quantified = !subpath.optional && (subpath.lower != 1 || subpath.upper != 1);
		PGQCollectElementBindings(subpath.path_list, context, in_quantifier || quantified,
		                          optional || subpath.optional);
		after_optional = subpath.optional;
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
		expression->SetAlias(Identifier(alias));
	} else if (top_level) {
		expression->SetAlias(Identifier(default_alias));
	}
}

// Rewrites the call MATCHNUM() in [expression]; see PGQRewriteExpression for the flags.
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

// A function of a path variable, which CheckNamedSubpath translates in the COLUMNS clause ([column]) only.
static void PGQCheckPathFunction(const string &function_name, const string &variable, bool column) {
	if (column) {
		return;
	}
	// 6.10: PATH_LENGTH is a value of the whole path, not available inside the graph pattern.
	if (function_name == "path_length") {
		throw BinderException("path_length(%s) can only be used in the COLUMNS clause of GRAPH_TABLE", variable);
	}
	throw NotImplementedException("%s(%s) of the path variable %s is only supported in the COLUMNS clause",
	                              function_name, variable, variable);
}

PGQPathFunctionCall PGQGetPathFunctionCall(const ParsedExpression &expression,
                                           const case_insensitive_set_t &path_variables) {
	if (expression.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return PGQPathFunctionCall();
	}
	auto &function = expression.Cast<FunctionExpression>();
	auto function_name = StringUtil::Lower(function.FunctionName().GetIdentifierName());
	if (function_name != "path_length" && function_name != "vertices" && function_name != "edges" &&
	    function_name != "element_id" && function_name != PGQ_PATH_COST_FUNCTION) {
		return PGQPathFunctionCall();
	}
	auto &arguments = function.GetArguments();
	if (arguments.size() != 1 || arguments[0].GetExpression().GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return PGQPathFunctionCall();
	}
	auto &column_names = arguments[0].GetExpression().Cast<ColumnRefExpression>().ColumnNames();
	if (column_names.size() != 1 || !path_variables.count(column_names[0].GetIdentifierName())) {
		return PGQPathFunctionCall();
	}
	PGQPathFunctionCall call;
	call.function_name = std::move(function_name);
	call.path_variable = column_names[0].GetIdentifierName();
	return call;
}

// Rewrites the call ELEMENT_ID(<element variable>) in [expression]; see PGQRewriteExpression for the flags.
static void PGQRewriteElementId(unique_ptr<ParsedExpression> &expression, const PGQElementScope &scope,
                                bool top_level) {
	auto &arguments = expression->Cast<FunctionExpression>().GetArguments();
	if (arguments.size() != 1) {
		throw BinderException("element_id takes one argument, an element variable or a path variable");
	}
	auto &argument = arguments[0].GetExpression();
	string variable;
	auto &table = PGQSingletonElement(argument, scope, "element_id(" + argument.ToString() + ")", variable);
	PGQReplaceMatchFunction(expression, PGQElementIdExpression(variable, table), top_level,
	                        "element_id(" + variable + ")");
}

// The whole element of every element variable: a struct of every column of its element table, as DuckDB builds one
// for a table reference. A table that is not in the catalog is left out.
static void PGQCollectElementStructs(ClientContext &client_context, PGQMatchFunctionContext &context) {
	for (auto &entry : context.element_tables) {
		auto table_entry = GetPropertyGraphTableEntry(client_context, *entry.second);
		if (!table_entry) {
			continue;
		}
		vector<string> fields;
		for (auto &column : table_entry->GetColumns().Logical()) {
			auto name = column.GetName();
			fields.push_back(DuckPGQSQL::Identifier(name) + " := " + DuckPGQSQL::Column(name, entry.first));
		}
		context.element_struct_sql[entry.first] = "struct_pack(" + StringUtil::Join(fields, ", ") + ")";
	}
}

// Rewrites a bare element variable, the whole element, into the struct of its row. Left to DuckDB, the name would
// bind to a column of that name in any element table first. A group variable is left as it is; see
// PGQRewriteExpression for the flags.
static void PGQRewriteElementReference(unique_ptr<ParsedExpression> &expression, const PGQMatchFunctionContext &context,
                                       bool top_level, const string &local_edge) {
	auto &column_names = expression->Cast<ColumnRefExpression>().ColumnNames();
	if (column_names.size() != 1) {
		return;
	}
	auto variable = column_names[0].GetIdentifierName();
	auto element_struct = context.element_struct_sql.find(variable);
	if (element_struct == context.element_struct_sql.end() || !context.Scope(local_edge).BindsOneElement(variable)) {
		return;
	}
	// A path variable of the same name takes precedence, as in p = ... (p:Person) ... vertices(p).
	if (context.path_variables.count(variable)) {
		return;
	}
	PGQReplaceMatchFunction(expression,
	                        DuckPGQSQL::ParseExpression(element_struct->second, "DuckPGQ MATCH element reference"),
	                        top_level, variable);
}

// Declared ahead of its definition below because it and PGQRewriteLambda call each other.
static void PGQRewriteExpression(unique_ptr<ParsedExpression> &expression, const PGQMatchFunctionContext &context,
                                 bool column, bool top_level, const string &local_edge);

// Rewrites the body of [lambda], in which its parameters shadow the element and path variables of the same name.
static void PGQRewriteLambda(LambdaExpression &lambda, const PGQMatchFunctionContext &context, bool column,
                             const string &local_edge) {
	string error;
	auto parameters = lambda.ExtractColumnRefExpressions(error);
	if (!error.empty()) {
		// DuckDB reports the invalid parameter list.
		return;
	}
	auto body_context = context;
	for (auto &parameter : parameters) {
		auto name = parameter.get().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
		body_context.element_struct_sql.erase(name);
		body_context.path_variables.erase(name);
	}
	PGQRewriteExpression(lambda.RightMutable(), body_context, column, false, local_edge);
}

// Rewrites ELEMENT_ID(<element variable>), MATCHNUM(), the predicates on element variables and bare element variables
// in [expression], and rejects a function of a path variable outside the COLUMNS clause. [column] is set for an
// expression of the COLUMNS clause, [top_level] for the whole expression of a column. Inside the WHERE of a quantified
// edge, [local_edge] is that edge's variable, which there denotes the one edge the WHERE is evaluated for.
static void PGQRewriteExpression(unique_ptr<ParsedExpression> &expression, const PGQMatchFunctionContext &context,
                                 bool column, bool top_level, const string &local_edge) {
	if (!expression) {
		return;
	}
	auto recurse = [&]() {
		ParsedExpressionIterator::EnumerateChildren(*expression, [&](unique_ptr<ParsedExpression> &child) {
			PGQRewriteExpression(child, context, column, false, local_edge);
		});
	};
	if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		PGQRewriteElementReference(expression, context, top_level, local_edge);
		return;
	}
	if (expression->GetExpressionClass() == ExpressionClass::LAMBDA) {
		PGQRewriteLambda(expression->Cast<LambdaExpression>(), context, column, local_edge);
		return;
	}
	if (expression->GetExpressionClass() != ExpressionClass::FUNCTION) {
		recurse();
		return;
	}
	auto path_call = PGQGetPathFunctionCall(*expression, context.path_variables);
	if (!path_call.function_name.empty()) {
		PGQCheckPathFunction(path_call.function_name, path_call.path_variable, column);
		return;
	}
	auto function_name = StringUtil::Lower(expression->Cast<FunctionExpression>().FunctionName().GetIdentifierName());
	if (function_name == "matchnum" && !context.matchnum_sql.empty()) {
		PGQRewriteMatchnum(expression, context, column, top_level);
		return;
	}
	auto scope = context.Scope(local_edge);
	if (function_name == "element_id") {
		PGQRewriteElementId(expression, scope, top_level);
		return;
	}
	if (PGQRewriteElementPredicate(expression, scope)) {
		return;
	}
	recurse();
}

// Rewrites an entry of the COLUMNS clause. Without AS, an entry that the rewrite changes is named as written, not after
// its translation.
static void PGQRewriteColumn(unique_ptr<ParsedExpression> &column, const PGQMatchFunctionContext &context) {
	auto written = column->ToString();
	PGQRewriteExpression(column, context, true, true, string());
	if (!column->HasAlias() && column->ToString() != written) {
		column->SetAlias(Identifier(written));
	}
}

// Rewrites the WHERE clauses of the subpaths in [path_list], nested ones included.
static void PGQRewritePathList(vector<unique_ptr<PathReference>> &path_list, const PGQMatchFunctionContext &context) {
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
		PGQRewriteExpression(subpath.where_clause, context, false, false, local_edge);
		PGQRewritePathList(subpath.path_list, context);
	}
}

void PGQRewriteMatchFunctions(ClientContext &context, MatchExpression &match,
                              const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables,
                              const CreatePropertyGraphInfo &pg_table, const string &matchnum_sql) {
	PGQMatchFunctionContext function_context(element_tables, pg_table);
	function_context.matchnum_sql = matchnum_sql;
	PGQCollectElementStructs(context, function_context);
	for (auto &path_pattern : match.path_patterns) {
		PGQCollectElementBindings(path_pattern->path_elements, function_context, false, false);
	}
	for (auto &path_pattern : match.path_patterns) {
		PGQRewritePathList(path_pattern->path_elements, function_context);
	}
	for (auto &column : match.column_list) {
		PGQRewriteColumn(column, function_context);
	}
	PGQRewriteExpression(match.where_clause, function_context, false, false, string());
}

} // namespace duckdb
