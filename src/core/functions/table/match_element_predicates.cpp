#include "duckpgq/core/functions/table/match_element_predicates.hpp"

#include "duckpgq/core/functions/table/match_element_labels.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/parser/element_predicate.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"

namespace duckdb {

namespace {

enum class PGQElementKind : uint8_t { ANY, VERTEX, EDGE };

// The element variable named by [argument] of the predicate [predicate], which must be a variable of [kind] bound to
// one element.
const PropertyGraphTable &PGQPredicateOperand(const ParsedExpression &argument, PGQElementKind kind,
                                              const string &predicate, const PGQElementScope &scope, string &variable) {
	auto &table = PGQSingletonElement(argument, scope, predicate, variable);
	if (kind == PGQElementKind::VERTEX && !table.is_vertex_table) {
		throw BinderException("%s: %s is an edge variable, a vertex variable is required", predicate, variable);
	}
	if (kind == PGQElementKind::EDGE && table.is_vertex_table) {
		throw BinderException("%s: %s is a vertex variable, an edge variable is required", predicate, variable);
	}
	return table;
}

// [value] for elements that are bound, NULL when one of [variables] is not bound to an element (the unmatched side
// of `?`), as for any other predicate on a null value.
string PGQTruthValueOfBound(const vector<string> &variables, bool value) {
	vector<string> unbound;
	for (auto &variable : variables) {
		unbound.push_back(DuckPGQSQL::Column(string("rowid"), variable) + " IS NULL");
	}
	return "CASE WHEN " + StringUtil::Join(unbound, " OR ") + " THEN NULL ELSE " + (value ? "true" : "false") + " END";
}

void PGQCheckArgumentCount(const FunctionExpression &function, idx_t count, const string &predicate) {
	if (function.GetArguments().size() != count) {
		throw BinderException("%s takes %d arguments, got %d", predicate, count, function.GetArguments().size());
	}
}

const ParsedExpression &PGQArgument(const FunctionExpression &function, idx_t index) {
	return function.GetArguments()[index].GetExpression();
}

// 8.2: DuckPGQ has no undirected edge tables, so every edge is directed.
string PGQIsDirectedSQL(const FunctionExpression &function, const PGQElementScope &scope) {
	PGQCheckArgumentCount(function, 1, "IS DIRECTED");
	string edge;
	PGQPredicateOperand(PGQArgument(function, 0), PGQElementKind::EDGE, "IS DIRECTED", scope, edge);
	return PGQTruthValueOfBound({edge}, true);
}

bool PGQIsLabelArgument(const ParsedExpression &argument) {
	if (argument.GetExpressionClass() != ExpressionClass::CONSTANT) {
		return false;
	}
	auto value = argument.Cast<ConstantExpression>().GetLiteral().ToValue();
	return !value.IsNull() && value.type().id() == LogicalTypeId::VARCHAR;
}

// The label names of IS LABELED, which the grammar passes as string constants; a direct call of the internal function
// can pass anything.
vector<string> PGQLabelArguments(const FunctionExpression &function) {
	auto &arguments = function.GetArguments();
	vector<string> labels;
	for (idx_t i = 1; i < arguments.size(); i++) {
		auto &argument = PGQArgument(function, i);
		if (!PGQIsLabelArgument(argument)) {
			break;
		}
		labels.push_back(StringValue::Get(argument.Cast<ConstantExpression>().GetLiteral().ToValue()));
	}
	if (labels.empty() || labels.size() + 1 != arguments.size()) {
		throw BinderException("IS LABELED takes an element variable and at least one label");
	}
	return labels;
}

// 8.3: the main label of a table holds for each of its rows, a sublabel for the rows with its discriminator bit.
string PGQIsLabeledSQL(const FunctionExpression &function, const PGQElementScope &scope) {
	auto labels = PGQLabelArguments(function);
	auto predicate = "IS LABELED " + StringUtil::Join(labels, "|");
	string variable;
	auto &table = PGQPredicateOperand(PGQArgument(function, 0), PGQElementKind::ANY, predicate, scope, variable);
	vector<string> conditions;
	bool has_main_label = false;
	for (auto &label : labels) {
		if (scope.pg_table.label_map.find(label) == scope.pg_table.label_map.end()) {
			throw BinderException("%s: the label %s is not registered in property graph %s", predicate, label,
			                      scope.pg_table.property_graph_name);
		}
		has_main_label = has_main_label || table.main_label == label;
		auto condition = PGQSublabelCondition(table, label, variable);
		if (!condition.empty()) {
			conditions.push_back(std::move(condition));
		}
	}
	if (has_main_label || conditions.empty()) {
		return PGQTruthValueOfBound({variable}, has_main_label);
	}
	return "(" + StringUtil::Join(conditions, " OR ") + ")";
}

// 8.4: the key comparison by which the edge references the vertex, on the columns of the edge row as stored; false
// when the vertex table is not that end of the edge table.
string PGQIsEndpointSQL(const FunctionExpression &function, const PGQElementScope &scope, bool source) {
	auto predicate = source ? string("IS SOURCE OF") : string("IS DESTINATION OF");
	PGQCheckArgumentCount(function, 2, predicate);
	string vertex;
	string edge;
	auto &vertex_table =
	    PGQPredicateOperand(PGQArgument(function, 0), PGQElementKind::VERTEX, predicate, scope, vertex);
	auto &edge_table = PGQPredicateOperand(PGQArgument(function, 1), PGQElementKind::EDGE, predicate, scope, edge);
	auto &end_table = source ? edge_table.source_pg_table : edge_table.destination_pg_table;
	if (!end_table || !end_table->SameTableIdentity(vertex_table)) {
		return PGQTruthValueOfBound({vertex, edge}, false);
	}
	auto &vertex_keys = source ? edge_table.source_pk : edge_table.destination_pk;
	auto &edge_keys = source ? edge_table.source_fk : edge_table.destination_fk;
	vector<string> comparisons;
	for (idx_t i = 0; i < vertex_keys.size(); i++) {
		comparisons.push_back(DuckPGQSQL::Column(vertex_keys[i], vertex) + " = " +
		                      DuckPGQSQL::Column(edge_keys[i], edge));
	}
	return "(" + StringUtil::Join(comparisons, " AND ") + ")";
}

// 8.8: whether the table of the element exports a property of that name, which is the same for each of its rows.
string PGQPropertyExistsSQL(const FunctionExpression &function, const PGQElementScope &scope) {
	if (function.GetArguments().size() != 2 ||
	    PGQArgument(function, 1).GetExpressionClass() != ExpressionClass::COLUMN_REF ||
	    PGQArgument(function, 1).Cast<ColumnRefExpression>().ColumnNames().size() != 1) {
		throw BinderException("PROPERTY_EXISTS takes an element variable and a property name");
	}
	auto &property = PGQArgument(function, 1).Cast<ColumnRefExpression>().GetColumnName();
	string variable;
	auto &table = PGQPredicateOperand(PGQArgument(function, 0), PGQElementKind::ANY,
	                                  "PROPERTY_EXISTS(..., " + property.GetIdentifierName() + ")", scope, variable);
	return PGQTruthValueOfBound({variable}, table.FindPropertyColumn(property) != nullptr);
}

struct PGQElementOperand {
	string variable;
	reference<const PropertyGraphTable> table;
};

// The operands of SAME or ALL_DIFFERENT (8.5, 8.6): at least two element variables, each bound to exactly one element,
// all vertex variables or all edge variables.
vector<PGQElementOperand> PGQElementListOperands(const FunctionExpression &function, const string &predicate,
                                                 const PGQElementScope &scope) {
	auto &arguments = function.GetArguments();
	if (arguments.size() < 2) {
		throw BinderException("%s takes at least two element variables, got %d", predicate, arguments.size());
	}
	vector<PGQElementOperand> operands;
	for (idx_t i = 0; i < arguments.size(); i++) {
		string variable;
		auto &table = PGQSingletonElement(PGQArgument(function, i), scope, predicate, variable);
		if (scope.element_bindings.at(variable).conditional) {
			throw BinderException("%s: %s is on the optional side of an edge quantified with ?, which may be bound to "
			                      "no element; a variable bound to exactly one element is required",
			                      predicate, variable);
		}
		if (!operands.empty() && operands[0].table.get().is_vertex_table != table.is_vertex_table) {
			throw BinderException("%s: %s and %s are not both vertex variables or both edge variables", predicate,
			                      operands[0].variable, variable);
		}
		operands.push_back(PGQElementOperand {std::move(variable), table});
	}
	return operands;
}

// An element is a row of one element table, which its main label names (as in ELEMENT_ID); a table listed twice in
// the graph under different labels holds different elements.
bool PGQSameElementTable(const PropertyGraphTable &left, const PropertyGraphTable &right) {
	return left.SameTableIdentity(right) && left.main_label == right.main_label;
}

// The comparison of the rowids of two elements of the same table.
string PGQRowidComparison(const PGQElementOperand &left, const PGQElementOperand &right, const string &comparison) {
	return DuckPGQSQL::Column(string("rowid"), left.variable) + " " + comparison + " " +
	       DuckPGQSQL::Column(string("rowid"), right.variable);
}

// 8.6: every operand is the element of the first one; an element of another table never is.
string PGQSameSQL(const FunctionExpression &function, const PGQElementScope &scope) {
	auto operands = PGQElementListOperands(function, "SAME", scope);
	vector<string> comparisons;
	for (idx_t i = 1; i < operands.size(); i++) {
		if (!PGQSameElementTable(operands[0].table, operands[i].table)) {
			return "false";
		}
		comparisons.push_back(PGQRowidComparison(operands[0], operands[i], "="));
	}
	return "(" + StringUtil::Join(comparisons, " AND ") + ")";
}

// 8.5: the operands differ pairwise; two elements of different tables always do.
string PGQAllDifferentSQL(const FunctionExpression &function, const PGQElementScope &scope) {
	auto operands = PGQElementListOperands(function, "ALL_DIFFERENT", scope);
	vector<string> comparisons;
	for (idx_t i = 0; i < operands.size(); i++) {
		for (idx_t j = i + 1; j < operands.size(); j++) {
			if (PGQSameElementTable(operands[i].table, operands[j].table)) {
				comparisons.push_back(PGQRowidComparison(operands[i], operands[j], "<>"));
			}
		}
	}
	if (comparisons.empty()) {
		return "true";
	}
	return "(" + StringUtil::Join(comparisons, " AND ") + ")";
}

} // namespace

bool PGQIsPropertyExists(const ParsedExpression &expression) {
	return expression.GetExpressionClass() == ExpressionClass::FUNCTION &&
	       StringUtil::CIEquals(expression.Cast<FunctionExpression>().FunctionName().GetIdentifierName(),
	                            PGQElementPredicate::PROPERTY_EXISTS);
}

bool PGQRewriteElementPredicate(unique_ptr<ParsedExpression> &expression, const PGQElementScope &scope) {
	if (expression->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &function = expression->Cast<FunctionExpression>();
	auto name = function.FunctionName().GetIdentifierName();
	string condition;
	if (StringUtil::CIEquals(name, PGQElementPredicate::IS_DIRECTED)) {
		condition = PGQIsDirectedSQL(function, scope);
	} else if (StringUtil::CIEquals(name, PGQElementPredicate::IS_LABELED)) {
		condition = PGQIsLabeledSQL(function, scope);
	} else if (StringUtil::CIEquals(name, PGQElementPredicate::IS_SOURCE_OF)) {
		condition = PGQIsEndpointSQL(function, scope, true);
	} else if (StringUtil::CIEquals(name, PGQElementPredicate::IS_DESTINATION_OF)) {
		condition = PGQIsEndpointSQL(function, scope, false);
	} else if (StringUtil::CIEquals(name, PGQElementPredicate::SAME)) {
		condition = PGQSameSQL(function, scope);
	} else if (StringUtil::CIEquals(name, PGQElementPredicate::ALL_DIFFERENT)) {
		condition = PGQAllDifferentSQL(function, scope);
	} else if (PGQIsPropertyExists(function)) {
		condition = PGQPropertyExistsSQL(function, scope);
	} else {
		return false;
	}
	// The grammar names the call as written, which is the name of a COLUMNS entry without AS.
	auto alias = expression->GetAlias();
	expression = DuckPGQSQL::ParseExpression(condition, "DuckPGQ MATCH element predicate");
	expression->SetAlias(alias);
	return true;
}

} // namespace duckdb
