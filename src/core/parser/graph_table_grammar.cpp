#include "duckpgq/core/parser/duckpgq_grammar.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/peg/ast/table_alias.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckpgq/parser/element_predicate.hpp"
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/path_pattern.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckpgq_graph_table_grammar.hpp"

namespace duckdb {

// A rule whose body is a single choice parses to a list holding that choice; return the chosen alternative.
ParseResult &DuckPGQGetChoice(ParseResult &parse_result) {
	return parse_result.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
}

// Concatenate the keyword/operator tokens below a parse result, e.g. "<-" for the sequence '<' '-'.
static void CollectLiteralText(ParseResult &parse_result, string &text) {
	switch (parse_result.type) {
	case ParseResultType::KEYWORD:
		text += parse_result.Cast<KeywordParseResult>().keyword;
		break;
	case ParseResultType::LIST:
		for (auto &child : parse_result.Cast<ListParseResult>().GetChildren()) {
			CollectLiteralText(child.get(), text);
		}
		break;
	case ParseResultType::CHOICE:
		CollectLiteralText(parse_result.Cast<ChoiceParseResult>().GetResult(), text);
		break;
	case ParseResultType::OPTIONAL: {
		auto &optional = parse_result.Cast<OptionalParseResult>();
		if (optional.HasResult()) {
			CollectLiteralText(optional.GetResult(), text);
		}
		break;
	}
	default:
		break;
	}
}

string DuckPGQLiteralText(ParseResult &parse_result) {
	string text;
	CollectLiteralText(parse_result, text);
	return StringUtil::Upper(text);
}

namespace {

// NumberLiteral that must be an unsigned integer; NumberLiteral also matches decimals and floats, which are rejected
// here instead of being rounded. `what` names the construct in the error.
int64_t TransformUnsignedInteger(PEGTransformer &transformer, ParseResult &parse_result, const string &what) {
	auto expression = transformer.Transform<unique_ptr<ParsedExpression>>(parse_result);
	auto value = expression->Cast<ConstantExpression>().GetLiteral().ToValue();
	if (!value.type().IsIntegral()) {
		throw ParserException("%s must be an unsigned integer, got %s", what,
		                      parse_result.Cast<NumberParseResult>().number);
	}
	return value.GetValue<int64_t>();
}

PGQPathMode PathModeFromText(const string &text) {
	if (text == "WALK") {
		return PGQPathMode::WALK;
	}
	if (text == "TRAIL") {
		return PGQPathMode::TRAIL;
	}
	if (text == "SIMPLE") {
		return PGQPathMode::SIMPLE;
	}
	if (text == "ACYCLIC") {
		return PGQPathMode::ACYCLIC;
	}
	throw ParserException("Unsupported graph path mode %s", text);
}

PathElement &GetSinglePathElement(PathReference &path_reference) {
	if (path_reference.path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
		return static_cast<PathElement &>(path_reference);
	}
	auto &subpath = static_cast<SubPath &>(path_reference);
	if (subpath.path_list.size() != 1 ||
	    subpath.path_list[0]->path_reference_type != PGQPathReferenceType::PATH_ELEMENT) {
		throw ParserException("Expected a single graph path element");
	}
	return static_cast<PathElement &>(*subpath.path_list[0]);
}

// '(' Identifier? DuckPGQElementLabel? WhereClause? ')' or '[' Identifier? DuckPGQElementLabel? WhereClause? ']'
// An element without a variable is anonymous and gets a generated name; the binder infers a missing label.
unique_ptr<PathReference> TransformElement(PEGTransformer &transformer, ParseResult &parse_result,
                                           PGQMatchType match_type, idx_t &anonymous_counter) {
	auto &list = parse_result.Cast<ListParseResult>();
	auto element = make_uniq<PathElement>(PGQPathReferenceType::PATH_ELEMENT);
	element->match_type = match_type;
	auto &variable = list.Child<OptionalParseResult>(1);
	if (variable.HasResult()) {
		element->variable_binding = transformer.Transform<Identifier>(variable.GetResult()).GetIdentifierName();
	} else {
		element->anonymous = true;
		element->variable_binding = "__pgq_anonymous_" + std::to_string(anonymous_counter++);
	}
	auto &label = list.Child<OptionalParseResult>(2);
	if (label.HasResult()) {
		// (':' / 'IS') ColId DuckPGQLabelAlternative*
		auto &label_list = label.GetResult().Cast<ListParseResult>();
		element->label = transformer.Transform<Identifier>(label_list.GetChild(1)).GetIdentifierName();
		auto &alternatives = label_list.Child<OptionalParseResult>(2);
		if (alternatives.HasResult()) {
			element->label_disjunction.push_back(element->label);
			for (auto &alternative : alternatives.GetResult().Cast<RepeatParseResult>().GetChildren()) {
				auto &alternative_list = alternative.get().Cast<ListParseResult>();
				element->label_disjunction.push_back(
				    transformer.Transform<Identifier>(alternative_list.GetChild(1)).GetIdentifierName());
			}
		}
	}
	auto &where_clause = list.Child<OptionalParseResult>(3);
	if (!where_clause.HasResult()) {
		return std::move(element);
	}
	// An element-local WHERE is represented as a single-element subpath carrying the condition.
	auto subpath = make_uniq<SubPath>(PGQPathReferenceType::SUBPATH);
	subpath->where_clause = transformer.Transform<unique_ptr<ParsedExpression>>(where_clause.GetResult());
	subpath->path_list.push_back(std::move(element));
	return std::move(subpath);
}

PGQMatchType EdgeDirection(const string &left, const string &right) {
	auto left_arrow = left == "<-";
	auto right_arrow = right == "->";
	if (left_arrow && right_arrow) {
		return PGQMatchType::MATCH_EDGE_LEFT_RIGHT;
	}
	if (left_arrow) {
		return PGQMatchType::MATCH_EDGE_LEFT;
	}
	if (right_arrow) {
		return PGQMatchType::MATCH_EDGE_RIGHT;
	}
	return PGQMatchType::MATCH_EDGE_ANY;
}

void ApplyQuantifier(PEGTransformer &transformer, optional_ptr<ParseResult> quantifier, const string &fused_quantifier,
                     SubPath &subpath) {
	static constexpr const char *QUANTIFIER_BOUND = "Quantifier bound";
	auto unbounded = NumericLimits<int64_t>::Maximum();
	string text = fused_quantifier;
	if (quantifier) {
		auto &choice = DuckPGQGetChoice(*quantifier);
		if (choice.Name() == "DuckPGQFixedQuantifier") {
			auto fixed =
			    TransformUnsignedInteger(transformer, choice.Cast<ListParseResult>().GetChild(1), QUANTIFIER_BOUND);
			subpath.lower = fixed;
			subpath.upper = fixed;
			return;
		}
		if (choice.Name() == "DuckPGQRangeQuantifier") {
			auto &range = choice.Cast<ListParseResult>();
			auto &lower = range.Child<OptionalParseResult>(1);
			auto &upper = range.Child<OptionalParseResult>(3);
			subpath.lower =
			    lower.HasResult() ? TransformUnsignedInteger(transformer, lower.GetResult(), QUANTIFIER_BOUND) : 0;
			subpath.upper = upper.HasResult()
			                    ? TransformUnsignedInteger(transformer, upper.GetResult(), QUANTIFIER_BOUND)
			                    : unbounded;
			if (subpath.lower > subpath.upper) {
				throw ConstraintException("Lower bound greater than upper bound");
			}
			return;
		}
		text = DuckPGQLiteralText(choice);
	}
	subpath.lower = text == "+" ? 1 : 0;
	subpath.upper = text == "?" ? 1 : unbounded;
	subpath.optional = text == "?";
}

PGQMatchType AbbreviatedEdgeDirection(const string &arrow) {
	if (arrow == "<->") {
		return PGQMatchType::MATCH_EDGE_LEFT_RIGHT;
	}
	if (arrow == "<-") {
		return PGQMatchType::MATCH_EDGE_LEFT;
	}
	if (arrow == "->") {
		return PGQMatchType::MATCH_EDGE_RIGHT;
	}
	return PGQMatchType::MATCH_EDGE_ANY;
}

// DuckPGQAbbreviatedFused / (DuckPGQAbbreviatedArrow DuckPGQQuantifier?): an anonymous edge without a body.
unique_ptr<PathReference> TransformAbbreviatedEdge(PEGTransformer &transformer, ParseResult &parse_result,
                                                   idx_t &anonymous_counter) {
	auto edge = make_uniq<PathElement>(PGQPathReferenceType::PATH_ELEMENT);
	edge->anonymous = true;
	edge->variable_binding = "__pgq_anonymous_" + std::to_string(anonymous_counter++);

	auto &choice = DuckPGQGetChoice(parse_result);
	string fused_quantifier;
	optional_ptr<ParseResult> quantifier;
	bool has_quantifier;
	if (choice.Name() == "DuckPGQAbbreviatedFused") {
		auto fused = DuckPGQLiteralText(choice);
		edge->match_type = AbbreviatedEdgeDirection(fused.substr(0, fused.size() - 1));
		fused_quantifier = fused.substr(fused.size() - 1);
		has_quantifier = true;
	} else {
		auto &list = choice.Cast<ListParseResult>();
		edge->match_type = AbbreviatedEdgeDirection(DuckPGQLiteralText(list.GetChild(0)));
		auto &optional_quantifier = list.Child<OptionalParseResult>(1);
		has_quantifier = optional_quantifier.HasResult();
		if (has_quantifier) {
			quantifier = &optional_quantifier.GetResult();
		}
	}
	if (!has_quantifier) {
		return std::move(edge);
	}
	auto result = make_uniq<SubPath>(PGQPathReferenceType::SUBPATH);
	result->path_list.push_back(std::move(edge));
	ApplyQuantifier(transformer, quantifier, fused_quantifier, *result);
	return std::move(result);
}

// (DuckPGQEdgeLeft DuckPGQEdgeBody DuckPGQEdgeTail) / DuckPGQAbbreviatedEdge
unique_ptr<PathReference> TransformQuantifiedEdge(PEGTransformer &transformer, ParseResult &parse_result,
                                                  idx_t &anonymous_counter) {
	auto &choice = DuckPGQGetChoice(parse_result);
	if (choice.Name() == "DuckPGQAbbreviatedEdge") {
		return TransformAbbreviatedEdge(transformer, choice, anonymous_counter);
	}
	auto &list = choice.Cast<ListParseResult>();
	auto edge = TransformElement(transformer, list.GetChild(1), PGQMatchType::MATCH_EDGE_ANY, anonymous_counter);
	auto left = DuckPGQLiteralText(list.GetChild(0));

	// DuckPGQFusedTail / (DuckPGQEdgeRight DuckPGQQuantifier?)
	auto &tail = DuckPGQGetChoice(list.GetChild(2));
	string right;
	string fused_quantifier;
	optional_ptr<ParseResult> quantifier;
	bool has_quantifier;
	if (tail.Name() == "DuckPGQFusedTail") {
		auto fused = DuckPGQLiteralText(tail);
		right = fused.substr(0, fused.size() - 1);
		fused_quantifier = fused.substr(fused.size() - 1);
		has_quantifier = true;
	} else {
		auto &tail_list = tail.Cast<ListParseResult>();
		right = DuckPGQLiteralText(tail_list.GetChild(0));
		auto &optional_quantifier = tail_list.Child<OptionalParseResult>(1);
		has_quantifier = optional_quantifier.HasResult();
		if (has_quantifier) {
			quantifier = &optional_quantifier.GetResult();
		}
	}
	GetSinglePathElement(*edge).match_type = EdgeDirection(left, right);
	auto &cost = list.GetChild(1).Cast<ListParseResult>().Child<OptionalParseResult>(4);
	if (!has_quantifier && !cost.HasResult()) {
		return edge;
	}
	auto result = make_uniq<SubPath>(PGQPathReferenceType::SUBPATH);
	if (cost.HasResult()) {
		// 'COST' Expression; an edge with a COST and no quantifier is a {1,1} subpath carrying it.
		result->cost =
		    transformer.Transform<unique_ptr<ParsedExpression>>(cost.GetResult().Cast<ListParseResult>().GetChild(1));
	}
	if (edge->path_reference_type == PGQPathReferenceType::SUBPATH) {
		// Fold an element-local WHERE into the quantified subpath instead of nesting two subpaths.
		auto &nested = static_cast<SubPath &>(*edge);
		result->where_clause = std::move(nested.where_clause);
		result->path_list.push_back(std::move(nested.path_list[0]));
	} else {
		result->path_list.push_back(std::move(edge));
	}
	if (has_quantifier) {
		ApplyQuantifier(transformer, quantifier, fused_quantifier, *result);
	}
	return std::move(result);
}

// DuckPGQVertex DuckPGQEdgeVertex*
unique_ptr<PathPattern> TransformPathSequence(PEGTransformer &transformer, ParseResult &parse_result,
                                              idx_t &anonymous_counter) {
	auto &list = parse_result.Cast<ListParseResult>();
	auto pattern = make_uniq<PathPattern>();
	pattern->path_elements.push_back(
	    TransformElement(transformer, list.GetChild(0), PGQMatchType::MATCH_VERTEX, anonymous_counter));
	auto &repeat = list.Child<OptionalParseResult>(1);
	if (!repeat.HasResult()) {
		return pattern;
	}
	for (auto &edge_vertex : repeat.GetResult().Cast<RepeatParseResult>().GetChildren()) {
		auto &pair = edge_vertex.get().Cast<ListParseResult>();
		pattern->path_elements.push_back(TransformQuantifiedEdge(transformer, pair.GetChild(0), anonymous_counter));
		pattern->path_elements.push_back(
		    TransformElement(transformer, pair.GetChild(1), PGQMatchType::MATCH_VERTEX, anonymous_counter));
	}
	return pattern;
}

// Whether an edge of [path_elements], a sequence of vertex and edge patterns, has a COST.
bool HasEdgeCost(const vector<unique_ptr<PathReference>> &path_elements) {
	for (auto &path_reference : path_elements) {
		if (path_reference->path_reference_type == PGQPathReferenceType::SUBPATH &&
		    static_cast<SubPath &>(*path_reference).cost) {
			return true;
		}
	}
	return false;
}

// DuckPGQPathVariable? DuckPGQSearchPrefix? DuckPGQPathMode? DuckPGQPathSequence
unique_ptr<PathPattern> TransformPathPattern(PEGTransformer &transformer, ParseResult &parse_result,
                                             idx_t &anonymous_counter) {
	auto &list = parse_result.Cast<ListParseResult>();
	auto pattern = TransformPathSequence(transformer, list.GetChild(3), anonymous_counter);
	auto &prefix = list.Child<OptionalParseResult>(1);
	if (prefix.HasResult()) {
		auto &choice = DuckPGQGetChoice(prefix.GetResult());
		pattern->cheapest = choice.Name() == "DuckPGQAnyCheapest";
		pattern->shortest = !pattern->cheapest;
		pattern->all = choice.Name() == "DuckPGQAllShortest";
		if (choice.Name() == "DuckPGQTopKShortest") {
			auto k = TransformUnsignedInteger(transformer, choice.Cast<ListParseResult>().GetChild(1), "SHORTEST k");
			if (k <= 0) {
				throw ParserException("SHORTEST k requires a positive k");
			}
			auto max_k = NumericLimits<int32_t>::Maximum();
			if (k > max_k) {
				throw ParserException("SHORTEST k supports a k of at most %d, got %d", max_k, k);
			}
			pattern->topk = NumericCast<int32_t>(k);
		}
	}
	// A COST is what ANY CHEAPEST minimises, and has no meaning under another search prefix.
	auto has_cost = HasEdgeCost(pattern->path_elements);
	if (has_cost && !pattern->cheapest) {
		throw ParserException("COST on an edge pattern requires the search prefix ANY CHEAPEST");
	}
	if (!has_cost && pattern->cheapest) {
		throw ParserException("ANY CHEAPEST requires a COST on an edge pattern, as in -[e COST e.weight]->*");
	}
	auto &variable = list.Child<OptionalParseResult>(0);
	auto &mode = list.Child<OptionalParseResult>(2);
	if (!variable.HasResult() && !mode.HasResult()) {
		return pattern;
	}
	// A named or mode-restricted path wraps the whole sequence in one subpath.
	auto subpath = make_uniq<SubPath>(PGQPathReferenceType::SUBPATH);
	if (variable.HasResult()) {
		auto &variable_list = variable.GetResult().Cast<ListParseResult>();
		subpath->path_variable = transformer.Transform<Identifier>(variable_list.GetChild(0)).GetIdentifierName();
	}
	if (mode.HasResult()) {
		subpath->path_mode = PathModeFromText(DuckPGQLiteralText(mode.GetResult()));
	}
	subpath->path_list = std::move(pattern->path_elements);
	pattern->path_elements.clear();
	pattern->path_elements.push_back(std::move(subpath));
	return pattern;
}

void CollectVertexStars(PathReference &path_reference, vector<unique_ptr<ParsedExpression>> &columns) {
	if (path_reference.path_reference_type == PGQPathReferenceType::SUBPATH) {
		for (auto &child : static_cast<SubPath &>(path_reference).path_list) {
			CollectVertexStars(*child, columns);
		}
		return;
	}
	auto &element = static_cast<PathElement &>(path_reference);
	if (element.match_type == PGQMatchType::MATCH_VERTEX && !element.anonymous) {
		columns.push_back(make_uniq<StarExpression>(Identifier(element.variable_binding)));
	}
}

// DuckPGQGraphTableKeyword '(' QualifiedName 'MATCH' List(DuckPGQPathPattern) WhereClause? DuckPGQColumns? ')'
// TableAlias?
arena_ptr<TransformResultValue> TransformGraphTable(PEGTransformer &transformer, ParseResult &parse_result) {
	auto &list = parse_result.Cast<ListParseResult>();
	auto match = make_uniq<MatchExpression>();
	auto graph_name = transformer.Transform<QualifiedName>(list.GetChild(2));
	match->pg_name = graph_name.Name().GetIdentifierName();
	match->pg_catalog = graph_name.Catalog().GetIdentifierName();
	match->pg_schema = graph_name.Schema().GetIdentifierName();
	idx_t anonymous_counter = 0;
	for (auto &item : PEGTransformerFactory::ExtractParseResultsFromList(list.GetChild(4))) {
		match->path_patterns.push_back(TransformPathPattern(transformer, item.get(), anonymous_counter));
	}
	auto &where_clause = list.Child<OptionalParseResult>(5);
	if (where_clause.HasResult()) {
		match->where_clause = transformer.Transform<unique_ptr<ParsedExpression>>(where_clause.GetResult());
	}
	auto &columns = list.Child<OptionalParseResult>(6);
	if (columns.HasResult()) {
		auto &target_list =
		    PEGTransformerFactory::ExtractResultFromParens(columns.GetResult().Cast<ListParseResult>().GetChild(1));
		match->column_list = transformer.Transform<vector<unique_ptr<ParsedExpression>>>(target_list);
	} else {
		// Without COLUMNS, expose every column of every vertex binding in the pattern.
		for (auto &path_pattern : match->path_patterns) {
			for (auto &path_reference : path_pattern->path_elements) {
				CollectVertexStars(*path_reference, match->column_list);
			}
		}
	}

	auto result = make_uniq<TableFunctionRef>();
	auto &alias = list.Child<OptionalParseResult>(8);
	if (alias.HasResult()) {
		auto table_alias = transformer.Transform<TableAlias>(alias.GetResult());
		match->alias = table_alias.name.GetIdentifierName();
		result->alias = table_alias.name;
		result->column_name_alias = std::move(table_alias.column_name_alias);
	}
	// The pattern travels in bind_info rather than as an argument, so DuckDB never tries to bind it as a scalar.
	result->function =
	    make_uniq<FunctionExpression>(Identifier("duckpgq_match"), vector<unique_ptr<ParsedExpression>>());
	result->bind_info = make_shared_ptr<DuckPGQMatchInfo>(std::move(match));
	unique_ptr<TableRef> table_ref = std::move(result);
	return transformer.MakeResult<unique_ptr<TableRef>>(std::move(table_ref));
}

arena_ptr<TransformProcess> StartGraphTableTransform(PEGTransformer &transformer, ParseResult &parse_result) {
	return transformer.MakeProcess<FinalizeTransformProcess>(transformer, parse_result, TransformGraphTable);
}

// Identifier 'IS' 'NOT'? DuckPGQElementTest: a call of the PGQElementPredicate function of the test, negated by NOT.
// The call is named after the predicate as written, which is the name of a COLUMNS entry without AS.
arena_ptr<TransformResultValue> TransformElementPredicate(PEGTransformer &transformer, ParseResult &parse_result) {
	auto &list = parse_result.Cast<ListParseResult>();
	auto variable = transformer.Transform<Identifier>(list.GetChild(0));
	auto negated = list.Child<OptionalParseResult>(2).HasResult();
	auto written = variable.GetIdentifierName() + (negated ? " IS NOT " : " IS ");
	vector<unique_ptr<ParsedExpression>> arguments;
	arguments.push_back(make_uniq<ColumnRefExpression>(variable));
	auto &test = DuckPGQGetChoice(list.GetChild(3));
	string function_name;
	if (test.Name() == "DuckPGQDirectedTest") {
		function_name = PGQElementPredicate::IS_DIRECTED;
		written += "DIRECTED";
	} else if (test.Name() == "DuckPGQLabeledTest") {
		// 'LABELED' ColId DuckPGQLabelAlternative*: the labels become string arguments.
		function_name = PGQElementPredicate::IS_LABELED;
		auto &labeled = test.Cast<ListParseResult>();
		vector<string> labels {transformer.Transform<Identifier>(labeled.GetChild(1)).GetIdentifierName()};
		auto &alternatives = labeled.Child<OptionalParseResult>(2);
		if (alternatives.HasResult()) {
			for (auto &alternative : alternatives.GetResult().Cast<RepeatParseResult>().GetChildren()) {
				auto &alternative_list = alternative.get().Cast<ListParseResult>();
				labels.push_back(transformer.Transform<Identifier>(alternative_list.GetChild(1)).GetIdentifierName());
			}
		}
		for (auto &label : labels) {
			arguments.push_back(ConstantExpression::FromValue(Value(label)));
		}
		written += "LABELED " + StringUtil::Join(labels, "|");
	} else {
		// DuckPGQEndpointKind 'OF' Identifier
		auto &endpoint = test.Cast<ListParseResult>();
		auto kind = DuckPGQLiteralText(endpoint.GetChild(0));
		function_name = kind == "SOURCE" ? PGQElementPredicate::IS_SOURCE_OF : PGQElementPredicate::IS_DESTINATION_OF;
		auto edge = transformer.Transform<Identifier>(endpoint.GetChild(2));
		arguments.push_back(make_uniq<ColumnRefExpression>(edge));
		written += kind + " OF " + edge.GetIdentifierName();
	}
	unique_ptr<ParsedExpression> result =
	    make_uniq<FunctionExpression>(Identifier(function_name), std::move(arguments));
	if (negated) {
		result = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_NOT, std::move(result));
	}
	result->SetAlias(Identifier(written));
	return transformer.MakeResult<unique_ptr<ParsedExpression>>(std::move(result));
}

arena_ptr<TransformProcess> StartElementPredicateTransform(PEGTransformer &transformer, ParseResult &parse_result) {
	return transformer.MakeProcess<FinalizeTransformProcess>(transformer, parse_result, TransformElementPredicate);
}

} // namespace

void DuckPGQAddGraphTableGrammar(vector<GrammarChange> &changes) {
	for (auto rule : DUCKPGQ_GRAPH_TABLE_RULES) {
		changes.push_back(GrammarChange::AddRule(rule));
	}
	changes.push_back(GrammarChange::SetTransformProcess("DuckPGQGraphTable", StartGraphTableTransform));
	// Tried before the native table references, so GRAPH_TABLE(...) is not read as a table-function call.
	changes.push_back(GrammarChange::PrependChoice("InnerTableRef", "DuckPGQGraphTable"));
	changes.push_back(GrammarChange::SetTransformProcess("DuckPGQElementPredicate", StartElementPredicateTransform));
	// Tried before the native expressions, so that x IS ... is not read as the column x followed by IS NULL and alike.
	changes.push_back(GrammarChange::PrependChoice("SingleExpression", "DuckPGQElementPredicate"));
}

} // namespace duckdb
