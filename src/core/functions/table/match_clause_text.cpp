#include "duckpgq/core/functions/table/match_clause_text.hpp"

#include "duckpgq/core/parser/duckpgq_parser.hpp"
#include "duckpgq/parser/tableref/graph_table_ref.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/planner/binder.hpp"

namespace duckdb {

namespace {

constexpr const char *SELECT_FROM = "SELECT * FROM ";

// A parser that reads SQL/PGQ on any connection: a stored view is also read by connections that never activated the
// grammar. Otherwise it has DuckDB's built-in settings, under which a printed clause parses to what printed it:
// identifiers keep their case, since the text holds them as they were folded when the clause was first parsed.
Parser ClauseParser(ClientContext &context) {
	auto grammar_extensions = ClientConfig::GetConfig(context).active_grammar_extensions;
	bool active = false;
	for (auto &name : grammar_extensions) {
		active = active || StringUtil::CIEquals(name, CorePGQParser::GRAMMAR_NAME);
	}
	if (!active) {
		grammar_extensions.emplace_back(CorePGQParser::GRAMMAR_NAME);
	}
	auto options = ParserOptions::Builtin();
	options.compiled_grammar = CompiledGrammar::Create(context, grammar_extensions);
	return Parser(options);
}

// The statement SELECT * FROM <text>, with a syntax error reported as a wrong argument
unique_ptr<SQLStatement> ParseSelectFromClause(ClientContext &context, const string &text) {
	auto parser = ClauseParser(context);
	try {
		parser.ParseQuery(SELECT_FROM + text);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() != ExceptionType::PARSER) {
			throw;
		}
		throw InvalidInputException("duckpgq_match: the argument is not a GRAPH_TABLE clause: %s", error.RawMessage());
	}
	if (parser.statements.size() != 1) {
		throw InvalidInputException("duckpgq_match takes one GRAPH_TABLE clause, not %llu statements",
		                            parser.statements.size());
	}
	return std::move(parser.statements[0]);
}

// The clause of SELECT * FROM <clause>; null when the statement is anything else or has anything more, which shows
// in what it prints: an alias, a sample, a join, a WHERE clause
optional_ptr<GraphTableRef> BareClause(SQLStatement &statement) {
	if (statement.type != StatementType::SELECT_STATEMENT) {
		return nullptr;
	}
	auto &node = *statement.Cast<SelectStatement>().node;
	if (node.type != QueryNodeType::SELECT_NODE) {
		return nullptr;
	}
	auto clause = dynamic_cast<GraphTableRef *>(node.Cast<SelectNode>().from_table.get());
	if (!clause || statement.ToString() != SELECT_FROM + clause->Match().ToString()) {
		return nullptr;
	}
	return clause;
}

// A parameter that occurs in the text alone is no parameter of the statement and never gets a value
void CheckParameters(const SQLStatement &statement, TableFunctionBindInput &bind_input) {
	for (auto &entry : statement.named_param_map) {
		if (!bind_input.binder || !bind_input.binder->StatementHasParameter(entry.first)) {
			throw BinderException("duckpgq_match: parameter $%s occurs only inside the text of the GRAPH_TABLE clause, "
			                      "where it cannot get a value",
			                      entry.first.GetIdentifierName());
		}
	}
}

} // namespace

unique_ptr<MatchExpression> PGQParseClauseText(ClientContext &context, TableFunctionBindInput &bind_input) {
	if (bind_input.inputs.empty()) {
		throw BinderException("duckpgq_match can only be used through GRAPH_TABLE");
	}
	auto &argument = bind_input.inputs[0];
	if (argument.IsNull()) {
		throw InvalidInputException("duckpgq_match: the text of the GRAPH_TABLE clause is NULL");
	}
	auto text = StringValue::Get(argument);
	auto statement = ParseSelectFromClause(context, text);
	auto clause = BareClause(*statement);
	if (!clause) {
		throw InvalidInputException(
		    "duckpgq_match takes one GRAPH_TABLE clause and nothing else (an alias goes after the call), not: %s",
		    text);
	}
	CheckParameters(*statement, bind_input);
	return unique_ptr_cast<ParsedExpression, MatchExpression>(clause->Match().Copy());
}

} // namespace duckdb
