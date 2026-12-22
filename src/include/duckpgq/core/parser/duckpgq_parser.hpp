#pragma once
#include "duckpgq/common.hpp"

#include <duckpgq_state.hpp>

namespace duckdb {

struct CorePGQParser {
	//! The name of the grammar extension, as listed in active_grammar_extensions
	static constexpr const char *GRAMMAR_NAME = "duckpgq";

	static void Register(ExtensionLoader &loader) {
		RegisterPGQParserExtension(loader);
		RegisterPGQGrammarExtension(loader);
	}

private:
	static void RegisterPGQParserExtension(ExtensionLoader &loader);
	static void RegisterPGQGrammarExtension(ExtensionLoader &loader);
};

struct DuckPGQParserExtensionInfo : ParserExtensionInfo {
	DuckPGQParserExtensionInfo() : ParserExtensionInfo() {};
	~DuckPGQParserExtensionInfo() override = default;
};

ParserExtensionPlanResult duckpgq_plan(ParserExtensionInfo *info, ClientContext &,
                                       unique_ptr<ParserExtensionParseData>);

struct DuckPGQParserExtension : ParserExtension {
	DuckPGQParserExtension() : ParserExtension() {
		plan_function = duckpgq_plan;
		parser_info = make_shared_ptr<DuckPGQParserExtensionInfo>();
	}
};

struct DuckPGQParseData : ParserExtensionParseData {
	unique_ptr<SQLStatement> statement;

	unique_ptr<ParserExtensionParseData> Copy() const override {
		return make_uniq_base<ParserExtensionParseData, DuckPGQParseData>(statement->Copy());
	}

	//! The statement as text that parses to the same statement
	string ToString() const override;

	explicit DuckPGQParseData(unique_ptr<SQLStatement> statement) : statement(std::move(statement)) {
	}
};

} // namespace duckdb
