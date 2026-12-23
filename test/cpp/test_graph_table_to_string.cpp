// The text form of GRAPH_TABLE: every GRAPH_TABLE clause in test/sql is parsed, printed and parsed again, and the
// two parse trees are compared. Nothing is bound, so clauses that the binder rejects are covered as well, which
// sqllogictest cannot do: there the text of a clause is only visible through a view, and a view binds.

#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/statement/select_statement.hpp"

#include <fstream>

using namespace duckdb;

namespace {

// The SQL of the statement and query blocks of a sqllogictest file.
vector<string> ReadTestStatements(const string &path) {
	vector<string> result;
	std::ifstream file(path);
	string line;
	string sql;
	bool in_block = false;
	while (std::getline(file, line)) {
		if (!in_block) {
			in_block = StringUtil::StartsWith(line, "statement ") || StringUtil::StartsWith(line, "query ");
			continue;
		}
		if (line.empty() || line == "----") {
			result.push_back(std::move(sql));
			sql.clear();
			in_block = false;
			continue;
		}
		sql += line + "\n";
	}
	if (in_block) {
		result.push_back(std::move(sql));
	}
	return result;
}

// The GRAPH_TABLE (...) clauses in [sql], each up to the parenthesis that closes it.
vector<string> GraphTableClauses(const string &sql) {
	vector<string> result;
	auto upper = StringUtil::Upper(sql);
	idx_t position = 0;
	while (true) {
		auto start = upper.find("GRAPH_TABLE", position);
		auto end = start == string::npos ? string::npos : sql.find('(', start);
		idx_t depth = 0;
		char quote = '\0';
		for (; end < sql.size(); end++) {
			auto character = sql[end];
			if (quote != '\0') {
				quote = character == quote ? '\0' : quote;
			} else if (character == '\'' || character == '"') {
				quote = character;
			} else if (character == '(') {
				depth++;
			} else if (character == ')' && --depth == 0) {
				break;
			}
		}
		if (end >= sql.size()) {
			return result;
		}
		result.push_back(sql.substr(start, end - start + 1));
		position = end + 1;
	}
}

// Parses [sql] without running it; empty when it does not parse, as the syntax errors under test and the clauses
// with a loop variable do not.
vector<unique_ptr<SQLStatement>> TryParse(Connection &con, const string &sql) {
	try {
		return con.ExtractStatements(sql);
	} catch (std::exception &) {
		return {};
	}
}

} // namespace

TEST_CASE("GRAPH_TABLE prints as text that parses to the same clause", "[to_string]") {
	DBConfig config;
	config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE(!con.Query("LOAD '" DUCKPGQ_LOADABLE_EXTENSION "'")->HasError());
	REQUIRE(!con.Query("SET active_grammar_extensions = ['duckpgq']")->HasError());

	idx_t checked = 0;
	auto file_system = FileSystem::CreateLocal();
	for (auto &file : file_system->Glob(DUCKPGQ_TEST_SQL_DIRECTORY "/**/*.test*")) {
		for (auto &sql : ReadTestStatements(file.path)) {
			for (auto &clause : GraphTableClauses(sql)) {
				auto statements = TryParse(con, "SELECT * FROM " + clause);
				// DuckDB prints a VALUES list as a subquery over it, one level deeper each time it is printed.
				if (statements.size() != 1 || StringUtil::Contains(StringUtil::Upper(clause), "VALUES")) {
					continue;
				}
				INFO(file.path);
				INFO(clause);
				auto text = statements[0]->ToString();
				INFO(text);
				auto reparsed = TryParse(con, text);
				REQUIRE(reparsed.size() == 1);
				REQUIRE(reparsed[0]->ToString() == text);
				REQUIRE(statements[0]->Cast<SelectStatement>().Equals(*reparsed[0]));
				checked++;
			}
		}
	}
	// test/sql has about a thousand of them; a count far below means the files were not found or not read.
	REQUIRE(checked > 500);
}
