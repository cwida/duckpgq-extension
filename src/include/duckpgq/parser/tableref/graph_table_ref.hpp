#pragma once

#include "duckdb/function/table_function.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckpgq/parser/tableref/matchref.hpp"

namespace duckdb {

//! Carries a parsed GRAPH_TABLE clause from the grammar transform to the duckpgq_match bind-replace through
//! TableFunctionRef::bind_info. The pattern therefore never has to be bound as a scalar function argument, and it
//! survives statement copies made for prepared statements and rebinds.
struct DuckPGQMatchInfo : TableFunctionInfo {
	explicit DuckPGQMatchInfo(unique_ptr<MatchExpression> match_p) : match(std::move(match_p)) {
	}

	unique_ptr<MatchExpression> match;
};

//! The table reference of GRAPH_TABLE (...): a call of duckpgq_match() with the pattern in bind_info. It prints as
//! the GRAPH_TABLE clause, so that the SQL of a view or a macro over it can be parsed again, and it compares by
//! pattern. It is stored as the call duckpgq_match('<the clause as text>'), which DuckDB reads back as a plain
//! TableFunctionRef and the bind parses (match_clause_text.hpp).
class GraphTableRef : public TableFunctionRef {
public:
	//! The table function the reference calls
	static constexpr const char *FUNCTION_NAME = "duckpgq_match";

public:
	explicit GraphTableRef(unique_ptr<MatchExpression> match);

	//! The parsed GRAPH_TABLE clause
	const MatchExpression &Match() const;

public:
	string ToString() const override;

	bool Equals(const TableRef &other_p) const override;

	unique_ptr<TableRef> Copy() override;

	void Serialize(Serializer &serializer) const override;

private:
	GraphTableRef();
};

} // namespace duckdb
