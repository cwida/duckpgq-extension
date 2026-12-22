//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_clause_text.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/tableref/matchref.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {

//! The pattern of a call duckpgq_match('<GRAPH_TABLE clause>'), the form a GRAPH_TABLE reference is stored in
//! (GraphTableRef::Serialize): a view in a database file, a serialized statement. The text is parsed with the
//! duckpgq grammar whether or not the connection has activated it. Without an argument the call is rejected, as
//! duckpgq_match() is what GRAPH_TABLE itself calls, with the pattern in bind_info.
unique_ptr<MatchExpression> PGQParseClauseText(ClientContext &context, TableFunctionBindInput &bind_input);

} // namespace duckdb
