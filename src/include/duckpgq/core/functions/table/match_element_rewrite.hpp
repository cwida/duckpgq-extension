//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_element_rewrite.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/property_graph_table.hpp"
#include "duckpgq/parser/tableref/matchref.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

namespace duckdb {

//! A call of a path function (path_length, vertices, edges, element_id or path_cost) whose one argument is a path
//! variable.
struct PGQPathFunctionCall {
	//! The function name in lower case; empty when the expression is no such call.
	string function_name;
	//! The path variable as written in the call.
	string path_variable;
};

//! Recognises a call of a path function on one of [path_variables]. The rewrite pass rejects such a call outside the
//! COLUMNS clause and CheckNamedSubpath translates it inside, so both use this one definition.
PGQPathFunctionCall PGQGetPathFunctionCall(const ParsedExpression &expression,
                                           const case_insensitive_set_t &path_variables);

//! Rewrites ELEMENT_ID(<element variable>), MATCHNUM() and bare element variables in every expression of match: the
//! element WHERE clauses, the WHERE of quantified subpaths, the COLUMNS clause and the graph pattern WHERE. A function
//! of a path variable (path_length, vertices, edges, element_id) is rejected outside the COLUMNS clause.
//! element_tables maps each element variable to its element table; MATCHNUM() becomes matchnum_sql. Runs after the
//! property references are resolved and before the path translation consumes the element WHERE clauses.
void PGQRewriteMatchFunctions(ClientContext &context, MatchExpression &match,
                              const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables,
                              const string &matchnum_sql);

} // namespace duckdb
