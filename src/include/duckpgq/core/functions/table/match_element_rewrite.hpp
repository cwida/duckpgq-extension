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

//! Rewrites ELEMENT_ID(<element variable>), MATCHNUM() and bare element variables in every expression of match: the
//! element WHERE clauses, the WHERE of quantified subpaths, the COLUMNS clause and the graph pattern WHERE.
//! element_tables maps each element variable to its element table; MATCHNUM() becomes matchnum_sql. Runs after the
//! property references are resolved and before the path translation consumes the element WHERE clauses.
void PGQRewriteMatchFunctions(ClientContext &context, MatchExpression &match,
                              const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables,
                              const string &matchnum_sql);

} // namespace duckdb
