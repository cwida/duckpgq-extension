//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_element_predicates.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/table/match_element_rewrite.hpp"
#include "duckpgq/parser/parsed_data/create_property_graph_info.hpp"
#include "duckpgq/parser/property_graph_table.hpp"

namespace duckdb {

//! Whether expression is a call PROPERTY_EXISTS(x, name).
bool PGQIsPropertyExists(const ParsedExpression &expression);

//! Replaces a predicate on element variables (SQL/PGQ 8.2 to 8.4 and 8.8: IS DIRECTED, IS LABELED, IS SOURCE OF,
//! IS DESTINATION OF, PROPERTY_EXISTS) by a condition over the tables its variables are bound to. Returns false when
//! expression is no such predicate. Throws a BinderException for an operand that is not an element variable of the
//! right kind, or that is bound to a list of edges.
bool PGQRewriteElementPredicate(unique_ptr<ParsedExpression> &expression, const PGQElementScope &scope);

} // namespace duckdb
