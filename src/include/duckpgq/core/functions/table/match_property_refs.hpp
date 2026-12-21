//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_property_refs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/property_graph_table.hpp"
#include "duckpgq/parser/tableref/matchref.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/parser/parsed_expression.hpp"

namespace duckdb {

//! Rewrites <element variable>.<field> written as a struct extract into a column reference of the element.
void PGQNormalizeGraphElementRefs(unique_ptr<ParsedExpression> &expression,
                                  const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map);

//! Throws a BinderException for a property reference of ref that names no property of its element's table.
void PGQCheckPropertyRefs(const MatchExpression &ref,
                          const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map);

//! Rewrites every property reference of ref into a reference to the column the property exposes.
void PGQResolvePropertyRefs(MatchExpression &ref,
                            const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map);

} // namespace duckdb
