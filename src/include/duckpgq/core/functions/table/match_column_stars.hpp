//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_column_stars.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/property_graph_table.hpp"
#include "duckpgq/parser/tableref/matchref.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

namespace duckdb {

//! Expands the stars of the COLUMNS clause of match into a reference to every property: v.* into the properties of
//! v, the unqualified * into those of every element variable. Anonymous elements and edge variables that are not
//! bound to an edge row contribute no columns to the unqualified star. element_tables maps each element variable to
//! its element table. A star over elements that export no properties adds no columns; a COLUMNS clause that its stars
//! leave empty is a BinderException.
void PGQExpandColumnStars(MatchExpression &match,
                          const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables);

} // namespace duckdb
