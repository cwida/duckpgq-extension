//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_label_disjunctions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/path_reference.hpp"
#include "duckpgq/parser/tableref/matchref.hpp"
#include "duckpgq/parser/parsed_data/create_property_graph_info.hpp"

namespace duckdb {

//! Throws a NotImplementedException for a label disjunction on a quantified edge, or on an edge quantified with `?`
//! and the vertex after it.
void PGQCheckDisjunctionPositions(vector<unique_ptr<PathReference>> &path_list);

//! Splits ref into one branch per combination of the element tables its label disjunctions name; returns no branches
//! when every element binds to one table, and then updates ref in place.
vector<unique_ptr<MatchExpression>> PGQExpandLabelDisjunctions(MatchExpression &ref, CreatePropertyGraphInfo &pg_table);

} // namespace duckdb
