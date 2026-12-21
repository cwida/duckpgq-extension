//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_optional_segment.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/core/functions/table/match.hpp"

namespace duckdb {

//! Whether path_list holds an edge quantified with `?`, at any depth.
bool PGQHasOptionalEdge(const vector<unique_ptr<PathReference>> &path_list);

//! LEFT JOINs the edge and vertex of segment onto from_clause.
void PGQAppendOptionalSegment(OptionalMatchSegment &segment, unique_ptr<TableRef> &from_clause);

} // namespace duckdb
