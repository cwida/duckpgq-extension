//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_repeated_vertex.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/path_pattern.hpp"

namespace duckdb {

//! A quantified edge whose endpoints are one vertex variable, (a)-[e]->{1,5}(a), is searched between two vertex rows
//! that must be the same row. Gives the vertex pattern after every such edge a generated variable and the WHERE that
//! its rowid is the rowid of the variable it repeats, so that the path finding sees two endpoints, as it does for
//! (a)-[e]->{1,5}(b) WHERE b.rowid = a.rowid. Runs after the labels are resolved, so the generated variable has the
//! label of the one it repeats, and leaves the variables that COLUMNS and WHERE reference unchanged.
void PGQSeparateRepeatedPathEndpoints(vector<unique_ptr<PathPattern>> &path_patterns);

} // namespace duckdb
