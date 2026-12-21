//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_edge_joins.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/core/functions/table/match.hpp"

namespace duckdb {

//! Whether the source and the destination of edge_table are the same vertex table.
bool IsSameGraphVertexReference(const PropertyGraphTable &edge_table);

//! The condition vertex_alias.vertex_keys[i] = edge_alias.edge_keys[i] for every i, joined with AND.
unique_ptr<ParsedExpression> CreateMatchJoinExpression(vector<Identifier> vertex_keys, vector<Identifier> edge_keys,
                                                       const string &vertex_alias, const string &edge_alias);

} // namespace duckdb
