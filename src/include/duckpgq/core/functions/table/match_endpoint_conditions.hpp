//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_endpoint_conditions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/parsed_data/create_property_graph_info.hpp"
#include "duckpgq/parser/tableref/matchref.hpp"

namespace duckdb {

class ClientContext;

//! Moves the conditions of the graph pattern WHERE of ref that only need the endpoints of a searched edge, the vertex
//! variables prev_binding and next_binding, to conditions, the WHERE of the shortest-path CTE of that edge. The CTE
//! then searches from and to the vertices that satisfy them, as with a WHERE inside the vertex patterns. A condition
//! stays in ref when it needs another variable, when it could mean something else in the scope of the CTE, or when it
//! calls a volatile function.
void PGQTakeEndpointConditions(ClientContext &context, MatchExpression &ref, const CreatePropertyGraphInfo &pg_table,
                               const string &prev_binding, const string &edge_binding, const string &next_binding,
                               vector<unique_ptr<ParsedExpression>> &conditions);

} // namespace duckdb
