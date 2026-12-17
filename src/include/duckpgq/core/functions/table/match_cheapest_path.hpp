//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_cheapest_path.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/path_pattern.hpp"
#include "duckpgq/parser/property_graph_table.hpp"

namespace duckdb {

//! The name under which COLUMNS reads the total COST of an ANY CHEAPEST path: path_cost(p).
constexpr const char *PGQ_PATH_COST_FUNCTION = "path_cost";

//! The weights of the CSR of a quantified edge with a COST.
struct PGQEdgeCost {
	//! The COST as SQL over the edge variable, cast to BIGINT or DOUBLE
	string weight_sql;
	//! The condition, as SQL over the edge variable, that the edges of the CSR satisfy: a COST that is not NULL
	string filter_sql;
	//! Whether the COST is an integer (BIGINT path costs) rather than another number (DOUBLE)
	bool integer_weights = false;
};

//! Throws a NotImplementedException unless the ANY CHEAPEST [path_pattern] is one the translation supports: a single
//! directed edge quantified with * between two vertex patterns, the edge carrying the COST.
void PGQCheckCheapestPathPattern(const PathPattern &path_pattern);

//! Whether [path_list], the elements of a named path, is an ANY CHEAPEST path: its edge has a COST.
bool PGQIsCheapestPath(const vector<unique_ptr<PathReference>> &path_list);

//! Binds the COST [cost] of the quantified edge [edge_binding] of [edge_table]: it may only reference the properties of
//! that edge and must be a number.
PGQEdgeCost PGQBindEdgeCost(ClientContext &context, const PropertyGraphTable &edge_table, const string &edge_binding,
                            ParsedExpression &cost);

} // namespace duckdb
