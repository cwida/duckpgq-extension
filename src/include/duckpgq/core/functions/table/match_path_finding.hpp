//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_path_finding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/core/functions/table/match.hpp"

namespace duckdb {

//! Throws unless every column [expression] references is a column of the quantified edge [edge_binding] (or
//! unqualified); [clause] names the expression in the error ("WHERE clause", "COST").
void PGQCheckQuantifiedEdgeRefs(ParsedExpression &expression, const string &edge_binding, const string &clause);

} // namespace duckdb
