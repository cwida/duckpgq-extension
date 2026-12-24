//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_path_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/parser/parsed_expression.hpp"

#include <functional>

namespace duckdb {

//! Builds the translation of a call of the path function named by its argument (in lower case).
using PGQPathFunctionTranslator = std::function<unique_ptr<ParsedExpression>(const string &function_name)>;

//! Replaces every call of a path function on [path_variables] in [expression], nested calls included, by what
//! [translate] builds for it. Returns whether a call was replaced.
bool PGQReplacePathFunctions(unique_ptr<ParsedExpression> &expression, const case_insensitive_set_t &path_variables,
                             const PGQPathFunctionTranslator &translate);

//! The translation of path_length, vertices or edges of a path, given [path] as the list of the path's rowids: vertex,
//! edge, vertex and so on. element_id of a path is that list itself. With [vertex_key_values] the vertices of
//! vertices and element_id are keys instead of rowids, see PGQMatchFunction::PathVertexKeyValues.
unique_ptr<ParsedExpression> PGQPathFunctionExpression(const string &function_name, unique_ptr<ParsedExpression> path,
                                                       const vector<string> &vertex_key_values);

} // namespace duckdb
