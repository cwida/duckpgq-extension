//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_element_labels.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/path_pattern.hpp"
#include "duckpgq/parser/property_graph_table.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include <duckpgq/parser/parsed_data/create_property_graph_info.hpp>

namespace duckdb {

//! The element patterns of path_list in the order they are written, those of subpaths included.
void PGQFlattenPathElements(vector<unique_ptr<PathReference>> &path_list, vector<PathElement *> &elements);

//! The element table of every element variable of the MATCH. all_labels_known is false when a label names no table of
//! the graph, which the path translation reports.
case_insensitive_map_t<shared_ptr<PropertyGraphTable>> PGQElementTables(vector<unique_ptr<PathPattern>> &path_patterns,
                                                                        const CreatePropertyGraphInfo &pg_table,
                                                                        bool &all_labels_known);

//! The edge pattern of a subpath that holds one edge pattern only, as a quantified edge does; null otherwise.
optional_ptr<PathElement> PGQQuantifiedEdge(SubPath &subpath);

//! The vertex pattern at path_list[idx], which may be wrapped in a subpath with its WHERE; null when it is not a single
//! vertex pattern.
optional_ptr<PathElement> PGQVertexPattern(vector<unique_ptr<PathReference>> &path_list, idx_t idx);

//! Whether table is the vertex table reference, which may be empty.
bool PGQSameVertexTable(const shared_ptr<PropertyGraphTable> &reference, const shared_ptr<PropertyGraphTable> &table);

//! The rows of table that have the sublabel label, as SQL over the element variable variable: a check of the label's
//! bit in the discriminator column. Empty when label is not a sublabel of table.
string PGQSublabelCondition(const PropertyGraphTable &table, const string &label, const string &variable);

//! A named element whose variable is a registered label keeps the historical DuckPGQ reading (a) == (a:a).
bool PGQVariableIsLabel(const PathElement &element, const CreatePropertyGraphInfo &pg_table);

//! Whether edge_table connects prev_table and next_table in the direction of the edge pattern; <-[]->, which is
//! matched as an edge in each direction, needs both.
bool PGQEdgeTableConnects(const PropertyGraphTable &edge_table, PGQMatchType direction,
                          const shared_ptr<PropertyGraphTable> &prev_table,
                          const shared_ptr<PropertyGraphTable> &next_table);

//! Whether some edge table that the edge pattern can bind to connects the tables of its labelled endpoint vertices.
//! True when a label is unknown, which the translation reports.
bool PGQEdgeConnects(const PathElement &edge, const PathElement &prev_vertex, const PathElement &next_vertex,
                     const CreatePropertyGraphInfo &pg_table);

//! Whether the labels of two vertex patterns name the same vertex table, so that both can bind to one row. True when a
//! label is unknown, which the translation reports.
bool PGQVerticesShareTable(const PathElement &prev_vertex, const PathElement &next_vertex,
                           const CreatePropertyGraphInfo &pg_table);

//! Give every element pattern of the MATCH without a label the label of the one table it can bind to, or throw a
//! BinderException when there is no such table or more than one.
void PGQResolveElementLabels(vector<unique_ptr<PathPattern>> &path_patterns, CreatePropertyGraphInfo &pg_table);

//! Give the vertex patterns of one branch of a label disjunction their labels, as PGQResolveElementLabels does. Returns
//! false when no vertex table fits the labelled edges next to some vertex, so that the branch matches no rows; the
//! patterns may then have been given some labels. Throws when a vertex is ambiguous.
bool PGQTryResolveVertexLabels(vector<unique_ptr<PathPattern>> &path_patterns, CreatePropertyGraphInfo &pg_table);

//! Adds the sublabel filter of every edge pattern with a WHERE or a quantifier other than `?` to the WHERE of its
//! subpath; the path translation applies the sublabels of the other elements with CheckInheritance.
void PGQApplyEdgeSublabelFilters(vector<unique_ptr<PathReference>> &path_list, CreatePropertyGraphInfo &pg_table);

} // namespace duckdb
