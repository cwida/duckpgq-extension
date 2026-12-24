//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include <duckdb/parser/parsed_data/create_pragma_function_info.hpp>

#include "duckdb/function/table_function.hpp"
#include <duckpgq/parser/parsed_data/create_property_graph_info.hpp>
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/path_pattern.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckpgq/parser/property_graph_table.hpp"

#include <duckpgq/parser/tableref/graph_table_ref.hpp>

#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

namespace duckdb {

class ClientContext;
class DuckPGQState;
class PGQPathRowids;

//! The most branches a MATCH is translated into, after all its expansions (label disjunctions, {0,1} edges).
constexpr idx_t PGQ_MAX_MATCH_BRANCHES = 1024;

//! One join between a vertex variable and an edge variable:
//! vertex.vertex_keys[i] = edge_alias.edge_keys[i] for every i.
struct VertexEdgeKeyReference {
	//! Alias of the edge relation in the FROM clause: the edge table itself, or the UNION ALL subquery that an
	//! undirected edge is rewritten into.
	string edge_alias;
	shared_ptr<PropertyGraphTable> edge_table;
	//! The vertex table this end of the edge is declared to reference; the pattern's vertex must be that table
	shared_ptr<PropertyGraphTable> referenced_vertex_table;
	//! Columns of edge_alias that reference the vertex key; for an undirected edge, the oriented key columns of its
	//! UNION ALL subquery, which are not columns of edge_table
	vector<Identifier> edge_keys;
	//! The vertex key columns, aligned with edge_keys
	vector<Identifier> vertex_keys;
	//! The column tuples of edge_table that feed edge_keys, each aligned with it. A directed edge has one (edge_keys
	//! itself); the UNION ALL of an undirected edge has two, its own key and the partner columns of the other key, so
	//! constraints must hold for both.
	vector<vector<Identifier>> backing_keys;
};

//! Everything the translation knows about the joins of one vertex variable
struct VertexJoinInfo {
	vector<VertexEdgeKeyReference> edge_references;
	//! The translation needs the vertex table for more than its key (path-finding endpoint); never eliminate it.
	bool required = false;
};

//! Vertex alias -> incident edge keys, filled while the path patterns are translated. The join conditions are
//! emitted from this map afterwards, so that vertices that are only joined for their key can be left out.
struct VertexJoinMap {
	case_insensitive_map_t<VertexJoinInfo> entries;
	//! Vertex aliases in the order they were first joined, for deterministic output
	vector<string> order;

	void AddReference(const string &vertex_alias, VertexEdgeKeyReference reference);
	void MarkRequired(const string &vertex_alias);

private:
	VertexJoinInfo &GetOrCreate(const string &vertex_alias);
};

//! A CSR built for the quantified edges of one MATCH.
struct PathFindingCSR {
	shared_ptr<PropertyGraphTable> edge_table;
	bool directed;
	//! The WHERE of the quantified edge as SQL, empty without one; the CSR holds only the edges that satisfy it
	string edge_filter;
	//! Id passed to create_csr_* and iterativelength/shortestpath
	int32_t csr_id;
	//! CTE that builds the CSR (cte1, cte2, ...)
	string cte_name;
	//! Alias of the count subquery over cte_name that forces the CSR to be built first (__x, __x1, ...)
	string count_alias;
	//! Whether the count subquery has been cross-joined into the main query yet
	bool joined_in_main_query = false;
	//! The weight of every edge as SQL, the COST of an ANY CHEAPEST edge; empty for an unweighted CSR
	string weight_sql;
	//! Whether the weights are integers (BIGINT) rather than floating-point numbers (DOUBLE)
	bool integer_weights = false;
};

//! The CSRs of one MATCH. Quantified edges over the same edge table and direction, with the same WHERE, share a CSR;
//! every other quantified edge gets its own CSR id, CTE and count helper alias.
struct PathFindingCSRs {
	PathFindingCSRs(ClientContext &context_p, DuckPGQState &state_p) : context(context_p), state(state_p) {
	}
	//! Binds the COST of a quantified edge, see PGQBindEdgeCost
	ClientContext &context;
	//! Hands out the CSR ids. They live in the connection state, so two GRAPH_TABLEs of one query (UNION, a CTE
	//! referenced twice) must not use the same id.
	DuckPGQState &state;
	vector<PathFindingCSR> csrs;
	//! Edge variable of a quantified edge in a named path -> CTE that computes its shortest path
	case_insensitive_map_t<string> shortest_path_ctes;
};

//! An edge quantified with `?` and the vertex after it. The pair is LEFT JOINed onto the rest of the match, so a row
//! without such an edge is kept with NULL for the edge and vertex variables.
struct OptionalMatchSegment {
	//! The vertex before the optional edge, which belongs to the mandatory part of the match
	Identifier prev_binding;
	//! The segment's edge table (twice for <-[e]->) and vertex table
	case_insensitive_map_t<shared_ptr<PropertyGraphTable>> alias_map;
	//! The UNION ALL subquery of an undirected edge
	unique_ptr<TableRef> from_clause;
	VertexJoinMap vertex_joins;
	//! Element-local WHERE and sublabel conditions of the segment; they go into the LEFT JOIN condition
	vector<unique_ptr<ParsedExpression>> conditions;
};

struct OptionalMatches {
	vector<OptionalMatchSegment> segments;
	//! Element variable -> how often it occurs in the MATCH
	case_insensitive_map_t<idx_t> binding_counts;
};

//! One quantified edge that the path-finding operator searches instead of the CSR functions of the SQL translation.
struct PathFindingOperatorResult {
	unique_ptr<ParsedExpression> source_expression;
	unique_ptr<ParsedExpression> destination_expression;
	unique_ptr<TableRef> endpoint_input;
	string endpoint_alias;
	string alias;
	string path_variable;
	//! Output aliases under which path functions of p are projected, with the function name (path_length,
	//! element_id, vertices, edges); the operator runs once and the outer query derives every projection
	vector<std::pair<string, string>> projected_aliases;
	string cache_key;
	idx_t vertex_count;
	idx_t edge_count;
	int64_t lower;
	int64_t upper;
	//! The operator returns the path as [v0, e0, v1, ..., vk] instead of the length
	bool return_path = false;
	//! The destination element of the pattern, its table, and the column the operator's dst value joins on
	//! (the vertex key over an index, rowid on the build route); decided after the whole pattern is known
	string destination_binding;
	shared_ptr<PropertyGraphTable> destination_table;
	string destination_join_column;
	//! Build route: the values of duckpgq_path_vertex_keys that turn the path's vertex row ids into keys, see
	//! PGQMatchFunction::PathWithVertexKeys (empty when the path keeps them: over an index the operator returns keys
	//! already)
	vector<string> vertex_key_values;
	//! Reach mode: the destination is unbound or only filtered, so the operator emits [dst, len] for every
	//! vertex each source reaches and the destination table is joined back in the outer query
	bool reach = false;
};

//! The path-finding operator of one translated MATCH (duckpgq_path_finding_operator): what the translation
//! collects while it walks the pattern and what FinishPathFindingOperator turns into the operator queries.
struct PathFindingOperatorPlan {
	PathFindingOperatorPlan(ClientContext &context_p, bool setting_p, bool allowed_p)
	    : context(context_p), enabled(setting_p && allowed_p), defer_path_functions(setting_p && allowed_p) {
	}
	ClientContext &context;
	//! Whether this MATCH may use the operator: the setting is on and the MATCH has one branch
	bool enabled;
	//! Whether the path functions of a named subpath wait until the pattern is processed, when it is known whether
	//! the operator serves the subpath
	bool defer_path_functions;
	//! The quantified edge the operator searches, once the translation has met one it takes; at most one per MATCH
	unique_ptr<PathFindingOperatorResult> result;
	//! Named subpaths whose path functions wait, see defer_path_functions
	vector<SubPath *> deferred_subpaths;
	//! Path variables whose elements are projected (element_id, vertices, edges); their operator returns paths
	case_insensitive_set_t path_projections;
	//! The path variable of the subpath that is being processed, empty outside one
	string path_variable;
	//! Reach mode: the destination variable that is joined back on the operator's output, empty in pair mode
	string reach_binding;

	bool IsReachDestination(const string &binding) const {
		return !reach_binding.empty() && StringUtil::CIEquals(binding, reach_binding);
	}
};

//! Appends new_ref to from_clause with a cross join; from_clause may be empty. Defined in match.cpp.
void PGQAppendCrossJoin(unique_ptr<TableRef> &from_clause, unique_ptr<TableRef> new_ref);

//! The GRAPH_TABLE table function and the steps of the translation that more than one stage calls, grouped by the file
//! that defines them. What only one stage uses is local to that stage's file; what stages share as free functions is
//! in the header of the stage that defines it (match_edge_joins.hpp, match_path_finding.hpp, ...).
struct PGQMatchFunction : public TableFunction {
public:
	explicit PGQMatchFunction(const vector<LogicalType> &arguments)
	    : TableFunction(GraphTableRef::FUNCTION_NAME, arguments, nullptr, nullptr) {
		bind_replace = MatchBindReplace;
	}

	struct MatchBindData : public TableFunctionData {
		bool done = false;
	};

	// match.cpp: the entry point and the walk over the path patterns

	static unique_ptr<TableRef> MatchBindReplace(ClientContext &context, TableFunctionBindInput &input);

	//! Translates a MATCH whose elements each bind to one element table into a SELECT; consumes ref.
	static unique_ptr<SelectNode> TranslateMatch(ClientContext &context, DuckPGQState &duckpgq_state,
	                                             MatchExpression &ref, CreatePropertyGraphInfo &pg_table,
	                                             const string &matchnum_sql, bool allow_operator);

	static void ProcessPathList(vector<unique_ptr<PathReference>> &path_pattern,
	                            vector<unique_ptr<ParsedExpression>> &conditions, unique_ptr<SelectNode> &select_node,
	                            case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
	                            CreatePropertyGraphInfo &pg_table, int32_t &extra_alias_counter,
	                            MatchExpression &original_ref, VertexJoinMap &vertex_joins, PathFindingCSRs &csrs,
	                            OptionalMatches &optional_matches, PathFindingOperatorPlan &operator_plan);

	static PathElement *GetPathElement(const unique_ptr<PathReference> &path_reference);

	static SubPath *GetSubPath(const unique_ptr<PathReference> &path_reference);

	static unique_ptr<ParsedExpression> CreateWhereClause(vector<unique_ptr<ParsedExpression>> &conditions);

	// match_element_labels.cpp

	static shared_ptr<PropertyGraphTable> FindGraphTable(const string &label, CreatePropertyGraphInfo &pg_table);

	static void CheckInheritance(const shared_ptr<PropertyGraphTable> &tableref, PathElement *element,
	                             vector<unique_ptr<ParsedExpression>> &conditions);

	// match_property_refs.cpp

	// Check whether columns to query are valid against the property graph, throws
	// BinderException if error.
	static void
	CheckColumnBinding(const CreatePropertyGraphInfo &pg_table, const MatchExpression &ref,
	                   const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_to_vertex_and_edge_tables);

	// match_edge_joins.cpp

	static void AddEdgeJoins(const shared_ptr<PropertyGraphTable> &edge_table,
	                         const shared_ptr<PropertyGraphTable> &previous_vertex_table,
	                         const shared_ptr<PropertyGraphTable> &next_vertex_table, PGQMatchType edge_type,
	                         const string &edge_binding, const string &prev_binding, const string &next_binding,
	                         VertexJoinMap &vertex_joins,
	                         case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
	                         int32_t &extra_alias_counter, unique_ptr<TableRef> &from_clause);

	// match_optional_segment.cpp

	//! Translate path_list[edge_idx], an edge quantified with `?`, and the vertex after it into an optional segment
	static void AddOptionalSegment(vector<unique_ptr<PathReference>> &path_list, idx_t edge_idx,
	                               const PathElement &prev_vertex_element,
	                               const shared_ptr<PropertyGraphTable> &prev_vertex_table,
	                               CreatePropertyGraphInfo &pg_table, int32_t &extra_alias_counter,
	                               VertexJoinMap &vertex_joins, OptionalMatches &optional_matches);

	// match_path_finding.cpp

	//! The CSR for a quantified edge over edge_table, created (as a CTE of select_node) unless a quantified edge with
	//! the same edge table and direction already has one. A directed CSR runs from src_binding to dst_binding.
	static PathFindingCSR &GetPathFindingCSR(PathFindingCSRs &csrs, unique_ptr<SelectNode> &select_node,
	                                         const shared_ptr<PropertyGraphTable> &edge_table, bool directed,
	                                         const string &src_binding, const string &edge_binding,
	                                         const string &dst_binding, SubPath &edge_subpath);

	static void AddPathFinding(unique_ptr<SelectNode> &select_node, vector<unique_ptr<ParsedExpression>> &conditions,
	                           const string &prev_binding, const string &edge_binding, const string &next_binding,
	                           const shared_ptr<PropertyGraphTable> &prev_table,
	                           const shared_ptr<PropertyGraphTable> &next_table,
	                           const shared_ptr<PropertyGraphTable> &edge_table, CreatePropertyGraphInfo &pg_table,
	                           SubPath *subpath, PGQMatchType edge_type, VertexJoinMap &vertex_joins,
	                           PathFindingCSRs &csrs, PathFindingOperatorPlan &operator_plan);

	//! The rowids of the elements of the named path [path_list]; adds the shortest-path CTEs of its searched edges to
	//! final_select_node, and moves the conditions of the WHERE of original_ref that restrict only the endpoints of a
	//! searched edge into its CTE.
	static PGQPathRowids CreatePathRowids(vector<unique_ptr<PathReference>> &path_list, MatchExpression &original_ref,
	                                      CreatePropertyGraphInfo &pg_table, unique_ptr<SelectNode> &final_select_node,
	                                      vector<unique_ptr<ParsedExpression>> &conditions, PathFindingCSRs &csrs);

	// match_path_functions.cpp

	static void CheckNamedSubpath(SubPath &subpath, MatchExpression &original_ref, CreatePropertyGraphInfo &pg_table,
	                              unique_ptr<SelectNode> &final_select_node,
	                              vector<unique_ptr<ParsedExpression>> &conditions, PathFindingCSRs &csrs,
	                              PathFindingOperatorPlan &operator_plan);

	// match_path_finding_operator.cpp

	//! The path-finding operator, match_path_finding_operator.cpp. Takes the quantified edge for the operator when
	//! the plan allows it and the edge table has an index or storage to build a CSR from; returns whether it did.
	static bool PlanPathFindingOperator(const string &prev_binding, const string &next_binding,
	                                    const shared_ptr<PropertyGraphTable> &edge_table,
	                                    CreatePropertyGraphInfo &pg_table, SubPath &subpath, PGQMatchType edge_type,
	                                    PathFindingOperatorPlan &plan);
	//! Records the path variables whose elements the COLUMNS clause projects
	static void CollectPathProjections(const MatchExpression &ref, PathFindingOperatorPlan &plan);
	//! Whether the path functions of [subpath] wait for the end of the pattern; records the subpath if so
	static bool DeferPathFunctions(SubPath &subpath, const MatchExpression &ref, CreatePropertyGraphInfo &pg_table,
	                               PathFindingOperatorPlan &plan);
	//! Translates the deferred path functions of the subpaths that the operator does not serve
	static void TranslateDeferredPathFunctions(MatchExpression &ref, CreatePropertyGraphInfo &pg_table,
	                                           unique_ptr<SelectNode> &final_select_node,
	                                           vector<unique_ptr<ParsedExpression>> &conditions, PathFindingCSRs &csrs,
	                                           PathFindingOperatorPlan &plan);
	//! Chooses the reach mode when the destination of the operator's edge is unbound or only filtered
	static void PlanPathFindingReach(PathFindingOperatorPlan &plan, const MatchExpression &ref,
	                                 const vector<unique_ptr<ParsedExpression>> &conditions,
	                                 const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
	                                 const OptionalMatches &optional_matches);
	//! A path function of a path the operator serves becomes a placeholder column; returns whether it did
	static bool ProjectOperatorPathFunction(FunctionExpression &function, PathFindingOperatorPlan &plan,
	                                        vector<unique_ptr<ParsedExpression>> &final_column_list);
	//! Wraps the translated MATCH, the candidate pairs, in the queries that run the operator and filter its result
	static unique_ptr<SelectNode> FinishPathFindingOperator(unique_ptr<SelectNode> final_select_node,
	                                                        vector<unique_ptr<ParsedExpression>> final_column_list,
	                                                        vector<unique_ptr<ParsedExpression>> &conditions,
	                                                        PathFindingOperatorPlan &plan);
	//! The tables and key columns that turn the vertex row ids of the path of [subpath] into keys, empty when the
	//! path keeps row ids; PathWithVertexKeys applies them to a path of the SQL translation
	static vector<string> PathVertexKeyValues(SubPath &subpath, CreatePropertyGraphInfo &pg_table);
	static unique_ptr<ParsedExpression> PathWithVertexKeys(unique_ptr<ParsedExpression> path,
	                                                       const vector<string> &values, bool interleaved);

	// match_cheapest_path.cpp

	//! The total COST of the cheapest walk from prev_binding to next_binding along the quantified edge edge_subpath,
	//! which has a COST: add(<count>, cheapest_path_length(...)), NULL when there is none. Creates the weighted
	//! CSR with GetPathFindingCSR and joins its count helper into select_node.
	static unique_ptr<ParsedExpression> CheapestPathCost(PathFindingCSRs &csrs, unique_ptr<SelectNode> &select_node,
	                                                     const shared_ptr<PropertyGraphTable> &edge_table,
	                                                     PGQMatchType edge_type, const string &prev_binding,
	                                                     const string &edge_binding, const string &next_binding,
	                                                     SubPath &edge_subpath);

	//! CheapestPathCost of the named ANY CHEAPEST path whose elements are path_list, for path_cost(p).
	static unique_ptr<ParsedExpression> NamedCheapestPathCost(vector<unique_ptr<PathReference>> &path_list,
	                                                          CreatePropertyGraphInfo &pg_table,
	                                                          unique_ptr<SelectNode> &select_node,
	                                                          PathFindingCSRs &csrs);
};

} // namespace duckdb
