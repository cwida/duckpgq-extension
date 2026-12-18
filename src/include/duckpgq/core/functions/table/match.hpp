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

#include <duckpgq/parser/tableref/matchref.hpp>

#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

namespace duckdb {

class ClientContext;
class DuckPGQState;
class TableCatalogEntry;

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

//! Vertex-join elimination: a vertex table that is only joined to prove that the edge endpoints exist, and whose key
//! is unique, contributes nothing to the result. The edges incident to the vertex are joined to each other on their
//! key columns instead, references to the vertex key are redirected to one of the edge keys, and the vertex table is
//! left out of the FROM clause. CREATE PROPERTY GRAPH verifies that every edge key references a vertex row, which is
//! what makes the join redundant; an edge made incomplete by later modifications is no longer dropped. A vertex is
//! only eliminated when every reference to it is to its key, it is not a path-finding endpoint or label-inheritance
//! check, all incident edges use the same key columns, and the key has a PRIMARY KEY or UNIQUE constraint.
class VertexEliminationPlanner {
public:
	static constexpr const char *SETTING_NAME = "duckpgq_vertex_join_elimination";

	//! graph_verified: CREATE PROPERTY GRAPH verified that every edge key references a vertex row; without it the
	//! vertex joins are kept.
	VertexEliminationPlanner(ClientContext &context, VertexJoinMap &vertex_joins,
	                         const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
	                         bool graph_verified);

	//! Decide which vertex variables are eliminated, looking at every expression of the translated query.
	void Plan(const vector<unique_ptr<ParsedExpression>> &column_list,
	          const vector<unique_ptr<ParsedExpression>> &conditions);
	bool IsEliminated(const string &vertex_alias) const;
	//! Replace references to the key of an eliminated vertex by the representative edge key column. Unaliased
	//! references in the COLUMNS list keep their output name.
	void RewriteReferences(vector<unique_ptr<ParsedExpression>> &column_list,
	                       vector<unique_ptr<ParsedExpression>> &conditions);
	//! Append the vertex-edge join conditions. For an eliminated vertex the incident edges are joined to each other
	//! on their key columns, guarded by IS NOT NULL on the representative key when the column is nullable.
	void EmitJoinConditions(vector<unique_ptr<ParsedExpression>> &conditions);

private:
	struct EliminatedVertex {
		string representative_alias;
		//! vertex key column -> column of representative_alias that replaces it
		case_insensitive_map_t<Identifier> representative_column;
		//! vertex key column -> its name in the catalog, which is what the result column was called before
		case_insensitive_map_t<Identifier> output_name;
		//! vertex key column -> type to cast the replacement to, when the edge column type differs
		case_insensitive_map_t<LogicalType> cast_type;
		//! vertex key column -> whether the replacement column can be NULL
		case_insensitive_set_t nullable_keys;
	};

	void CollectReferences(const ParsedExpression &expression);
	void Disqualify(const string &vertex_alias);
	void DisqualifyAll();
	bool IsVertexKey(const VertexJoinInfo &info, const Identifier &column) const;
	bool TableHasColumn(const string &vertex_alias, const Identifier &column);
	optional_ptr<TableCatalogEntry> LookupTable(const PropertyGraphTable &table);
	bool TryPlanVertex(const string &vertex_alias, const VertexJoinInfo &info, EliminatedVertex &result);
	void RewriteExpression(unique_ptr<ParsedExpression> &expression, bool preserve_name);

	static bool SameKeySet(const vector<Identifier> &left, const vector<Identifier> &right);
	static idx_t KeyPosition(const vector<Identifier> &keys, const Identifier &key);
	static bool HasUniqueConstraint(const TableCatalogEntry &table, const vector<Identifier> &keys);
	static bool IsNotNull(const TableCatalogEntry &table, const Identifier &column);

	ClientContext &context;
	VertexJoinMap &vertex_joins;
	const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map;
	bool enabled = true;
	bool graph_verified = false;
	case_insensitive_set_t disqualified;
	case_insensitive_map_t<EliminatedVertex> eliminated;
	//! Catalog lookups, keyed by the qualified table name
	case_insensitive_map_t<optional_ptr<TableCatalogEntry>> table_cache;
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

//! Appends new_ref to from_clause with a cross join; from_clause may be empty.
void PGQAppendCrossJoin(unique_ptr<TableRef> &from_clause, unique_ptr<TableRef> new_ref);

//! Whether the source and the destination of edge_table are the same vertex table.
bool IsSameGraphVertexReference(const PropertyGraphTable &edge_table);

//! Throws unless every column [expression] references is a column of the quantified edge [edge_binding] (or
//! unqualified); [clause] names the expression in the error ("WHERE clause", "COST").
void PGQCheckQuantifiedEdgeRefs(ParsedExpression &expression, const string &edge_binding, const string &clause);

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

struct PGQMatchFunction : public TableFunction {
public:
	PGQMatchFunction() : TableFunction("duckpgq_match", vector<LogicalType>(), nullptr, nullptr) {
		bind_replace = MatchBindReplace;
	}

	struct MatchBindData : public TableFunctionData {
		bool done = false;
	};

	static shared_ptr<PropertyGraphTable> FindGraphTable(const string &label, CreatePropertyGraphInfo &pg_table);

	static void CheckInheritance(const shared_ptr<PropertyGraphTable> &tableref, PathElement *element,
	                             vector<unique_ptr<ParsedExpression>> &conditions);

	static void CheckEdgeTableConstraints(const Identifier &src_reference, const Identifier &dst_reference,
	                                      const shared_ptr<PropertyGraphTable> &edge_table);

	static unique_ptr<ParsedExpression> CreateMatchJoinExpression(vector<Identifier> vertex_keys,
	                                                              vector<Identifier> edge_keys,
	                                                              const string &vertex_alias, const string &edge_alias);

	static PathElement *GetPathElement(const unique_ptr<PathReference> &path_reference);

	static SubPath *GetSubPath(const unique_ptr<PathReference> &path_reference);

	static unique_ptr<JoinRef> GetJoinRef(const shared_ptr<PropertyGraphTable> &edge_table, const string &edge_binding,
	                                      const string &prev_binding, const string &next_binding);

	//! The CSR for a quantified edge over edge_table, created (as a CTE of select_node) unless a quantified edge with
	//! the same edge table and direction already has one. A directed CSR runs from src_binding to dst_binding.
	static PathFindingCSR &GetPathFindingCSR(PathFindingCSRs &csrs, unique_ptr<SelectNode> &select_node,
	                                         const shared_ptr<PropertyGraphTable> &edge_table, bool directed,
	                                         const string &src_binding, const string &edge_binding,
	                                         const string &dst_binding, SubPath &edge_subpath);

	static unique_ptr<ParsedExpression> CreateWhereClause(vector<unique_ptr<ParsedExpression>> &conditions);

	//! Record that vertex_alias.vertex_keys = edge_alias.edge_keys. The condition itself is emitted later by the
	//! VertexEliminationPlanner, which may replace it when the vertex is eliminated.
	static void RecordVertexJoin(VertexJoinMap &vertex_joins, const string &vertex_alias,
	                             const vector<Identifier> &vertex_keys, const string &edge_alias,
	                             const vector<Identifier> &edge_keys, const shared_ptr<PropertyGraphTable> &edge_table,
	                             const shared_ptr<PropertyGraphTable> &referenced_vertex_table,
	                             vector<vector<Identifier>> backing_keys = {});

	static void EdgeTypeAny(const shared_ptr<PropertyGraphTable> &edge_table, const string &edge_binding,
	                        const string &prev_binding, const string &next_binding, VertexJoinMap &vertex_joins,
	                        unique_ptr<TableRef> &from_clause);

	static void EdgeTypeLeft(const shared_ptr<PropertyGraphTable> &edge_table, const Identifier &next_table_name,
	                         const Identifier &prev_table_name, const string &edge_binding, const string &prev_binding,
	                         const string &next_binding, VertexJoinMap &vertex_joins);

	static void EdgeTypeRight(const shared_ptr<PropertyGraphTable> &edge_table, const Identifier &next_table_name,
	                          const Identifier &prev_table_name, const string &edge_binding, const string &prev_binding,
	                          const string &next_binding, VertexJoinMap &vertex_joins);

	static void EdgeTypeLeftRight(const shared_ptr<PropertyGraphTable> &edge_table, const string &edge_binding,
	                              const string &prev_binding, const string &next_binding, VertexJoinMap &vertex_joins,
	                              case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
	                              int32_t &extra_alias_counter);

	static PathElement *HandleNestedSubPath(unique_ptr<PathReference> &path_reference,
	                                        vector<unique_ptr<ParsedExpression>> &conditions, idx_t element_idx);

	static unique_ptr<ParsedExpression> AddPathQuantifierCondition(const string &prev_binding,
	                                                               const string &next_binding,
	                                                               const shared_ptr<PropertyGraphTable> &prev_table,
	                                                               const shared_ptr<PropertyGraphTable> &next_table,
	                                                               const shared_ptr<PropertyGraphTable> &edge_table,
	                                                               const SubPath *subpath, const PathFindingCSR &csr);

	//! The total COST of the cheapest walk from prev_binding to next_binding along the quantified edge edge_subpath,
	//! which has a COST: add(<count>.temp, cheapest_path_length(...)), NULL when there is none. Creates the weighted
	//! CSR with GetPathFindingCSR and joins its count helper into select_node. Defined in match_cheapest_path.cpp.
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

	static unique_ptr<TableRef> MatchBindReplace(ClientContext &context, TableFunctionBindInput &input);

	//! Translates a MATCH whose elements each bind to one element table into a SELECT; consumes ref.
	static unique_ptr<SelectNode> TranslateMatch(ClientContext &context, DuckPGQState &duckpgq_state,
	                                             MatchExpression &ref, CreatePropertyGraphInfo &pg_table,
	                                             const string &matchnum_sql, bool allow_operator);

	static unique_ptr<SubqueryRef> GenerateSubpathPatternSubquery(unique_ptr<PathPattern> &path_pattern,
	                                                              CreatePropertyGraphInfo *pg_table,
	                                                              vector<unique_ptr<ParsedExpression>> &column_list,
	                                                              unordered_set<string> &named_subpaths);

	static unique_ptr<CommonTableExpressionInfo>
	GenerateShortestPathCTE(CreatePropertyGraphInfo &pg_table, SubPath *edge_subpath, PathElement *path_element,
	                        PathElement *next_vertex_element,
	                        vector<unique_ptr<ParsedExpression>> &path_finding_conditions, const PathFindingCSR &csr);

	static unique_ptr<ParsedExpression>
	CreatePathFindingFunction(vector<unique_ptr<PathReference>> &path_list, CreatePropertyGraphInfo &pg_table,
	                          const string &path_variable, unique_ptr<SelectNode> &final_select_node,
	                          vector<unique_ptr<ParsedExpression>> &conditions, PathFindingCSRs &csrs);

	static void AddPathFinding(unique_ptr<SelectNode> &select_node, vector<unique_ptr<ParsedExpression>> &conditions,
	                           const string &prev_binding, const string &edge_binding, const string &next_binding,
	                           const shared_ptr<PropertyGraphTable> &prev_table,
	                           const shared_ptr<PropertyGraphTable> &next_table,
	                           const shared_ptr<PropertyGraphTable> &edge_table, CreatePropertyGraphInfo &pg_table,
	                           SubPath *subpath, PGQMatchType edge_type, VertexJoinMap &vertex_joins,
	                           PathFindingCSRs &csrs, PathFindingOperatorPlan &operator_plan);

	static void AddEdgeJoins(const shared_ptr<PropertyGraphTable> &edge_table,
	                         const shared_ptr<PropertyGraphTable> &previous_vertex_table,
	                         const shared_ptr<PropertyGraphTable> &next_vertex_table, PGQMatchType edge_type,
	                         const string &edge_binding, const string &prev_binding, const string &next_binding,
	                         VertexJoinMap &vertex_joins,
	                         case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
	                         int32_t &extra_alias_counter, unique_ptr<TableRef> &from_clause);

	static void ProcessPathList(vector<unique_ptr<PathReference>> &path_pattern,
	                            vector<unique_ptr<ParsedExpression>> &conditions, unique_ptr<SelectNode> &select_node,
	                            case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
	                            CreatePropertyGraphInfo &pg_table, int32_t &extra_alias_counter,
	                            MatchExpression &original_ref, VertexJoinMap &vertex_joins, PathFindingCSRs &csrs,
	                            OptionalMatches &optional_matches, PathFindingOperatorPlan &operator_plan);

	//! Translate path_list[edge_idx], an edge quantified with `?`, and the vertex after it into an optional segment
	static void AddOptionalSegment(vector<unique_ptr<PathReference>> &path_list, idx_t edge_idx,
	                               const PathElement &prev_vertex_element,
	                               const shared_ptr<PropertyGraphTable> &prev_vertex_table,
	                               CreatePropertyGraphInfo &pg_table, int32_t &extra_alias_counter,
	                               VertexJoinMap &vertex_joins, OptionalMatches &optional_matches);

	static void CheckNamedSubpath(SubPath &subpath, MatchExpression &original_ref, CreatePropertyGraphInfo &pg_table,
	                              unique_ptr<SelectNode> &final_select_node,
	                              vector<unique_ptr<ParsedExpression>> &conditions, PathFindingCSRs &csrs,
	                              PathFindingOperatorPlan &operator_plan);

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

	// Check whether columns to query are valid against the property graph, throws
	// BinderException if error.
	static void
	CheckColumnBinding(const CreatePropertyGraphInfo &pg_table, const MatchExpression &ref,
	                   const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_to_vertex_and_edge_tables);
};

} // namespace duckdb
