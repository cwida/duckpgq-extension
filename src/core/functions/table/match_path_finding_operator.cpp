#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/functions/table/match_cheapest_path.hpp"
#include "duckpgq/core/functions/table/match_element_rewrite.hpp"

#include "duckpgq/core/index/csr_index.hpp"
#include "duckpgq/core/operator/partitioned_csr_geometry.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/core/utils/foreign_key.hpp"
#include "duckpgq/parser/subpath_element.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/statement/select_statement.hpp"

#include <sstream>

// The path-finding operator in the translation of MATCH (duckpgq_path_finding_operator). A quantified edge that
// the operator takes is left out of the SQL translation: the translated MATCH then yields the candidate pairs, and
// FinishPathFindingOperator wraps it in the query that runs the operator and the query that filters its result.

namespace duckdb {

static constexpr const char *PATH_FINDING_EDGE_SRC = "pathfinding_edge_src";
static constexpr const char *PATH_FINDING_EDGE_DST = "pathfinding_edge_dst";
static constexpr const char *PATH_FINDING_EDGE_ID = "pathfinding_edge_id";
//! The operator's result column, and the two endpoints of a candidate pair that its marker function reads
static constexpr const char *PATH_FINDING_RESULT_ALIAS = "__duckpgq_path_length";
static constexpr const char *PATH_FINDING_PAIR_SRC = "__duckpgq_pair_src";
static constexpr const char *PATH_FINDING_PAIR_DST = "__duckpgq_pair_dst";
static constexpr const char *PATH_FINDING_ENDPOINTS_ALIAS = "__duckpgq_path_edges";
static constexpr const char *PATH_FINDING_PAIRS_ALIAS = "__duckpgq_path_pairs";
//! Prefix of the columns that the candidate query passes to a column the outer query computes (PGQMoveWindowColumns)
static constexpr const char *PATH_FINDING_WINDOW_INPUT = "__duckpgq_window_input_";
//! The largest lower bound of a quantifier the operator answers
static constexpr int64_t PATH_FINDING_OPERATOR_MAX_LOWER_BOUND = 1;

static bool GetPathFindingStorageCounts(ClientContext &context, const PropertyGraphTable &edge_table,
                                        PGQMatchType edge_type, idx_t &vertex_count, idx_t &edge_count) {
	if (!GetDirectedPathFindingStorageCounts(context, edge_table, vertex_count, edge_count)) {
		return false;
	}
	if (edge_type == PGQMatchType::MATCH_EDGE_ANY) {
		if (edge_count > NumericLimits<idx_t>::Maximum() / 2) {
			throw OutOfRangeException("Undirected path-finding edge count is too large");
		}
		edge_count *= 2;
	}
	return true;
}

//! Row ids of the endpoints of every edge as pathfinding_edge_src, pathfinding_edge_dst and, with_edge_ids, the
//! edge row id as pathfinding_edge_id (paths report edges by row id)
static string GetDirectedPathFindingEndpointsSQL(const PropertyGraphTable &edge_table, bool with_edge_ids) {
	const string edge_alias = "__duckpgq_edge";
	const string source_alias = "__duckpgq_source";
	const string destination_alias = "__duckpgq_destination";
	std::ostringstream query;
	query << "SELECT CAST(" << DuckPGQSQL::Column(string("rowid"), source_alias) << " AS BIGINT) AS "
	      << PATH_FINDING_EDGE_SRC << ", CAST(" << DuckPGQSQL::Column(string("rowid"), destination_alias)
	      << " AS BIGINT) AS " << PATH_FINDING_EDGE_DST;
	if (with_edge_ids) {
		query << ", CAST(" << DuckPGQSQL::Column(string("rowid"), edge_alias) << " AS BIGINT) AS "
		      << PATH_FINDING_EDGE_ID;
	}
	query << " FROM " << EdgeEndpointsJoinSQL(edge_table, "", edge_alias, source_alias, destination_alias);
	return query.str();
}

//! The endpoint input of the build-per-query route: (src row id, dst row id) per edge, both directions for an
//! undirected pattern, plus the edge row id when the query returns paths
static unique_ptr<SubqueryRef> CreatePathFindingEndpointSubquery(const PropertyGraphTable &edge_table,
                                                                 PGQMatchType edge_type, const string &alias,
                                                                 bool with_edge_ids) {
	auto directed = GetDirectedPathFindingEndpointsSQL(edge_table, with_edge_ids);
	if (edge_type == PGQMatchType::MATCH_EDGE_RIGHT) {
		return DuckPGQSQL::ParseSubqueryRef(directed, alias, "DuckPGQ path-finding endpoint input");
	}
	if (edge_type != PGQMatchType::MATCH_EDGE_ANY) {
		return nullptr;
	}
	string id_column = with_edge_ids ? ", " + DuckPGQSQL::Identifier(string(PATH_FINDING_EDGE_ID)) : string();
	std::ostringstream query;
	query << "WITH __duckpgq_directed_endpoints AS MATERIALIZED (" << directed << ") SELECT "
	      << DuckPGQSQL::Identifier(string(PATH_FINDING_EDGE_SRC)) << ", "
	      << DuckPGQSQL::Identifier(string(PATH_FINDING_EDGE_DST)) << id_column
	      << " FROM __duckpgq_directed_endpoints UNION ALL SELECT "
	      << DuckPGQSQL::Identifier(string(PATH_FINDING_EDGE_DST)) << " AS "
	      << DuckPGQSQL::Identifier(string(PATH_FINDING_EDGE_SRC)) << ", "
	      << DuckPGQSQL::Identifier(string(PATH_FINDING_EDGE_SRC)) << " AS "
	      << DuckPGQSQL::Identifier(string(PATH_FINDING_EDGE_DST)) << id_column << " FROM __duckpgq_directed_endpoints";
	return DuckPGQSQL::ParseSubqueryRef(query.str(), alias, "DuckPGQ undirected path-finding endpoint input");
}

//! Whether an expression refers to a column of the pattern element `binding` (as binding.column)
//! Whether [expression] contains a subquery. The expression iterator does not enter one, so what a subquery
//! references is not known to the translation.
static bool PGQContainsSubquery(const ParsedExpression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { found = found || PGQContainsSubquery(child); });
	return found;
}

//! Whether [expression] contains a window function, which is what MATCHNUM() is rewritten to: a number per row of
//! the query it is evaluated in.
static bool PGQContainsWindow(const ParsedExpression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::WINDOW) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { found = found || PGQContainsWindow(child); });
	return found;
}

//! The name of a column of COLUMNS in the result, set as its alias when it has none.
static string PGQEnsureColumnAlias(ParsedExpression &column) {
	string alias = column.GetAlias().GetIdentifierName();
	if (alias.empty()) {
		if (column.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			alias = column.Cast<ColumnRefExpression>().ColumnNames().back().GetIdentifierName();
		} else {
			alias = column.GetName().GetIdentifierName();
		}
		column.SetAlias(Identifier(alias));
	}
	return alias;
}

//! Replaces every reference to a column of an element in [expression] by a reference to a column of the pairs, and
//! appends the referenced column under that name to [inputs], the columns the candidate query adds for it.
static void PGQHoistColumnRefs(unique_ptr<ParsedExpression> &expression, vector<unique_ptr<ParsedExpression>> &inputs) {
	if (expression->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		// The translation does not look into a subquery, so its references cannot be passed on
		throw NotImplementedException("A column of COLUMNS with a window function or MATCHNUM() and a subquery is "
		                              "not supported next to a quantified edge with duckpgq_path_finding_operator; "
		                              "set duckpgq_path_finding_operator = false");
	}
	if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		if (expression->Cast<ColumnRefExpression>().ColumnNames().size() < 2) {
			return; // no column of an element: a lambda parameter
		}
		auto input_alias = PATH_FINDING_WINDOW_INPUT + std::to_string(inputs.size());
		expression->SetAlias(Identifier(input_alias));
		inputs.push_back(std::move(expression));
		expression = DuckPGQSQL::ParseExpression(DuckPGQSQL::Column(input_alias, string(PATH_FINDING_PAIRS_ALIAS)),
		                                         "DuckPGQ MATCH window function input");
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expression, [&](unique_ptr<ParsedExpression> &child) { PGQHoistColumnRefs(child, inputs); });
}

//! A column the outer query of the pair mode computes, as SQL over the pairs.
struct PGQOuterColumn {
	string alias;
	string sql;
};

//! Pair mode: a window function in COLUMNS, which MATCHNUM() is too, ranges over the matches. The candidate query
//! holds the pairs, also those without a path, so the outer query computes such a column, after its filter on the
//! length. The column stays in [columns] as a placeholder that keeps its position, the element columns it reads
//! are appended to [columns] under the names returned in [input_aliases], and the result is what the outer query
//! puts in the place of each placeholder.
static vector<PGQOuterColumn> PGQMoveWindowColumns(vector<unique_ptr<ParsedExpression>> &columns,
                                                   vector<string> &input_aliases) {
	vector<PGQOuterColumn> outer_columns;
	vector<unique_ptr<ParsedExpression>> inputs;
	for (auto &column : columns) {
		if (!PGQContainsWindow(*column)) {
			continue;
		}
		auto alias = PGQEnsureColumnAlias(*column);
		PGQHoistColumnRefs(column, inputs);
		outer_columns.push_back({alias, column->ToString()});
		column = DuckPGQSQL::ParseExpression("NULL", alias, "DuckPGQ MATCH window function placeholder");
	}
	for (auto &input : inputs) {
		input_aliases.push_back(input->GetAlias().GetIdentifierName());
		columns.push_back(std::move(input));
	}
	return outer_columns;
}

//! Whether [expression] has a column reference that is not a column of [binding].
static bool PGQReferencesOtherThan(const ParsedExpression &expression, const string &binding) {
	if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &names = expression.Cast<ColumnRefExpression>().ColumnNames();
		return names.size() < 2 || !StringUtil::CIEquals(names[0].GetIdentifierName(), binding);
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { found = found || PGQReferencesOtherThan(child, binding); });
	return found;
}

static bool PGQReferencesBinding(const ParsedExpression &expression, const string &binding) {
	if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &names = expression.Cast<ColumnRefExpression>().ColumnNames();
		return names.size() >= 2 && StringUtil::CIEquals(names[0].GetIdentifierName(), binding);
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expression, [&](const ParsedExpression &child) {
		if (!found) {
			found = PGQReferencesBinding(child, binding);
		}
	});
	return found;
}

//! vertices(p) and element_id(p) name a vertex by its key on every route. The index route's paths hold keys; the
//! build route and the SQL translation number vertices by their row in the vertex table, so their paths go through
//! duckpgq_path_vertex_keys. Returns its arguments after the path (the two vertex tables), or an
//! empty string when the path keeps row ids: a multi-column key, or an edge between two different vertex tables
//! (the function takes the first vertex from the source table and the others from the destination table, which
//! holds along one direction only; left for later with the other key types). Edges stay row ids.
static vector<string> EdgeTableVertexKeyValues(const PropertyGraphTable &edge_table) {
	if (!edge_table.source_pg_table || !edge_table.destination_pg_table || edge_table.source_pk.size() != 1 ||
	    edge_table.destination_pk.size() != 1 ||
	    !edge_table.source_pg_table->SameTableIdentity(*edge_table.destination_pg_table)) {
		return {};
	}
	auto &source = *edge_table.source_pg_table;
	auto &destination = *edge_table.destination_pg_table;
	// Two tables, each as catalog, schema, table, key column
	return {source.catalog_name.GetIdentifierName(),      source.schema_name.GetIdentifierName(),
	        source.table_name.GetIdentifierName(),        edge_table.source_pk[0].GetIdentifierName(),
	        destination.catalog_name.GetIdentifierName(), destination.schema_name.GetIdentifierName(),
	        destination.table_name.GetIdentifierName(),   edge_table.destination_pk[0].GetIdentifierName()};
}

//! The SQL translation's path (a list of row ids) with its vertices as keys, when the path runs over one edge table
//! whose two ends are the same vertex table; otherwise the path as it is
unique_ptr<ParsedExpression> PGQMatchFunction::PathWithVertexKeys(unique_ptr<ParsedExpression> path,
                                                                  const vector<string> &values, bool interleaved) {
	if (values.empty()) {
		return path;
	}
	vector<unique_ptr<ParsedExpression>> children;
	children.push_back(std::move(path));
	for (idx_t table = 0; table < values.size(); table += 4) {
		vector<unique_ptr<ParsedExpression>> parts;
		for (idx_t i = table; i < table + 4; i++) {
			parts.push_back(ConstantExpression::String(values[i]));
		}
		children.push_back(make_uniq<FunctionExpression>("list_value", std::move(parts)));
	}
	children.push_back(ConstantExpression::Boolean(interleaved));
	return make_uniq<FunctionExpression>("duckpgq_path_vertex_keys", std::move(children));
}

vector<string> PGQMatchFunction::PathVertexKeyValues(SubPath &subpath, CreatePropertyGraphInfo &pg_table) {
	// Keys only for a path over exactly one edge table
	shared_ptr<PropertyGraphTable> path_edge_table;
	idx_t edge_elements = 0;
	for (auto &reference : subpath.path_list) {
		auto element = GetPathElement(reference);
		if (!element) {
			auto nested = reinterpret_cast<SubPath *>(reference.get());
			element = nested->path_list.empty() ? nullptr : GetPathElement(nested->path_list[0]);
		}
		if (element && element->match_type != PGQMatchType::MATCH_VERTEX) {
			edge_elements++;
			path_edge_table = FindGraphTable(element->label, pg_table);
		}
	}
	if (edge_elements != 1 || !path_edge_table) {
		return {};
	}
	return EdgeTableVertexKeyValues(*path_edge_table);
}

//! Whether the operator takes a quantified edge, as far as the pattern decides it. One operator per MATCH. A
//! left-pointing edge keeps the SQL translation, and so does an edge with a WHERE, which the SQL translation applies
//! to the edges of its CSR. A sublabel of the edge arrives here as such a WHERE (PGQApplyEdgeSublabelFilters), so it
//! keeps the SQL translation as well.
static bool PGQOperatorTakesEdge(const PathFindingOperatorPlan &plan, const SubPath &edge_subpath,
                                 PGQMatchType edge_type, const PropertyGraphTable &edge_table) {
	if (!plan.enabled || plan.result || edge_subpath.where_clause ||
	    (edge_type != PGQMatchType::MATCH_EDGE_RIGHT && edge_type != PGQMatchType::MATCH_EDGE_ANY)) {
		return false;
	}
	// A lower bound is met by the shortest walk at least that long. For {1,n} that is the shortest path, and for a
	// vertex and itself the shortest cycle, which the operator searches (PathFindingInput::min_depth). From 2 on the
	// walk may repeat vertices, which no shortest-path search finds: the SQL translation keeps the edge.
	if (edge_subpath.lower > PATH_FINDING_OPERATOR_MAX_LOWER_BOUND) {
		return false;
	}
	// The operator numbers the vertices of one table: over an index by key, in a CSR built for the query by row id.
	// The keys and row ids of two vertex tables overlap, so an edge table between two of them keeps the SQL
	// translation, which numbers both tables together.
	return edge_table.source_pg_table && edge_table.destination_pg_table &&
	       edge_table.source_pg_table->SameTableIdentity(*edge_table.destination_pg_table);
}

bool PGQMatchFunction::PlanPathFindingOperator(const string &prev_binding, const string &next_binding,
                                               const shared_ptr<PropertyGraphTable> &edge_table,
                                               CreatePropertyGraphInfo &pg_table, SubPath &subpath_ref,
                                               PGQMatchType edge_type, PathFindingOperatorPlan &plan) {
	if (!PGQOperatorTakesEdge(plan, subpath_ref, edge_type, *edge_table)) {
		return false;
	}
	auto &context = plan.context;
	const auto &path_variable = plan.path_variable;
	auto *subpath = &subpath_ref;
	// element_id(p), vertices(p) or edges(p) are projected: the operator must return the path, not the length
	bool return_path = !path_variable.empty() && plan.path_projections.count(path_variable) > 0;

	auto index_name = CSRIndex::FindForEdgeTable(context, *edge_table, edge_type == PGQMatchType::MATCH_EDGE_ANY);
	// duckpgq_csr_index_requires_foreign_key: the index holds every edge row, also one whose
	// vertex row is missing, which the build route's join with the vertex table drops. With the setting the
	// index is taken only when foreign keys hold both ends of the edge table; otherwise the query builds its CSR.
	if (!index_name.empty() && GetCSRIndexRequiresForeignKey(context)) {
		auto edge_entry = CSRIndex::FindTable(context, *edge_table);
		if (!edge_entry || !EdgeEndsHeldByForeignKeys(*edge_entry, *edge_table)) {
			index_name.clear();
		}
	}
	if (!index_name.empty() && edge_table->source_pk.size() == 1 && edge_table->destination_pk.size() == 1) {
		// The index identifies vertices by key, so the pairs are the endpoint keys rather than row ids
		auto source_expression = DuckPGQSQL::ParseExpression(
		    "CAST(" + DuckPGQSQL::Column(edge_table->source_pk[0], prev_binding) + " AS BIGINT)", PATH_FINDING_PAIR_SRC,
		    "DuckPGQ path-finding source key");
		auto destination_expression = DuckPGQSQL::ParseExpression(
		    "CAST(" + DuckPGQSQL::Column(edge_table->destination_pk[0], next_binding) + " AS BIGINT)",
		    PATH_FINDING_PAIR_DST, "DuckPGQ path-finding destination key");
		plan.result = make_uniq<PathFindingOperatorResult>(PathFindingOperatorResult {
		    std::move(source_expression), std::move(destination_expression), nullptr, string(),
		    string(PATH_FINDING_RESULT_ALIAS), path_variable, vector<std::pair<string, string>>(),
		    CSRIndex::CacheKey(*edge_table, index_name), 0, 0, subpath->lower, subpath->upper, return_path,
		    next_binding, edge_table->destination_pg_table, edge_table->destination_pk[0].GetIdentifierName()});
		return true;
	}
	idx_t vertex_count;
	idx_t edge_count;
	if (GetPathFindingStorageCounts(context, *edge_table, edge_type, vertex_count, edge_count)) {
		// Without an index the CSR is built for the query; paths carry the edge row ids through the build
		auto endpoint_alias = string(PATH_FINDING_ENDPOINTS_ALIAS);
		auto endpoints = CreatePathFindingEndpointSubquery(*edge_table, edge_type, endpoint_alias, return_path);
		auto cache_key = pg_table.property_graph_name + "|" + edge_table->FullTableName() + "|" +
		                 (edge_type == PGQMatchType::MATCH_EDGE_ANY ? "undirected" : "directed");
		auto source_expression =
		    DuckPGQSQL::ParseExpression("CAST(" + DuckPGQSQL::Column(string("rowid"), prev_binding) + " AS BIGINT)",
		                                PATH_FINDING_PAIR_SRC, "DuckPGQ path-finding source row ID");
		auto destination_expression =
		    DuckPGQSQL::ParseExpression("CAST(" + DuckPGQSQL::Column(string("rowid"), next_binding) + " AS BIGINT)",
		                                PATH_FINDING_PAIR_DST, "DuckPGQ path-finding destination row ID");
		plan.result = make_uniq<PathFindingOperatorResult>(PathFindingOperatorResult {
		    std::move(source_expression), std::move(destination_expression), std::move(endpoints),
		    std::move(endpoint_alias), string(PATH_FINDING_RESULT_ALIAS), path_variable,
		    vector<std::pair<string, string>>(), std::move(cache_key), vertex_count, edge_count, subpath->lower,
		    subpath->upper, return_path, next_binding, edge_table->destination_pg_table, string("rowid")});
		plan.result->vertex_key_values = EdgeTableVertexKeyValues(*edge_table);
		return true;
	}
	return false;
}

void PGQMatchFunction::CollectPathProjections(const MatchExpression &ref, PathFindingOperatorPlan &plan) {
	if (!plan.enabled) {
		return;
	}
	for (auto &expression : ref.column_list) {
		if (expression->GetExpressionClass() != ExpressionClass::FUNCTION) {
			continue;
		}
		auto &function = expression->Cast<FunctionExpression>();
		auto function_name = StringUtil::Lower(function.FunctionName().GetIdentifierName());
		if (function_name != "element_id" && function_name != "vertices" && function_name != "edges") {
			continue;
		}
		auto &arguments = function.GetArguments();
		if (arguments.empty() || arguments[0].GetExpression().GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			continue;
		}
		auto &column_names = arguments[0].GetExpression().Cast<ColumnRefExpression>().ColumnNames();
		if (column_names.size() == 1) {
			plan.path_projections.insert(column_names[0].GetIdentifierName());
		}
	}
}

//! Whether [expression] contains a call of a path function on one of [path_variables]
static bool PGQContainsPathFunction(const ParsedExpression &expression, const case_insensitive_set_t &path_variables) {
	if (!PGQGetPathFunctionCall(expression, path_variables).function_name.empty()) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expression, [&](const ParsedExpression &child) {
		if (!found) {
			found = PGQContainsPathFunction(child, path_variables);
		}
	});
	return found;
}

bool PGQMatchFunction::DeferPathFunctions(SubPath &subpath, const MatchExpression &ref,
                                          CreatePropertyGraphInfo &pg_table, PathFindingOperatorPlan &plan) {
	// An ANY CHEAPEST path is searched by the SQL translation, which also rejects path_cost(p) of any other path.
	if (!plan.defer_path_functions || PGQIsCheapestPath(subpath.path_list)) {
		return false;
	}
	// The operator searches one quantified edge, so it answers the path functions of a path that is that edge
	// between its two vertices. A longer path keeps the SQL translation, which concatenates every segment.
	const idx_t single_edge_path_elements = 3;
	if (subpath.path_list.size() != single_edge_path_elements) {
		return false;
	}
	// A quantified edge the operator declines is searched by the SQL translation alone: its path functions are
	// translated now, so that the shortest-path CTE applies the quantifier and no second search is added for it.
	const idx_t path_edge_position = 1;
	auto quantified_edge = GetSubPath(subpath.path_list[path_edge_position]);
	if (quantified_edge && quantified_edge->upper > 1 && quantified_edge->path_list.size() == 1) {
		auto edge_element = GetPathElement(quantified_edge->path_list[0]);
		auto edge_table = edge_element ? pg_table.label_map.find(edge_element->label) : pg_table.label_map.end();
		if (edge_table != pg_table.label_map.end() &&
		    !PGQOperatorTakesEdge(plan, *quantified_edge, edge_element->match_type, *edge_table->second)) {
			return false;
		}
	}
	const case_insensitive_set_t path_variables {subpath.path_variable};
	bool has_path_function = false;
	for (auto &column : ref.column_list) {
		auto function_name = PGQGetPathFunctionCall(*column, path_variables).function_name;
		if (function_name == PGQ_PATH_COST_FUNCTION) {
			return false;
		}
		if (!function_name.empty()) {
			has_path_function = true;
		} else if (PGQContainsPathFunction(*column, path_variables)) {
			// The operator serves a path function that is a column of its own. Inside a larger expression it is
			// translated now, to the shortest-path CTE, which keeps the quantified edge with the SQL translation.
			return false;
		}
	}
	if (!has_path_function) {
		return false;
	}
	// Decided after the pattern is processed: the operator serves the subpath, or TranslateDeferredPathFunctions
	// expands the shortest-path CTE
	if (std::find(plan.deferred_subpaths.begin(), plan.deferred_subpaths.end(), &subpath) ==
	    plan.deferred_subpaths.end()) {
		plan.deferred_subpaths.push_back(&subpath);
	}
	return true;
}

void PGQMatchFunction::TranslateDeferredPathFunctions(MatchExpression &ref, CreatePropertyGraphInfo &pg_table,
                                                      unique_ptr<SelectNode> &final_select_node,
                                                      vector<unique_ptr<ParsedExpression>> &conditions,
                                                      PathFindingCSRs &csrs, PathFindingOperatorPlan &plan) {
	plan.defer_path_functions = false;
	for (auto *subpath : plan.deferred_subpaths) {
		auto uses_operator = plan.result && StringUtil::CIEquals(plan.result->path_variable, subpath->path_variable);
		if (!uses_operator) {
			CheckNamedSubpath(*subpath, ref, pg_table, final_select_node, conditions, csrs, plan);
		}
	}
}

void PGQMatchFunction::PlanPathFindingReach(PathFindingOperatorPlan &plan, const MatchExpression &ref,
                                            const vector<unique_ptr<ParsedExpression>> &conditions,
                                            const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                                            const OptionalMatches &optional_matches) {
	// Reach mode: the destination of the path-finding pattern is unbound or only filtered (no key lookup, no
	// further edge), the query does not project a path, and the destination is another element than the source.
	// The operator then emits [dst, len] per reached vertex and the destination table joins back in the outer query.
	// The conditions of an optional segment are not among [conditions], so a MATCH with one keeps the pair mode.
	auto &context = plan.context;
	if (!plan.result || !optional_matches.segments.empty() || !GetPathFindingReachOption(context)) {
		return;
	}
	auto &result = *plan.result;
	// A predicate on the destination (a key lookup or any other) keeps the pair mode: with few selected
	// destinations each search stops early in pair mode, while a reach runs to exhaustion and filters afterwards
	bool pinned = false;
	for (auto &condition : conditions) {
		if (condition &&
		    (PGQReferencesBinding(*condition, result.destination_binding) || PGQContainsSubquery(*condition))) {
			pinned = true;
		}
	}
	// In reach mode a column is computed either before the operator, without the destination table, or after it,
	// with nothing but the destination table. A column that needs both sides, or a subquery, whose references are
	// not known here, keeps the pair mode. The match number (a window function) counts the rows after the operator,
	// one per match, so it is a column of the second kind: with anything but the destination it needs both sides.
	for (auto &column : ref.column_list) {
		bool after_operator = PGQReferencesBinding(*column, result.destination_binding) || PGQContainsWindow(*column);
		if (PGQContainsSubquery(*column) ||
		    (after_operator && PGQReferencesOtherThan(*column, result.destination_binding))) {
			pinned = true;
		}
	}
	bool self_pattern =
	    result.source_expression && PGQReferencesBinding(*result.source_expression, result.destination_binding);
	if (!result.return_path && !pinned && !self_pattern && !result.destination_binding.empty() &&
	    alias_map.count(result.destination_binding)) {
		result.reach = true;
		plan.reach_binding = result.destination_binding;
		// The marker keeps its two endpoint arguments; the second repeats the source and is ignored
		result.destination_expression = result.source_expression->Copy();
		result.destination_expression->SetAlias(Identifier(PATH_FINDING_PAIR_DST));
	}
}

bool PGQMatchFunction::ProjectOperatorPathFunction(FunctionExpression &function, PathFindingOperatorPlan &plan,
                                                   vector<unique_ptr<ParsedExpression>> &final_column_list) {
	if (!plan.result) {
		return false;
	}
	auto &operator_result = *plan.result;
	const case_insensitive_set_t path_variables {operator_result.path_variable};
	auto call = PGQGetPathFunctionCall(function, path_variables);
	if (call.function_name.empty()) {
		return false;
	}
	// The operator runs once; the outer query derives the column from its result under this alias
	auto projection_alias = function.GetAlias().GetIdentifierName();
	if (projection_alias.empty()) {
		projection_alias = call.function_name + "(" + call.path_variable + ")";
	}
	operator_result.projected_aliases.emplace_back(projection_alias, call.function_name);
	final_column_list.push_back(
	    DuckPGQSQL::ParseExpression(call.function_name == "path_length" ? "NULL::BIGINT" : "NULL::BIGINT[]",
	                                projection_alias, "DuckPGQ MATCH path function placeholder"));
	return true;
}

//! The query that runs the operator: every column of [candidate_query], the pairs, and the operator's result for the
//! pair under operator_result.alias. Consumes the endpoint input of [operator_result].
static unique_ptr<SelectStatement> PGQOperatorQuery(PathFindingOperatorResult &operator_result,
                                                    unique_ptr<SelectStatement> candidate_query) {
	const string candidate_alias = "__duckpgq_candidate_pairs";
	const string pair_source_alias = PATH_FINDING_PAIR_SRC;
	const string pair_destination_alias = PATH_FINDING_PAIR_DST;

	// With a CSR index the marker has no endpoint input: the operator reads the index for its transaction
	bool use_index = !operator_result.endpoint_input;
	std::ostringstream path_length_sql;
	path_length_sql << (operator_result.reach         ? "reachoperator("
	                    : operator_result.return_path ? "shortestpathoperator("
	                                                  : "iterativelengthoperator(")
	                << DuckPGQSQL::Column(pair_source_alias, candidate_alias) << ", "
	                << DuckPGQSQL::Column(pair_destination_alias, candidate_alias) << ", ";
	if (!use_index) {
		path_length_sql << "struct_pack(src := "
		                << DuckPGQSQL::Column(string(PATH_FINDING_EDGE_SRC), operator_result.endpoint_alias)
		                << ", dst := "
		                << DuckPGQSQL::Column(string(PATH_FINDING_EDGE_DST), operator_result.endpoint_alias);
		if (operator_result.return_path) {
			path_length_sql << ", id := "
			                << DuckPGQSQL::Column(string(PATH_FINDING_EDGE_ID), operator_result.endpoint_alias);
		}
		path_length_sql << "), ";
	}
	path_length_sql << operator_result.vertex_count << "::BIGINT, " << operator_result.edge_count << "::BIGINT, "
	                << DuckPGQSQL::StringLiteral(operator_result.cache_key);
	bool bounded = operator_result.upper != NumericLimits<int64_t>::Maximum();
	if (bounded || operator_result.lower > 0) {
		// The operator stops expanding beyond the longest path the pattern accepts (0: no bound)
		path_length_sql << ", " << (bounded ? operator_result.upper : 0) << "::BIGINT";
	}
	if (operator_result.lower > 0) {
		// With a lower bound of 1 a vertex is matched with itself over the shortest cycle, not at length 0
		path_length_sql << ", " << operator_result.lower << "::BIGINT";
	}
	path_length_sql << ")";

	// The length is computed once under the hidden result alias; the outer query renames it to every projected alias
	std::ostringstream operator_query_sql;
	operator_query_sql << "SELECT " << DuckPGQSQL::Identifier(candidate_alias) << ".*, " << path_length_sql.str()
	                   << " AS " << DuckPGQSQL::Identifier(operator_result.alias);
	operator_query_sql << " FROM " << DuckPGQSQL::Identifier(candidate_alias);
	if (!use_index) {
		operator_query_sql << ", " << DuckPGQSQL::Identifier(operator_result.endpoint_alias);
	}
	auto operator_query = DuckPGQSQL::ParseSelect(operator_query_sql.str(), "DuckPGQ path-finding operator projection");
	auto &operator_select_node = operator_query->node->Cast<SelectNode>();
	if (use_index) {
		operator_select_node.from_table =
		    make_uniq<SubqueryRef>(std::move(candidate_query), Identifier(candidate_alias));
	} else {
		auto operator_from = make_uniq<JoinRef>(JoinRefType::CROSS);
		operator_from->left = make_uniq<SubqueryRef>(std::move(candidate_query), Identifier(candidate_alias));
		operator_from->right = std::move(operator_result.endpoint_input);
		operator_select_node.from_table = std::move(operator_from);
	}
	return operator_query;
}

unique_ptr<SelectNode> PGQMatchFunction::FinishPathFindingOperator(
    unique_ptr<SelectNode> final_select_node, vector<unique_ptr<ParsedExpression>> final_column_list,
    vector<unique_ptr<ParsedExpression>> &conditions, PathFindingOperatorPlan &plan) {
	auto &operator_result = *plan.result;
	const auto &reach_binding = plan.reach_binding;
	// Reach mode: predicates and projections on the destination move to the outer query, where the destination
	// table is joined on the reached vertex; every other projection gets a fixed alias so the outer query can
	// reproduce the column order
	vector<unique_ptr<ParsedExpression>> destination_conditions;
	struct ReachColumn {
		string alias;
		//! Set when the column is computed after the operator: it references the destination, or it is the match
		//! number, which numbers the rows the operator returns and not the sources it is given
		unique_ptr<ParsedExpression> destination_expression;
		bool uses_destination;
	};
	vector<ReachColumn> reach_columns;
	if (!reach_binding.empty()) {
		vector<unique_ptr<ParsedExpression>> kept;
		for (auto &condition : conditions) {
			if (condition && PGQReferencesBinding(*condition, reach_binding)) {
				destination_conditions.push_back(std::move(condition));
			} else {
				kept.push_back(std::move(condition));
			}
		}
		conditions = std::move(kept);
		vector<unique_ptr<ParsedExpression>> candidate_side;
		for (auto &column : final_column_list) {
			auto alias = PGQEnsureColumnAlias(*column);
			bool uses_destination = PGQReferencesBinding(*column, reach_binding);
			if (uses_destination || PGQContainsWindow(*column)) {
				reach_columns.push_back({alias, std::move(column), uses_destination});
			} else {
				reach_columns.push_back({alias, nullptr, false});
				candidate_side.push_back(std::move(column));
			}
		}
		final_column_list = std::move(candidate_side);
	}
	// Pair mode: the outer query computes the columns with a window function
	vector<string> window_input_aliases;
	vector<PGQOuterColumn> window_columns;
	if (reach_binding.empty()) {
		window_columns = PGQMoveWindowColumns(final_column_list, window_input_aliases);
	}

	final_select_node->where_clause = CreateWhereClause(conditions);
	vector<unique_ptr<ParsedExpression>> candidate_columns;
	candidate_columns.push_back(std::move(operator_result.source_expression));
	candidate_columns.push_back(std::move(operator_result.destination_expression));
	for (auto &column : final_column_list) {
		candidate_columns.push_back(std::move(column));
	}
	final_select_node->select_list = std::move(candidate_columns);

	auto candidate_query = make_uniq<SelectStatement>();
	candidate_query->node = std::move(final_select_node);
	const string pair_source_alias = PATH_FINDING_PAIR_SRC;
	const string pair_destination_alias = PATH_FINDING_PAIR_DST;

	auto operator_query = PGQOperatorQuery(operator_result, std::move(candidate_query));

	if (operator_result.reach) {
		// SELECT <columns in their original order> FROM pairs [JOIN destination ON join column = result[1]]
		// WHERE <destination predicates> AND result[2] BETWEEN lower AND upper
		auto result_column = DuckPGQSQL::Column(operator_result.alias, string(PATH_FINDING_PAIRS_ALIAS));
		auto length_sql = result_column + "[2]";
		std::ostringstream reach_sql;
		reach_sql << "SELECT ";
		bool first = true;
		for (auto &column : reach_columns) {
			reach_sql << (first ? "" : ", ");
			first = false;
			bool projected_length = false;
			for (auto &projected : operator_result.projected_aliases) {
				if (StringUtil::CIEquals(projected.first, column.alias) && projected.second == "path_length") {
					projected_length = true;
				}
			}
			if (projected_length) {
				reach_sql << length_sql;
			} else if (column.destination_expression) {
				reach_sql << column.destination_expression->ToString();
			} else {
				reach_sql << DuckPGQSQL::Column(column.alias, string(PATH_FINDING_PAIRS_ALIAS));
			}
			reach_sql << " AS " << DuckPGQSQL::Identifier(column.alias);
		}
		if (first) {
			reach_sql << length_sql << " AS " << DuckPGQSQL::Identifier(operator_result.alias);
		}
		reach_sql << " FROM " << DuckPGQSQL::Identifier(string(PATH_FINDING_PAIRS_ALIAS));
		bool join_destination =
		    !destination_conditions.empty() || std::any_of(reach_columns.begin(), reach_columns.end(),
		                                                   [](const ReachColumn &c) { return c.uses_destination; });
		if (join_destination) {
			reach_sql << " JOIN " << DuckPGQSQL::TableRef(*operator_result.destination_table, reach_binding)
			          << " ON CAST(" << DuckPGQSQL::Column(operator_result.destination_join_column, reach_binding)
			          << " AS BIGINT) = " << result_column << "[1]";
		}
		reach_sql << " WHERE ";
		for (auto &condition : destination_conditions) {
			reach_sql << "(" << condition->ToString() << ") AND ";
		}
		reach_sql << length_sql;
		if (operator_result.upper == NumericLimits<int64_t>::Maximum()) {
			reach_sql << " >= " << operator_result.lower;
		} else {
			reach_sql << " BETWEEN " << operator_result.lower << " AND " << operator_result.upper;
		}
		auto reach_query = DuckPGQSQL::ParseSelect(reach_sql.str(), "DuckPGQ reach result");
		auto &reach_select_node = reach_query->node->Cast<SelectNode>();
		// The parsed FROM is either the pairs subquery or a join of it with the destination table
		if (join_destination) {
			auto &join = reach_select_node.from_table->Cast<JoinRef>();
			join.left = make_uniq<SubqueryRef>(std::move(operator_query), Identifier(string(PATH_FINDING_PAIRS_ALIAS)));
		} else {
			reach_select_node.from_table =
			    make_uniq<SubqueryRef>(std::move(operator_query), Identifier(string(PATH_FINDING_PAIRS_ALIAS)));
		}
		return unique_ptr_cast<QueryNode, SelectNode>(std::move(reach_query->node));
	}

	std::ostringstream outer_query_sql;
	outer_query_sql << "SELECT * EXCLUDE (" << DuckPGQSQL::Identifier(pair_source_alias) << ", "
	                << DuckPGQSQL::Identifier(pair_destination_alias) << ", "
	                << DuckPGQSQL::Identifier(operator_result.alias);
	for (auto &input_alias : window_input_aliases) {
		outer_query_sql << ", " << DuckPGQSQL::Identifier(input_alias);
	}
	outer_query_sql << ")";
	// With a path result, the length is len(path) // 2 and vertices/edges are the even/odd positions
	const auto result_column = DuckPGQSQL::Column(operator_result.alias, string(PATH_FINDING_PAIRS_ALIAS));
	const auto length_expression = operator_result.return_path ? "(len(" + result_column + ") // 2)" : result_column;
	// The build route's path lists vertices by row id; duckpgq_path_vertex_keys turns them into keys
	auto with_vertex_keys = [&](const string &path, bool interleaved) {
		return PathWithVertexKeys(DuckPGQSQL::ParseExpression(path), operator_result.vertex_key_values, interleaved)
		    ->ToString();
	};
	bool has_projected_alias = false;
	for (auto &projected : operator_result.projected_aliases) {
		string expression = result_column;
		if (projected.second == "path_length") {
			expression = length_expression;
		} else if (projected.second == "vertices") {
			expression = with_vertex_keys("list_slice(" + result_column + ", 1, -1, 2)", false);
		} else if (projected.second == "element_id") {
			expression = with_vertex_keys(expression, true);
		} else if (projected.second == "edges") {
			expression = "list_slice(" + result_column + ", 2, -1, 2)";
		}
		outer_query_sql << (has_projected_alias ? ", " : " REPLACE (") << expression << " AS "
		                << DuckPGQSQL::Identifier(projected.first);
		has_projected_alias = true;
	}
	for (auto &window_column : window_columns) {
		outer_query_sql << (has_projected_alias ? ", " : " REPLACE (") << window_column.sql << " AS "
		                << DuckPGQSQL::Identifier(window_column.alias);
		has_projected_alias = true;
	}
	if (has_projected_alias) {
		outer_query_sql << ")";
	}
	outer_query_sql << " FROM " << DuckPGQSQL::Identifier(string(PATH_FINDING_PAIRS_ALIAS)) << " WHERE "
	                << length_expression;
	if (operator_result.upper == NumericLimits<int64_t>::Maximum()) {
		outer_query_sql << " >= " << operator_result.lower;
	} else {
		outer_query_sql << " BETWEEN " << operator_result.lower << " AND " << operator_result.upper;
	}
	auto outer_query = DuckPGQSQL::ParseSelect(outer_query_sql.str(), "DuckPGQ path-finding result filter");
	auto &outer_select_node = outer_query->node->Cast<SelectNode>();
	outer_select_node.from_table =
	    make_uniq<SubqueryRef>(std::move(operator_query), Identifier(string(PATH_FINDING_PAIRS_ALIAS)));
	return unique_ptr_cast<QueryNode, SelectNode>(std::move(outer_query->node));
}

} // namespace duckdb
