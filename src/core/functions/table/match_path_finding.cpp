#include "duckpgq/core/functions/table/match_path_finding.hpp"

#include "duckpgq/core/functions/table/match_cheapest_path.hpp"
#include "duckpgq/core/functions/table/match_edge_joins.hpp"
#include "duckpgq/core/functions/table/match_element_labels.hpp"
#include "duckpgq/core/functions/table/match_endpoint_conditions.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq_state.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"

namespace duckdb {

// The number of vertices of the path-finding CSR of edge_table, as a SELECT query. See PathFindingVertexCountSQL for
// an edge table between two different vertex tables.
static string PGQPathFindingVertexCount(const PropertyGraphTable &edge_table, const string &binding) {
	if (IsSameGraphVertexReference(edge_table)) {
		return DuckPGQSQL::CountTable(*edge_table.source_pg_table, binding, edge_table.source_pk[0]);
	}
	return PathFindingVertexCountSQL(edge_table);
}

// The id in the path-finding CSR of edge_table of the vertex bound to binding, a row of vertex_table.
static string PGQPathFindingVertexId(const PropertyGraphTable &edge_table,
                                     const shared_ptr<PropertyGraphTable> &vertex_table, const string &binding) {
	auto rowid = DuckPGQSQL::Column(string("rowid"), binding);
	if (IsSameGraphVertexReference(edge_table) || PGQSameVertexTable(edge_table.source_pg_table, vertex_table)) {
		return rowid;
	}
	if (PGQSameVertexTable(edge_table.destination_pg_table, vertex_table)) {
		return "add(" + rowid + ", (" + PathFindingSourceCountSQL(edge_table) + "))";
	}
	throw BinderException("Vertex table %s is neither the source nor the destination of edge table %s",
	                      vertex_table->table_name.GetIdentifierName(), edge_table.table_name.GetIdentifierName());
}

void PGQCheckQuantifiedEdgeRefs(ParsedExpression &expression, const string &edge_binding, const string &clause) {
	if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &column_names = expression.Cast<ColumnRefExpression>().ColumnNames();
		if (column_names.size() > 1 && !StringUtil::CIEquals(column_names[0].GetIdentifierName(), edge_binding)) {
			throw NotImplementedException("The %s of the quantified edge %s can only reference the properties "
			                              "of %s, not %s.",
			                              clause, edge_binding, edge_binding, column_names[0].GetIdentifierName());
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](ParsedExpression &child) { PGQCheckQuantifiedEdgeRefs(child, edge_binding, clause); });
}

// The WHERE of a quantified edge, -[e WHERE ...]->*, holds for every edge of the walk, so the CSR the walk is searched
// in is built from the edges that satisfy it. Returns that WHERE as SQL over [edge_binding], empty without one.
static string PGQQuantifiedEdgeFilter(SubPath &edge_subpath, const string &edge_binding) {
	if (!edge_subpath.where_clause) {
		return string();
	}
	PGQCheckQuantifiedEdgeRefs(*edge_subpath.where_clause, edge_binding, "WHERE clause");
	return edge_subpath.where_clause->ToString();
}

PathFindingCSR &PGQMatchFunction::GetPathFindingCSR(PathFindingCSRs &csrs, unique_ptr<SelectNode> &select_node,
                                                    const shared_ptr<PropertyGraphTable> &edge_table, bool directed,
                                                    const string &src_binding, const string &edge_binding,
                                                    const string &dst_binding, SubPath &edge_subpath) {
	auto edge_filter = PGQQuantifiedEdgeFilter(edge_subpath, edge_binding);
	PGQEdgeCost cost;
	if (edge_subpath.cost) {
		cost = PGQBindEdgeCost(csrs.context, *edge_table, edge_binding, *edge_subpath.cost);
		edge_filter = edge_filter.empty() ? cost.filter_sql : "(" + edge_filter + ") AND " + cost.filter_sql;
	}
	for (auto &csr : csrs.csrs) {
		if (csr.edge_table == edge_table && csr.directed == directed && csr.edge_filter == edge_filter &&
		    csr.weight_sql == cost.weight_sql) {
			return csr;
		}
	}
	PathFindingCSR csr;
	csr.edge_table = edge_table;
	csr.directed = directed;
	csr.edge_filter = edge_filter;
	csr.weight_sql = cost.weight_sql;
	csr.integer_weights = cost.integer_weights;
	if (!csr.weight_sql.empty() && (!directed || !IsSameGraphVertexReference(*edge_table))) {
		throw InternalException("A weighted path-finding CSR must be directed over one vertex table");
	}
	const auto edge_query = CSRFilteredEdgesSQL(*edge_table, edge_binding, edge_filter);
	csr.csr_id = csrs.state.NextCSRId();
	// The CTE and alias names are scoped to this MATCH, so they are numbered per MATCH.
	const auto local_index = csrs.csrs.size();
	csr.cte_name = "cte" + std::to_string(local_index + 1);
	csr.count_alias = local_index == 0 ? string("__x") : "__x" + std::to_string(local_index);
	unique_ptr<CommonTableExpressionInfo> cte;
	if (!IsSameGraphVertexReference(*edge_table)) {
		// One vertex numbering over both vertex tables, see PathFindingVertexCountSQL.
		cte = directed ? CreateDirectedHeterogeneousCSRCTE(edge_table, src_binding, edge_binding, dst_binding,
		                                                   csr.csr_id, edge_query)
		               : CreateUndirectedHeterogeneousCSRCTE(edge_table, select_node, csr.csr_id, edge_query);
	} else if (directed) {
		cte = CreateDirectedCSRCTE(edge_table, src_binding, edge_binding, dst_binding, csr.csr_id, edge_query,
		                           csr.weight_sql);
	} else {
		// Adds the edges CTE it reads from to select_node first, so that it precedes this CTE.
		cte = CreateUndirectedCSRCTE(edge_table, select_node, csr.csr_id, edge_query);
	}
	select_node->cte_map.map[Identifier(csr.cte_name)] = std::move(cte);
	csrs.csrs.push_back(std::move(csr));
	return csrs.csrs.back();
}

// The condition that a walk along the quantified edge subpath, within its bounds, leads from prev_binding to
// next_binding in csr.
static unique_ptr<ParsedExpression> PGQPathQuantifierCondition(const string &prev_binding, const string &next_binding,
                                                               const shared_ptr<PropertyGraphTable> &prev_table,
                                                               const shared_ptr<PropertyGraphTable> &next_table,
                                                               const shared_ptr<PropertyGraphTable> &edge_table,
                                                               const SubPath &subpath, const PathFindingCSR &csr) {
	const auto vertex_count = PGQPathFindingVertexCount(*edge_table, prev_binding);
	const auto prev_id = PGQPathFindingVertexId(*edge_table, prev_table, prev_binding);
	const auto next_id = PGQPathFindingVertexId(*edge_table, next_table, next_binding);
	std::ostringstream expression;
	if (subpath.lower > 0) {
		// The shortest path may be shorter than the lower bound while a longer walk fits: ask for a walk within the
		// bounds instead of filtering on the shortest length. Only its length is computed, no path is built.
		expression << "iterativelengthbounded(" << csr.csr_id << ", (" << vertex_count << "), " << prev_id << ", "
		           << next_id << ", add(" << DuckPGQSQL::CSRCountColumn(csr.count_alias) << ", " << subpath.lower
		           << "), " << subpath.upper << ") IS NOT NULL";
		return DuckPGQSQL::ParseExpression(expression.str());
	}
	expression << "add(" << DuckPGQSQL::CSRCountColumn(csr.count_alias) << ", iterativelength(" << csr.csr_id << ", ("
	           << vertex_count << "), " << prev_id << ", " << next_id << "))";
	if (subpath.upper == NumericLimits<int64_t>::Maximum()) {
		expression << " >= " << subpath.lower;
		return DuckPGQSQL::ParseExpression(expression.str());
	}
	expression << " BETWEEN " << subpath.lower << " AND " << subpath.upper;
	return DuckPGQSQL::ParseExpression(expression.str());
}

// The CTE that computes the shortest path along the quantified edge edge_subpath of a named path, between the
// vertices of previous_vertex_element and next_vertex_element, as rowid lists with their endpoints.
static unique_ptr<CommonTableExpressionInfo>
PGQShortestPathCTE(CreatePropertyGraphInfo &pg_table, const SubPath &edge_subpath,
                   const PathElement &previous_vertex_element, const PathElement &next_vertex_element,
                   vector<unique_ptr<ParsedExpression>> &path_finding_conditions, const PathFindingCSR &csr) {
	auto edge_element = PGQMatchFunction::GetPathElement(edge_subpath.path_list[0]);
	auto edge_table = PGQMatchFunction::FindGraphTable(edge_element->label, pg_table);

	// With a lower bound the shortest path may be shorter than allowed (a source reaches itself in zero steps), so
	// shortestpathbounded() builds the shortest walk within the bounds instead. The filter from
	// PGQPathQuantifierCondition (iterativelengthbounded, which builds no path) drops the pairs without such a walk
	// first, so the path is built once, for the pairs that remain.
	const bool bounded = edge_subpath.lower > 0;
	const bool heterogeneous = !IsSameGraphVertexReference(*edge_table);
	// Over an edge table between two different vertex tables the endpoints can come from either table (in both
	// orders for an undirected edge), so take them from the vertex patterns.
	const auto previous_vertex_table = heterogeneous
	                                       ? PGQMatchFunction::FindGraphTable(previous_vertex_element.label, pg_table)
	                                       : edge_table->source_pg_table;
	const auto next_vertex_table = heterogeneous ? PGQMatchFunction::FindGraphTable(next_vertex_element.label, pg_table)
	                                             : edge_table->destination_pg_table;
	const auto &previous_binding = previous_vertex_element.variable_binding;
	const auto &next_binding = next_vertex_element.variable_binding;
	// (prev)<-[e]-(next) is (next)-[e]->(prev): search the directed CSR from next to prev, and reverse the path that
	// is found so that it still reads from prev to next.
	const bool reversed = edge_element->match_type == PGQMatchType::MATCH_EDGE_LEFT;
	const auto &from_binding = reversed ? next_binding : previous_binding;
	const auto &to_binding = reversed ? previous_binding : next_binding;
	const auto &from_table = reversed ? next_vertex_table : previous_vertex_table;
	const auto &to_table = reversed ? previous_vertex_table : next_vertex_table;
	path_finding_conditions.push_back(
	    PGQPathQuantifierCondition(from_binding, to_binding, from_table, to_table, edge_table, edge_subpath, csr));

	std::ostringstream path;
	path << (bounded ? "shortestpathbounded(" : "shortestpath(") << csr.csr_id << ", ("
	     << PGQPathFindingVertexCount(*edge_table, previous_binding) << "), "
	     << PGQPathFindingVertexId(*edge_table, from_table, from_binding) << ", "
	     << PGQPathFindingVertexId(*edge_table, to_table, to_binding);
	if (bounded) {
		// Adding the CSR count column (always 0) makes the call depend on the CSR CTE, which must run first.
		path << ", add(" << DuckPGQSQL::CSRCountColumn(csr.count_alias) << ", " << edge_subpath.lower << "), "
		     << edge_subpath.upper;
	}
	path << ")";

	std::ostringstream query;
	query << "SELECT " << (reversed ? "list_reverse(" : "");
	if (heterogeneous) {
		// The path lists CSR vertex ids at the odd positions; give the destination vertices their own rowids back.
		const auto offset = DuckPGQSQL::Column(string("__pgq_offset"), string("__pgq_offset"));
		query << "list_transform(" << path.str()
		      << ", lambda __pgq_element, __pgq_index: CASE WHEN __pgq_index % 2 = 1 AND __pgq_element >= " << offset
		      << " THEN __pgq_element - " << offset << " ELSE __pgq_element END)";
	} else {
		query << path.str();
	}
	query << (reversed ? ")" : "") << " AS path, " << DuckPGQSQL::Column(string("rowid"), previous_binding)
	      << " AS src_rowid, " << DuckPGQSQL::Column(string("rowid"), next_binding) << " AS dst_rowid FROM "
	      << DuckPGQSQL::TableRef(*previous_vertex_table, previous_binding) << " CROSS JOIN "
	      << DuckPGQSQL::TableRef(*next_vertex_table, next_binding) << " CROSS JOIN "
	      << DuckPGQSQL::CSRCountTableRef(csr.cte_name, csr.count_alias);
	if (heterogeneous) {
		query << " CROSS JOIN (SELECT (" << PathFindingSourceCountSQL(*edge_table)
		      << ") AS __pgq_offset) AS __pgq_offset";
	}

	auto select_statement = DuckPGQSQL::ParseSelect(query.str());
	select_statement->node->Cast<SelectNode>().where_clause =
	    PGQMatchFunction::CreateWhereClause(path_finding_conditions);
	auto cte_info = make_uniq<CommonTableExpressionInfo>();
	cte_info->query_node = std::move(select_statement->node);
	return cte_info;
}

unique_ptr<ParsedExpression> PGQRowidList(vector<unique_ptr<ParsedExpression>> rowids) {
	const auto empty = rowids.empty();
	auto list = make_uniq<FunctionExpression>("list_value", std::move(rowids));
	if (empty) {
		return make_uniq<CastExpression>(LogicalType::LIST(LogicalType::BIGINT), std::move(list));
	}
	return std::move(list);
}

void PGQPathRowids::AppendRowid(unique_ptr<ParsedExpression> rowid) {
	rowids.push_back(std::move(rowid));
}

void PGQPathRowids::AppendSearchedPath(unique_ptr<ParsedExpression> path) {
	// The path list repeats the vertex before the searched edge, which ends the rowids or the previous list.
	if (rowids.empty()) {
		vector<unique_ptr<ParsedExpression>> pop_front_children;
		pop_front_children.push_back(std::move(path));
		lists.push_back(make_uniq<FunctionExpression>("array_pop_front", std::move(pop_front_children)));
		return;
	}
	rowids.pop_back();
	FlushRowids();
	lists.push_back(std::move(path));
}

void PGQPathRowids::FlushRowids() {
	if (rowids.empty()) {
		return;
	}
	lists.push_back(PGQRowidList(std::move(rowids)));
	rowids.clear();
}

vector<unique_ptr<ParsedExpression>> PGQPathRowids::TakeRowidColumns() {
	D_ASSERT(IsFixedLength());
	auto columns = std::move(rowids);
	rowids.clear();
	return columns;
}

unique_ptr<ParsedExpression> PGQPathRowids::TakeList() {
	FlushRowids();
	if (lists.size() == 1) {
		auto list = std::move(lists[0]);
		lists.clear();
		return list;
	}
	return make_uniq<FunctionExpression>("list_concat", std::move(lists));
}

// Adds the shortest-path CTE of the searched edge [edge_binding], joined to the vertices before and after it, and
// returns its name.
static string PGQAddShortestPathCTE(PathFindingCSRs &csrs, unique_ptr<SelectNode> &final_select_node,
                                    CreatePropertyGraphInfo &pg_table, const SubPath &edge_subpath,
                                    const string &edge_binding, const PathElement &previous_vertex_element,
                                    const PathElement &next_vertex_element,
                                    vector<unique_ptr<ParsedExpression>> &path_finding_conditions,
                                    const PathFindingCSR &csr, vector<unique_ptr<ParsedExpression>> &conditions) {
	const auto shortest_path_idx = csrs.shortest_path_ctes.size();
	auto shortest_path_cte_name =
	    PGQ_SHORTEST_PATH_CTE + (shortest_path_idx == 0 ? string() : std::to_string(shortest_path_idx));
	csrs.shortest_path_ctes[edge_binding] = shortest_path_cte_name;
	final_select_node->cte_map.map[Identifier(shortest_path_cte_name)] = PGQShortestPathCTE(
	    pg_table, edge_subpath, previous_vertex_element, next_vertex_element, path_finding_conditions, csr);
	PGQAppendCrossJoin(final_select_node->from_table, DuckPGQSQL::ParseFromTableRef(shortest_path_cte_name));

	conditions.push_back(make_uniq<ComparisonExpression>(
	    ExpressionType::COMPARE_EQUAL, CreateColumnRefExpression(string("src_rowid"), shortest_path_cte_name),
	    CreateColumnRefExpression(string("rowid"), previous_vertex_element.variable_binding)));
	conditions.push_back(make_uniq<ComparisonExpression>(
	    ExpressionType::COMPARE_EQUAL, CreateColumnRefExpression(string("dst_rowid"), shortest_path_cte_name),
	    CreateColumnRefExpression(string("rowid"), next_vertex_element.variable_binding)));
	return shortest_path_cte_name;
}

// Appends the path along the searched edge edge_subpath, which its shortest-path CTE computes, to path_rowids. Every
// searched edge of a path gets its own CTE; a second call for the same path (element_id and path_length of one path,
// say) reuses it. The CTE takes over the WHERE of the vertex patterns around the edge, whose subpaths are null when
// they have none, and what the WHERE of original_ref says about these vertices alone.
static void PGQAppendSearchedEdge(PGQPathRowids &path_rowids, SubPath &edge_subpath,
                                  const PathElement &previous_vertex_element,
                                  optional_ptr<SubPath> previous_vertex_subpath, const PathElement &next_vertex_element,
                                  optional_ptr<SubPath> next_vertex_subpath, MatchExpression &original_ref,
                                  CreatePropertyGraphInfo &pg_table, unique_ptr<SelectNode> &final_select_node,
                                  vector<unique_ptr<ParsedExpression>> &conditions, PathFindingCSRs &csrs) {
	auto edge_element = PGQMatchFunction::GetPathElement(edge_subpath.path_list[0]);
	auto existing_cte = csrs.shortest_path_ctes.find(edge_element->variable_binding);
	if (existing_cte != csrs.shortest_path_ctes.end()) {
		path_rowids.AppendSearchedPath(CreateColumnRefExpression(string("path"), existing_cte->second));
		return;
	}
	if (edge_element->match_type == PGQMatchType::MATCH_EDGE_LEFT_RIGHT) {
		throw NotImplementedException("Cannot do shortest path for edge type %s", "MATCH_EDGE_LEFT_RIGHT");
	}
	vector<unique_ptr<ParsedExpression>> path_finding_conditions;
	if (previous_vertex_subpath && previous_vertex_subpath->where_clause) {
		path_finding_conditions.push_back(std::move(previous_vertex_subpath->where_clause));
	}
	if (next_vertex_subpath && next_vertex_subpath->where_clause) {
		path_finding_conditions.push_back(std::move(next_vertex_subpath->where_clause));
	}
	PGQTakeEndpointConditions(csrs.context, original_ref, pg_table, previous_vertex_element.variable_binding,
	                          edge_element->variable_binding, next_vertex_element.variable_binding,
	                          path_finding_conditions);
	// A left-pointing edge is searched from the next vertex to the previous one, as in AddPathFinding.
	const bool reversed = edge_element->match_type == PGQMatchType::MATCH_EDGE_LEFT;
	const auto &csr = PGQMatchFunction::GetPathFindingCSR(
	    csrs, final_select_node, PGQMatchFunction::FindGraphTable(edge_element->label, pg_table),
	    edge_element->match_type != PGQMatchType::MATCH_EDGE_ANY,
	    reversed ? next_vertex_element.variable_binding : previous_vertex_element.variable_binding,
	    edge_element->variable_binding,
	    reversed ? previous_vertex_element.variable_binding : next_vertex_element.variable_binding, edge_subpath);
	const auto shortest_path_cte_name =
	    PGQAddShortestPathCTE(csrs, final_select_node, pg_table, edge_subpath, edge_element->variable_binding,
	                          previous_vertex_element, next_vertex_element, path_finding_conditions, csr, conditions);
	path_rowids.AppendSearchedPath(CreateColumnRefExpression(string("path"), shortest_path_cte_name));
}

PGQPathRowids PGQMatchFunction::CreatePathRowids(vector<unique_ptr<PathReference>> &path_list,
                                                 MatchExpression &original_ref, CreatePropertyGraphInfo &pg_table,
                                                 unique_ptr<SelectNode> &final_select_node,
                                                 vector<unique_ptr<ParsedExpression>> &conditions,
                                                 PathFindingCSRs &csrs) {
	PGQPathRowids path_rowids;
	auto previous_vertex_element = GetPathElement(path_list[0]);
	SubPath *previous_vertex_subpath = nullptr; // NOLINT
	if (!previous_vertex_element) {
		// We hit a vertex element with a WHERE, but we only care about the rowid
		// here
		// In the future this might be a recursive path pattern
		previous_vertex_subpath = reinterpret_cast<SubPath *>(path_list[0].get());
		previous_vertex_element = GetPathElement(previous_vertex_subpath->path_list[0]);
	}
	path_rowids.AppendRowid(CreateColumnRefExpression(string("rowid"), previous_vertex_element->variable_binding));

	for (idx_t idx_i = 1; idx_i < path_list.size(); idx_i = idx_i + 2) {
		auto next_vertex_element = GetPathElement(path_list[idx_i + 1]);
		SubPath *next_vertex_subpath = nullptr; // NOLINT
		if (!next_vertex_element) {
			next_vertex_subpath = reinterpret_cast<SubPath *>(path_list[idx_i + 1].get());
			next_vertex_element = GetPathElement(next_vertex_subpath->path_list[0]);
		}

		auto edge_element = GetPathElement(path_list[idx_i]);
		if (!edge_element) {
			auto edge_subpath = reinterpret_cast<SubPath *>(path_list[idx_i].get());
			if (edge_subpath->upper > 1) {
				PGQAppendSearchedEdge(path_rowids, *edge_subpath, *previous_vertex_element, previous_vertex_subpath,
				                      *next_vertex_element, next_vertex_subpath, original_ref, pg_table,
				                      final_select_node, conditions, csrs);
				// Set next vertex to be previous
				previous_vertex_element = next_vertex_element;
				previous_vertex_subpath = next_vertex_subpath;
				continue;
			}
			// A previous call for the same path (element_id and path_length, say) may have moved the clauses already.
			if (previous_vertex_subpath && previous_vertex_subpath->where_clause) {
				conditions.push_back(std::move(previous_vertex_subpath->where_clause));
			}
			if (next_vertex_subpath && next_vertex_subpath->where_clause) {
				conditions.push_back(std::move(next_vertex_subpath->where_clause));
			}
			edge_element = GetPathElement(edge_subpath->path_list[0]);
			if (edge_subpath->upper == 0) {
				// {0,0} traverses no edge: the path stays at the previous vertex, which is also the next one.
				previous_vertex_element = next_vertex_element;
				previous_vertex_subpath = next_vertex_subpath;
				continue;
			}
		}
		path_rowids.AppendRowid(CreateColumnRefExpression(string("rowid"), edge_element->variable_binding));
		path_rowids.AppendRowid(CreateColumnRefExpression(string("rowid"), next_vertex_element->variable_binding));
		previous_vertex_element = next_vertex_element;
		previous_vertex_subpath = next_vertex_subpath;
	}
	return path_rowids;
}

void PGQMatchFunction::AddPathFinding(
    unique_ptr<SelectNode> &select_node, vector<unique_ptr<ParsedExpression>> &conditions, const string &prev_binding,
    const string &edge_binding, const string &next_binding, const shared_ptr<PropertyGraphTable> &prev_table,
    const shared_ptr<PropertyGraphTable> &next_table, const shared_ptr<PropertyGraphTable> &edge_table,
    CreatePropertyGraphInfo &pg_table, SubPath *subpath, PGQMatchType edge_type, VertexJoinMap &vertex_joins,
    PathFindingCSRs &csrs, PathFindingOperatorPlan &operator_plan) {
	// Path-finding needs the endpoint tables for their row ids and the CSR; never eliminate them.
	vertex_joins.MarkRequired(prev_binding);
	vertex_joins.MarkRequired(next_binding);
	if (edge_type == PGQMatchType::MATCH_EDGE_LEFT_RIGHT) {
		throw NotImplementedException("Cannot do shortest path for edge type %s", "MATCH_EDGE_LEFT_RIGHT");
	}
	if (subpath->cost) {
		// ANY CHEAPEST: the endpoints are connected when the cheapest walk between them has a cost.
		conditions.push_back(
		    make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL,
		                                  CheapestPathCost(csrs, select_node, edge_table, edge_type, prev_binding,
		                                                   edge_binding, next_binding, *subpath)));
		return;
	}
	// A shortest-path CTE of a named path already applies the quantifier to this edge; otherwise the path-finding
	// operator takes the edge when it can.
	if (csrs.shortest_path_ctes.find(edge_binding) == csrs.shortest_path_ctes.end() &&
	    PlanPathFindingOperator(prev_binding, next_binding, edge_table, pg_table, *subpath, edge_type, operator_plan)) {
		return;
	}
	// (prev)<-[e]-(next) is (next)-[e]->(prev): search the directed CSR from next to prev.
	const bool reversed = edge_type == PGQMatchType::MATCH_EDGE_LEFT;
	const auto &src_binding = reversed ? next_binding : prev_binding;
	const auto &dst_binding = reversed ? prev_binding : next_binding;
	const auto &src_table = reversed ? next_table : prev_table;
	const auto &dst_table = reversed ? prev_table : next_table;
	//! START
	//! FROM (SELECT count(cte<n>.temp) * 0 as __pgq_csr_count from cte<n>) __x<n>
	auto &csr = GetPathFindingCSR(csrs, select_node, edge_table, edge_type != PGQMatchType::MATCH_EDGE_ANY, src_binding,
	                              edge_binding, dst_binding, *subpath);
	if (csrs.shortest_path_ctes.find(edge_binding) != csrs.shortest_path_ctes.end()) {
		// A shortest-path CTE of a named path already applies the quantifier to this edge.
		return;
	}
	if (!csr.joined_in_main_query) {
		PGQAppendCrossJoin(select_node->from_table,
		                   DuckPGQSQL::ParseSubqueryRef(DuckPGQSQL::CSRCountQuery(csr.cte_name), csr.count_alias));
		csr.joined_in_main_query = true;
	}
	//! END
	//! FROM (SELECT count(cte<n>.temp) * 0 as __pgq_csr_count from cte<n>) __x<n>

	//! START
	//! WHERE __x<n>.__pgq_csr_count + iterativelength(<csr_id>, (SELECT count(c.id)
	//!       from dst c, a.rowid, b.rowid) between lower and upper
	conditions.push_back(
	    PGQPathQuantifierCondition(src_binding, dst_binding, src_table, dst_table, edge_table, *subpath, csr));
	//! END
	//! WHERE __x<n>.__pgq_csr_count + iterativelength(<csr_id>, (SELECT count(s.id)
	//! from src s, a.rowid, b.rowid) between lower and upper
}

} // namespace duckdb
