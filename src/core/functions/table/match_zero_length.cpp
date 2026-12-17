#include "duckpgq/core/functions/table/match_zero_length.hpp"

#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/functions/table/match_element_labels.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/tableref/joinref.hpp"

namespace duckdb {

namespace {

//! An edge quantified with {0,1} and the vertex patterns before and after it.
struct PGQZeroOrOneEdge {
	reference<SubPath> edge;
	//! The vertices; null when the neighbour is not a single vertex pattern, which the translation rejects.
	optional_ptr<PathElement> prev_vertex;
	optional_ptr<PathElement> next_vertex;
	//! Whether the path pattern has the ANY SHORTEST selector.
	bool shortest;
};

//! The edge pattern of a subpath that holds one edge pattern only, as a quantified edge does.
optional_ptr<PathElement> PGQQuantifiedEdge(SubPath &subpath) {
	if (subpath.path_list.size() != 1) {
		return nullptr;
	}
	auto element = PGQMatchFunction::GetPathElement(subpath.path_list[0]);
	if (!element || element->match_type == PGQMatchType::MATCH_VERTEX) {
		return nullptr;
	}
	return element;
}

//! The vertex pattern at path_list[idx], which may be wrapped in a subpath with its WHERE.
optional_ptr<PathElement> PGQVertexPattern(vector<unique_ptr<PathReference>> &path_list, idx_t idx) {
	auto element = PGQMatchFunction::GetPathElement(path_list[idx]);
	if (!element) {
		auto &subpath = *PGQMatchFunction::GetSubPath(path_list[idx]);
		if (subpath.path_list.size() != 1) {
			return nullptr;
		}
		element = PGQMatchFunction::GetPathElement(subpath.path_list[0]);
	}
	if (!element || element->match_type != PGQMatchType::MATCH_VERTEX) {
		return nullptr;
	}
	return element;
}

//! Collects the edges quantified with {0,1}, and with {0,0} too when with_zero_length is set.
void PGQCollectZeroOrOneEdges(vector<unique_ptr<PathReference>> &path_list, bool shortest, bool with_zero_length,
                              vector<PGQZeroOrOneEdge> &edges) {
	for (idx_t idx = 0; idx < path_list.size(); idx++) {
		auto subpath = PGQMatchFunction::GetSubPath(path_list[idx]);
		if (!subpath) {
			continue;
		}
		if (subpath->path_list.size() > 1) {
			PGQCollectZeroOrOneEdges(subpath->path_list, shortest, with_zero_length, edges);
			continue;
		}
		// ? is an optional edge, translated into a LEFT JOIN; an edge at either end of the list is rejected later.
		const bool upper_fits = subpath->upper == 1 || (with_zero_length && subpath->upper == 0);
		const bool zero_or_one = subpath->lower == 0 && upper_fits && !subpath->optional;
		if (!zero_or_one || !PGQQuantifiedEdge(*subpath) || idx == 0 || idx + 1 >= path_list.size()) {
			continue;
		}
		edges.push_back(PGQZeroOrOneEdge {*subpath, PGQVertexPattern(path_list, idx - 1),
		                                  PGQVertexPattern(path_list, idx + 1), shortest});
	}
}

vector<PGQZeroOrOneEdge> PGQCollectZeroOrOneEdges(MatchExpression &match, bool with_zero_length = false) {
	vector<PGQZeroOrOneEdge> edges;
	for (auto &path_pattern : match.path_patterns) {
		PGQCollectZeroOrOneEdges(path_pattern->path_elements, path_pattern->shortest, with_zero_length, edges);
	}
	return edges;
}

//! Whether the vertices of the edge can be bound to rows of tables that the edge connects, when it is taken once, or
//! to the same row, when it is taken zero times.
bool PGQZeroOrOneEdgeConnects(const PGQZeroOrOneEdge &edge, bool taken, const CreatePropertyGraphInfo &pg_table) {
	if (!edge.prev_vertex || !edge.next_vertex) {
		return true;
	}
	if (!taken) {
		return PGQVerticesShareTable(*edge.prev_vertex, *edge.next_vertex, pg_table);
	}
	return PGQEdgeConnects(*PGQQuantifiedEdge(edge.edge.get()), *edge.prev_vertex, *edge.next_vertex, pg_table);
}

void PGQAddCondition(MatchExpression &match, unique_ptr<ParsedExpression> condition) {
	if (!match.where_clause) {
		match.where_clause = std::move(condition);
		return;
	}
	match.where_clause = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
	                                                      std::move(match.where_clause), std::move(condition));
}

// Under ANY SHORTEST, a walk that takes the edge from a vertex back to itself is longer than the one that takes it zero
// times and continues the same way, so the branch that takes the edge leaves out such walks.
void PGQExcludeLongerWalk(MatchExpression &match, const PGQZeroOrOneEdge &edge) {
	if (!edge.shortest || !edge.prev_vertex || !edge.next_vertex) {
		return;
	}
	PGQAddCondition(
	    match, DuckPGQSQL::ParseExpression("element_id(" + DuckPGQSQL::Identifier(edge.prev_vertex->variable_binding) +
	                                           ") <> element_id(" +
	                                           DuckPGQSQL::Identifier(edge.next_vertex->variable_binding) + ")",
	                                       "DuckPGQ {0,1} edge under ANY SHORTEST"));
}

idx_t PGQZeroOrOneBranchCount(vector<unique_ptr<MatchExpression>> &branches) {
	idx_t total = 0;
	for (auto &branch : branches) {
		const auto edge_count = PGQCollectZeroOrOneEdges(*branch).size();
		idx_t variant_count = 1;
		for (idx_t edge_idx = 0; edge_idx < edge_count && variant_count <= PGQ_MAX_MATCH_BRANCHES; edge_idx++) {
			variant_count *= 2;
		}
		total += variant_count;
		if (total > PGQ_MAX_MATCH_BRANCHES) {
			throw NotImplementedException("The edges quantified with {0,1} and the label disjunctions of the pattern "
			                              "need more than %llu translations",
			                              PGQ_MAX_MATCH_BRANCHES);
		}
	}
	return total;
}

void PGQCollectZeroLengthEdges(vector<unique_ptr<PathReference>> &path_list, vector<reference<PathElement>> &edges) {
	for (auto &path_reference : path_list) {
		auto subpath = PGQMatchFunction::GetSubPath(path_reference);
		if (!subpath) {
			continue;
		}
		auto edge = PGQQuantifiedEdge(*subpath);
		if (!edge) {
			PGQCollectZeroLengthEdges(subpath->path_list, edges);
			continue;
		}
		if (subpath->upper == 0) {
			edges.push_back(*edge);
		}
	}
}

} // namespace

reference_set_t<PathElement> PGQZeroLengthEdgePatterns(MatchExpression &match) {
	reference_set_t<PathElement> result;
	for (auto &edge : PGQCollectZeroOrOneEdges(match, true)) {
		result.insert(*PGQQuantifiedEdge(edge.edge.get()));
	}
	return result;
}

vector<unique_ptr<MatchExpression>> PGQExpandZeroOrOneEdges(vector<unique_ptr<MatchExpression>> branches,
                                                            const CreatePropertyGraphInfo &pg_table) {
	vector<unique_ptr<MatchExpression>> result;
	result.reserve(PGQZeroOrOneBranchCount(branches));
	for (auto &branch : branches) {
		const auto edge_count = PGQCollectZeroOrOneEdges(*branch).size();
		if (edge_count == 0) {
			result.push_back(std::move(branch));
			continue;
		}
		// Bit i of the variant says whether edge i is taken zero times; variant 0 takes every edge, so that its columns
		// come first in the union by name.
		const idx_t variant_count = idx_t(1) << edge_count;
		vector<unique_ptr<MatchExpression>> connected;
		vector<unique_ptr<MatchExpression>> unconnected;
		for (idx_t variant = 0; variant < variant_count; variant++) {
			auto variant_match = unique_ptr_cast<ParsedExpression, MatchExpression>(branch->Copy());
			auto edges = PGQCollectZeroOrOneEdges(*variant_match);
			bool connects = true;
			for (idx_t edge_idx = 0; edge_idx < edges.size(); edge_idx++) {
				const bool taken = !((variant >> edge_idx) & 1);
				connects = connects && PGQZeroOrOneEdgeConnects(edges[edge_idx], taken, pg_table);
				if (taken) {
					PGQExcludeLongerWalk(*variant_match, edges[edge_idx]);
				} else {
					edges[edge_idx].edge.get().upper = 0;
				}
			}
			(connects ? connected : unconnected).push_back(std::move(variant_match));
		}
		// A variant whose vertex tables its edges cannot connect matches no rows and is left out. When no variant
		// connects, all are translated, so that the translation reports the pattern as it does for a single branch.
		auto &kept = connected.empty() ? unconnected : connected;
		for (auto &variant_match : kept) {
			result.push_back(std::move(variant_match));
		}
	}
	return result;
}

void PGQBindZeroLengthEdges(vector<unique_ptr<PathPattern>> &path_patterns,
                            const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                            CreatePropertyGraphInfo &pg_table, unique_ptr<TableRef> &from_clause) {
	vector<reference<PathElement>> edges;
	for (auto &path_pattern : path_patterns) {
		PGQCollectZeroLengthEdges(path_pattern->path_elements, edges);
	}
	case_insensitive_set_t bound;
	for (auto &edge_ref : edges) {
		auto &edge = edge_ref.get();
		if (alias_map.count(edge.variable_binding) || !bound.insert(edge.variable_binding).second) {
			continue;
		}
		if (!from_clause) {
			throw InternalException("A {0,0} edge needs the vertex it starts from in the FROM clause");
		}
		//! from_clause LEFT JOIN <edge table> <edge variable> ON false. DuckDB plans it as a cross product with one row
		//! of nulls and does not scan the edge table.
		auto join = make_uniq<JoinRef>(JoinRefType::REGULAR);
		join->type = JoinType::LEFT;
		join->left = std::move(from_clause);
		join->right = DuckPGQSQL::ParseFromTableRef(
		    DuckPGQSQL::TableRef(*PGQMatchFunction::FindGraphTable(edge.label, pg_table), edge.variable_binding));
		join->condition = ConstantExpression::Boolean(false);
		from_clause = std::move(join);
	}
}

} // namespace duckdb
