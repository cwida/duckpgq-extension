#include "duckpgq/core/functions/table/match_optional_segment.hpp"

#include "duckpgq/core/functions/table/match_edge_joins.hpp"

#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckdb/parser/tableref/joinref.hpp"

namespace duckdb {

bool PGQHasOptionalEdge(const vector<unique_ptr<PathReference>> &path_list) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = path_reference->Cast<SubPath>();
		if (subpath.optional || PGQHasOptionalEdge(subpath.path_list)) {
			return true;
		}
	}
	return false;
}

//! from_clause LEFT JOIN (<edge> JOIN <vertex> ON <edge-vertex keys>) ON <edge-prev keys> AND <segment conditions>
void PGQAppendOptionalSegment(OptionalMatchSegment &segment, unique_ptr<TableRef> &from_clause) {
	vector<unique_ptr<ParsedExpression>> inner_conditions;
	vector<unique_ptr<ParsedExpression>> outer_conditions;
	for (auto &vertex_alias : segment.vertex_joins.order) {
		// Conditions on the vertex before the optional edge join the segment to from_clause; the rest stay inside.
		auto &conditions = segment.prev_binding == vertex_alias ? outer_conditions : inner_conditions;
		for (auto &reference : segment.vertex_joins.entries[vertex_alias].edge_references) {
			conditions.push_back(CreateMatchJoinExpression(reference.vertex_keys, reference.edge_keys, vertex_alias,
			                                               reference.edge_alias));
		}
	}
	for (auto &condition : segment.conditions) {
		outer_conditions.push_back(std::move(condition));
	}
	auto right = std::move(segment.from_clause);
	for (auto &entry : segment.alias_map) {
		PGQAppendCrossJoin(right, DuckPGQSQL::ParseFromTableRef(DuckPGQSQL::TableRef(*entry.second, entry.first)));
	}
	// The segment always holds an edge and a vertex relation, so right is a join.
	auto &inner_join = right->Cast<JoinRef>();
	inner_join.ref_type = JoinRefType::REGULAR;
	inner_join.type = JoinType::INNER;
	inner_join.condition = PGQMatchFunction::CreateWhereClause(inner_conditions);

	auto join = make_uniq<JoinRef>(JoinRefType::REGULAR);
	join->type = JoinType::LEFT;
	join->left = std::move(from_clause);
	join->right = std::move(right);
	join->condition = PGQMatchFunction::CreateWhereClause(outer_conditions);
	from_clause = std::move(join);
}

void PGQMatchFunction::AddOptionalSegment(vector<unique_ptr<PathReference>> &path_list, idx_t edge_idx,
                                          const PathElement &prev_vertex_element,
                                          const shared_ptr<PropertyGraphTable> &prev_vertex_table,
                                          CreatePropertyGraphInfo &pg_table, int32_t &extra_alias_counter,
                                          VertexJoinMap &vertex_joins, OptionalMatches &optional_matches) {
	auto &edge_subpath = *GetSubPath(path_list[edge_idx]);
	if (edge_subpath.path_list.size() != 1 || !GetPathElement(edge_subpath.path_list[0])) {
		throw NotImplementedException("Subpath on an edge is not yet supported.");
	}
	auto &edge_element = *GetPathElement(edge_subpath.path_list[0]);
	// path_list alternates vertex, edge, vertex, ...: the vertex after the edge must be the last element.
	// Joins that continue from the optional vertex would have to be optional too; only a trailing edge is supported.
	const idx_t next_vertex_idx = edge_idx + 1;
	const bool edge_is_last_in_path = next_vertex_idx == path_list.size() - 1;
	if (!edge_is_last_in_path) {
		throw NotImplementedException("An edge quantified with ? must be the last edge of its path pattern. Start a "
		                              "separate path pattern from the vertex before it instead.");
	}
	OptionalMatchSegment segment;
	segment.prev_binding = Identifier(prev_vertex_element.variable_binding);
	PathElement *next_vertex_element = GetPathElement(path_list[next_vertex_idx]);
	if (!next_vertex_element) {
		auto next_vertex_subpath = GetSubPath(path_list[next_vertex_idx]);
		if (next_vertex_subpath->path_list.size() > 1) {
			throw NotImplementedException("Recursive patterns are not yet supported.");
		}
		if (next_vertex_subpath->where_clause) {
			segment.conditions.push_back(std::move(next_vertex_subpath->where_clause));
		}
		next_vertex_element = GetPathElement(next_vertex_subpath->path_list[0]);
	}
	if (next_vertex_element->match_type != PGQMatchType::MATCH_VERTEX) {
		throw BinderException("Vertex and edge patterns must be alternated.");
	}
	for (auto binding : {&edge_element.variable_binding, &next_vertex_element->variable_binding}) {
		if (optional_matches.binding_counts[*binding] > 1) {
			throw NotImplementedException("The variable %s of an edge quantified with ? or of the vertex after it "
			                              "cannot be used elsewhere in the pattern.",
			                              *binding);
		}
	}
	auto next_vertex_table = FindGraphTable(next_vertex_element->label, pg_table);
	CheckInheritance(next_vertex_table, next_vertex_element, segment.conditions);
	segment.alias_map[next_vertex_element->variable_binding] = next_vertex_table;

	if (edge_subpath.where_clause) {
		segment.conditions.push_back(std::move(edge_subpath.where_clause));
	}
	auto edge_table = FindGraphTable(edge_element.label, pg_table);
	CheckInheritance(edge_table, &edge_element, segment.conditions);
	AddEdgeJoins(edge_table, prev_vertex_table, next_vertex_table, edge_element.match_type,
	             edge_element.variable_binding, prev_vertex_element.variable_binding,
	             next_vertex_element->variable_binding, segment.vertex_joins, segment.alias_map, extra_alias_counter,
	             segment.from_clause);
	// The LEFT JOIN condition references the vertex before the edge by its key.
	vertex_joins.MarkRequired(prev_vertex_element.variable_binding);
	optional_matches.segments.push_back(std::move(segment));
}

} // namespace duckdb
