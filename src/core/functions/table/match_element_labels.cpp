#include "duckpgq/core/functions/table/match_element_labels.hpp"

#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

void PGQFlattenPathElements(vector<unique_ptr<PathReference>> &path_list, vector<PathElement *> &elements) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
			elements.push_back(reinterpret_cast<PathElement *>(path_reference.get()));
		} else {
			PGQFlattenPathElements(reinterpret_cast<SubPath *>(path_reference.get())->path_list, elements);
		}
	}
}

bool PGQSameVertexTable(const shared_ptr<PropertyGraphTable> &reference, const shared_ptr<PropertyGraphTable> &table) {
	return reference && reference->SameTableIdentity(*table);
}

bool PGQVariableIsLabel(const PathElement &element, const CreatePropertyGraphInfo &pg_table) {
	return !element.anonymous && pg_table.label_map.find(element.variable_binding) != pg_table.label_map.end();
}

bool PGQEdgeTableConnects(const PropertyGraphTable &edge_table, PGQMatchType direction,
                          const shared_ptr<PropertyGraphTable> &prev_table,
                          const shared_ptr<PropertyGraphTable> &next_table) {
	bool forward = PGQSameVertexTable(edge_table.source_pg_table, prev_table) &&
	               PGQSameVertexTable(edge_table.destination_pg_table, next_table);
	bool backward = PGQSameVertexTable(edge_table.source_pg_table, next_table) &&
	                PGQSameVertexTable(edge_table.destination_pg_table, prev_table);
	switch (direction) {
	case PGQMatchType::MATCH_EDGE_RIGHT:
		return forward;
	case PGQMatchType::MATCH_EDGE_LEFT:
		return backward;
	default:
		return forward || backward;
	}
}

static vector<Identifier> PGQMainLabels(const vector<shared_ptr<PropertyGraphTable>> &tables) {
	vector<Identifier> labels;
	for (auto &table : tables) {
		labels.push_back(table->main_label);
	}
	return labels;
}

// An unlabeled vertex pattern binds to the only vertex table of the graph.
static string PGQResolveVertexLabel(const PathElement &vertex, const CreatePropertyGraphInfo &pg_table) {
	if (pg_table.vertex_tables.size() != 1) {
		throw BinderException("Vertex pattern %s has no label and property graph %s has %s vertex tables (%s); "
		                      "specify a label",
		                      vertex.ToString(), pg_table.property_graph_name,
		                      std::to_string(pg_table.vertex_tables.size()),
		                      StringUtil::Join(PGQMainLabels(pg_table.vertex_tables), ", "));
	}
	return pg_table.vertex_tables[0]->main_label.GetIdentifierName();
}

// An unlabeled edge pattern binds to the only edge table that connects the tables of its (already resolved) endpoint
// vertex patterns.
static string PGQResolveEdgeLabel(const PathElement &edge, const PathElement &prev_vertex,
                                  const PathElement &next_vertex, CreatePropertyGraphInfo &pg_table) {
	auto prev_table = PGQMatchFunction::FindGraphTable(prev_vertex.label, pg_table);
	auto next_table = PGQMatchFunction::FindGraphTable(next_vertex.label, pg_table);
	vector<shared_ptr<PropertyGraphTable>> candidates;
	for (auto &edge_table : pg_table.edge_tables) {
		if (PGQEdgeTableConnects(*edge_table, edge.match_type, prev_table, next_table)) {
			candidates.push_back(edge_table);
		}
	}
	if (candidates.empty()) {
		throw BinderException("Edge pattern %s has no label and no edge table of property graph %s connects %s "
		                      "and %s in that direction",
		                      edge.ToString(), pg_table.property_graph_name, prev_vertex.label, next_vertex.label);
	}
	if (candidates.size() > 1) {
		throw BinderException("Edge pattern %s has no label and is ambiguous: edge tables %s all connect %s and %s; "
		                      "specify a label",
		                      edge.ToString(), StringUtil::Join(PGQMainLabels(candidates), ", "), prev_vertex.label,
		                      next_vertex.label);
	}
	return candidates[0]->main_label.GetIdentifierName();
}

// The label each variable of the MATCH is declared with. A variable that occurs more than once denotes the same
// element (4.7.4), so an occurrence without a label takes the label of a labelled occurrence, and the labels of all
// occurrences must belong to one table.
static case_insensitive_map_t<string> PGQDeclaredLabels(vector<unique_ptr<PathPattern>> &path_patterns,
                                                        CreatePropertyGraphInfo &pg_table) {
	case_insensitive_map_t<string> declared;
	for (auto &path_pattern : path_patterns) {
		vector<PathElement *> elements;
		PGQFlattenPathElements(path_pattern->path_elements, elements);
		for (auto element : elements) {
			if (element->anonymous || element->label.empty()) {
				continue;
			}
			auto existing = declared.find(element->variable_binding);
			if (existing == declared.end()) {
				declared[element->variable_binding] = element->label;
				continue;
			}
			auto previous = pg_table.label_map.find(existing->second);
			auto current = pg_table.label_map.find(element->label);
			// An unknown label is reported by the path translation.
			if (previous != pg_table.label_map.end() && current != pg_table.label_map.end() &&
			    !previous->second->SameTableIdentity(*current->second)) {
				throw BinderException("Variable %s is declared with labels %s and %s, which belong to different tables",
				                      element->variable_binding, existing->second, element->label);
			}
		}
	}
	return declared;
}

// Whether [element] got its label from another occurrence of its variable or, in the historical DuckPGQ reading
// (a) == (a:a), from its variable name.
static bool PGQTakeDeclaredLabel(PathElement &element, const case_insensitive_map_t<string> &declared_labels,
                                 const CreatePropertyGraphInfo &pg_table) {
	if (element.anonymous) {
		return false;
	}
	auto declared = declared_labels.find(element.variable_binding);
	if (declared != declared_labels.end()) {
		element.label = declared->second;
		return true;
	}
	if (PGQVariableIsLabel(element, pg_table)) {
		element.label = element.variable_binding;
		return true;
	}
	return false;
}

// Resolve the element patterns without a label of one path pattern (10.6: the label is optional in the <element
// pattern filler>). Every element binds to exactly one table, so a pattern that could bind to more than one is
// ambiguous. Vertices are resolved first, because an unlabeled edge is resolved from the tables of its endpoints.
static void PGQResolvePathPatternLabels(PathPattern &path_pattern, CreatePropertyGraphInfo &pg_table,
                                        const case_insensitive_map_t<string> &declared_labels) {
	vector<PathElement *> elements;
	PGQFlattenPathElements(path_pattern.path_elements, elements);
	for (auto element : elements) {
		if (element->match_type != PGQMatchType::MATCH_VERTEX || !element->label.empty()) {
			continue;
		}
		if (!PGQTakeDeclaredLabel(*element, declared_labels, pg_table)) {
			element->label = PGQResolveVertexLabel(*element, pg_table);
		}
	}
	for (idx_t i = 0; i < elements.size(); i++) {
		auto element = elements[i];
		if (element->match_type == PGQMatchType::MATCH_VERTEX || !element->label.empty()) {
			continue;
		}
		if (PGQTakeDeclaredLabel(*element, declared_labels, pg_table)) {
			continue;
		}
		bool between_vertices = i > 0 && i + 1 < elements.size() &&
		                        elements[i - 1]->match_type == PGQMatchType::MATCH_VERTEX &&
		                        elements[i + 1]->match_type == PGQMatchType::MATCH_VERTEX;
		if (!between_vertices) {
			throw BinderException("Vertex and edge patterns must be alternated.");
		}
		element->label = PGQResolveEdgeLabel(*element, *elements[i - 1], *elements[i + 1], pg_table);
	}
}

void PGQResolveElementLabels(vector<unique_ptr<PathPattern>> &path_patterns, CreatePropertyGraphInfo &pg_table) {
	const auto declared_labels = PGQDeclaredLabels(path_patterns, pg_table);
	for (auto &path_pattern : path_patterns) {
		PGQResolvePathPatternLabels(*path_pattern, pg_table, declared_labels);
	}
}

} // namespace duckdb
