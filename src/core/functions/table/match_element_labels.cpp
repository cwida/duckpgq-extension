#include "duckpgq/core/functions/table/match_element_labels.hpp"

#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"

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

case_insensitive_map_t<shared_ptr<PropertyGraphTable>> PGQElementTables(vector<unique_ptr<PathPattern>> &path_patterns,
                                                                        const CreatePropertyGraphInfo &pg_table,
                                                                        bool &all_labels_known) {
	case_insensitive_map_t<shared_ptr<PropertyGraphTable>> element_tables;
	all_labels_known = true;
	for (auto &path_pattern : path_patterns) {
		vector<PathElement *> elements;
		PGQFlattenPathElements(path_pattern->path_elements, elements);
		for (auto *element : elements) {
			auto table = pg_table.label_map.find(element->label);
			if (table == pg_table.label_map.end()) {
				all_labels_known = false;
				continue;
			}
			element_tables[element->variable_binding] = table->second;
		}
	}
	return element_tables;
}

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

bool PGQSameVertexTable(const shared_ptr<PropertyGraphTable> &reference, const shared_ptr<PropertyGraphTable> &table) {
	return reference && reference->SameTableIdentity(*table);
}

string PGQSublabelCondition(const PropertyGraphTable &table, const string &label, const string &variable) {
	if (table.discriminator.empty()) {
		return string();
	}
	auto sublabel = std::find(table.sub_labels.begin(), table.sub_labels.end(), label);
	if (sublabel == table.sub_labels.end()) {
		return string();
	}
	auto bit = std::to_string(int64_t(1) << std::distance(table.sub_labels.begin(), sublabel));
	return "(" + DuckPGQSQL::Column(table.discriminator, variable) + " & " + bit + ") = " + bit;
}

bool PGQVariableIsLabel(const PathElement &element, const CreatePropertyGraphInfo &pg_table) {
	return !element.anonymous && pg_table.label_map.find(element.variable_binding) != pg_table.label_map.end();
}

// Whether a row of vertex_table can be the end of an edge of edge_table that an edge pattern with the given direction
// matches. vertex_is_next tells which end: the vertex pattern written after the edge pattern, or the one before it.
// other_table is the table of the vertex pattern at the other end, when it is known.
static bool PGQEdgeTableEndsAt(const PropertyGraphTable &edge_table, PGQMatchType direction, bool vertex_is_next,
                               const shared_ptr<PropertyGraphTable> &vertex_table,
                               const shared_ptr<PropertyGraphTable> &other_table) {
	bool is_source = PGQSameVertexTable(edge_table.source_pg_table, vertex_table) &&
	                 (!other_table || PGQSameVertexTable(edge_table.destination_pg_table, other_table));
	bool is_destination = PGQSameVertexTable(edge_table.destination_pg_table, vertex_table) &&
	                      (!other_table || PGQSameVertexTable(edge_table.source_pg_table, other_table));
	// An edge pointing right leaves the vertex before it and enters the vertex after it.
	bool forward = vertex_is_next ? is_destination : is_source;
	bool backward = vertex_is_next ? is_source : is_destination;
	switch (direction) {
	case PGQMatchType::MATCH_EDGE_RIGHT:
		return forward;
	case PGQMatchType::MATCH_EDGE_LEFT:
		return backward;
	case PGQMatchType::MATCH_EDGE_LEFT_RIGHT:
		// <-[]-> joins an edge in each direction.
		return forward && backward;
	default:
		return forward || backward;
	}
}

bool PGQEdgeTableConnects(const PropertyGraphTable &edge_table, PGQMatchType direction,
                          const shared_ptr<PropertyGraphTable> &prev_table,
                          const shared_ptr<PropertyGraphTable> &next_table) {
	return PGQEdgeTableEndsAt(edge_table, direction, true, next_table, prev_table);
}

bool PGQVerticesShareTable(const PathElement &prev_vertex, const PathElement &next_vertex,
                           const CreatePropertyGraphInfo &pg_table) {
	auto prev_entry = pg_table.label_map.find(prev_vertex.label);
	auto next_entry = pg_table.label_map.find(next_vertex.label);
	if (prev_entry == pg_table.label_map.end() || next_entry == pg_table.label_map.end()) {
		return true;
	}
	return prev_entry->second == next_entry->second;
}

bool PGQEdgeConnects(const PathElement &edge, const PathElement &prev_vertex, const PathElement &next_vertex,
                     const CreatePropertyGraphInfo &pg_table) {
	auto prev_entry = pg_table.label_map.find(prev_vertex.label);
	auto next_entry = pg_table.label_map.find(next_vertex.label);
	if (prev_entry == pg_table.label_map.end() || next_entry == pg_table.label_map.end()) {
		// An unknown label is reported by the translation.
		return true;
	}
	auto edge_label = edge.label.empty() && PGQVariableIsLabel(edge, pg_table) ? edge.variable_binding : edge.label;
	if (edge_label.empty()) {
		for (auto &edge_table : pg_table.edge_tables) {
			if (PGQEdgeTableConnects(*edge_table, edge.match_type, prev_entry->second, next_entry->second)) {
				return true;
			}
		}
		return false;
	}
	auto edge_entry = pg_table.label_map.find(edge_label);
	if (edge_entry == pg_table.label_map.end()) {
		return true;
	}
	return PGQEdgeTableConnects(*edge_entry->second, edge.match_type, prev_entry->second, next_entry->second);
}

static vector<Identifier> PGQMainLabels(const vector<shared_ptr<PropertyGraphTable>> &tables) {
	vector<Identifier> labels;
	for (auto &table : tables) {
		labels.push_back(table->main_label);
	}
	return labels;
}

// The vertex tables an unlabeled vertex variable can bind to, as far as the labelled edge patterns next to its
// occurrences tell.
struct PGQVertexCandidates {
	//! The labelled edge patterns next to the vertex; when empty, the edges tell nothing.
	vector<string> edges;
	//! The vertex tables that every edge pattern in edges can end at.
	vector<shared_ptr<PropertyGraphTable>> tables;
};

// The table that the label of [element] names, if it is a table of the given kind; empty for no label or an unknown
// one, which the path translation reports.
static shared_ptr<PropertyGraphTable> PGQLabelledTable(const PathElement &element, bool vertex_table,
                                                       const CreatePropertyGraphInfo &pg_table) {
	auto entry = pg_table.label_map.find(element.label);
	if (element.label.empty() || entry == pg_table.label_map.end() || entry->second->is_vertex_table != vertex_table) {
		return nullptr;
	}
	return entry->second;
}

// Narrow the candidates of the vertex pattern at position idx of elements by the edge pattern at edge_idx next to it
// and, when it has a label, by the vertex pattern at the other end of that edge. An unlabeled edge is resolved from
// its endpoints later and tells nothing here.
static void PGQNarrowVertexCandidates(PGQVertexCandidates &candidates, const vector<PathElement *> &elements, idx_t idx,
                                      idx_t edge_idx, const CreatePropertyGraphInfo &pg_table) {
	auto &edge = *elements[edge_idx];
	auto edge_table = PGQLabelledTable(edge, false, pg_table);
	if (!edge_table) {
		return;
	}
	bool vertex_is_next = edge_idx < idx;
	shared_ptr<PropertyGraphTable> other_table;
	if (vertex_is_next && edge_idx > 0) {
		other_table = PGQLabelledTable(*elements[edge_idx - 1], true, pg_table);
	} else if (!vertex_is_next && edge_idx + 1 < elements.size()) {
		other_table = PGQLabelledTable(*elements[edge_idx + 1], true, pg_table);
	}
	const auto &tables = candidates.edges.empty() ? pg_table.vertex_tables : candidates.tables;
	vector<shared_ptr<PropertyGraphTable>> fitting;
	for (auto &vertex_table : tables) {
		if (PGQEdgeTableEndsAt(*edge_table, edge.match_type, vertex_is_next, vertex_table, other_table)) {
			fitting.push_back(vertex_table);
		}
	}
	candidates.tables = std::move(fitting);
	candidates.edges.push_back(edge.ToString());
}

// Narrow the candidates of the vertex pattern at position idx of elements by the edge patterns before and after it.
static void PGQNarrowByAdjacentEdges(PGQVertexCandidates &candidates, const vector<PathElement *> &elements, idx_t idx,
                                     const CreatePropertyGraphInfo &pg_table) {
	if (idx > 0 && elements[idx - 1]->match_type != PGQMatchType::MATCH_VERTEX) {
		PGQNarrowVertexCandidates(candidates, elements, idx, idx - 1, pg_table);
	}
	if (idx + 1 < elements.size() && elements[idx + 1]->match_type != PGQMatchType::MATCH_VERTEX) {
		PGQNarrowVertexCandidates(candidates, elements, idx, idx + 1, pg_table);
	}
}

// An unlabeled vertex pattern binds to the only vertex table that the labelled edge patterns next to it can end at
// or, when there are none, to the only vertex table of the graph.
static string PGQResolveVertexLabel(const PathElement &vertex, const PGQVertexCandidates &candidates,
                                    const CreatePropertyGraphInfo &pg_table) {
	if (!candidates.edges.empty()) {
		auto edges = StringUtil::Join(candidates.edges, ", ");
		if (candidates.tables.empty()) {
			throw BinderException("Vertex pattern %s has no label and no vertex table of property graph %s is an "
			                      "endpoint of %s in that direction",
			                      vertex.ToString(), pg_table.property_graph_name, edges);
		}
		if (candidates.tables.size() > 1) {
			throw BinderException("Vertex pattern %s has no label and is ambiguous: vertex tables %s are all "
			                      "endpoints of %s; specify a label",
			                      vertex.ToString(), StringUtil::Join(PGQMainLabels(candidates.tables), ", "), edges);
		}
		return candidates.tables[0]->main_label.GetIdentifierName();
	}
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

// Give [element] the label of another occurrence of its variable or, in the historical DuckPGQ reading (a) == (a:a),
// its variable name when that is a label.
static void PGQTakeDeclaredLabel(PathElement &element, const case_insensitive_map_t<string> &declared_labels,
                                 const CreatePropertyGraphInfo &pg_table) {
	if (element.anonymous) {
		return;
	}
	auto declared = declared_labels.find(element.variable_binding);
	if (declared != declared_labels.end()) {
		element.label = declared->second;
		return;
	}
	if (PGQVariableIsLabel(element, pg_table)) {
		element.label = element.variable_binding;
	}
}

// The candidates of the vertex patterns of a MATCH that are still without a label. The occurrences of a variable
// denote one element (4.7.4), so the edge patterns next to all of them narrow its table together; an anonymous vertex
// is narrowed by its own edges only. All candidates are collected before any label is set, so only labels written or
// declared in the MATCH narrow them and the result does not depend on the order of the patterns.
struct PGQUnlabeledVertices {
	case_insensitive_map_t<PGQVertexCandidates> variable_candidates;
	vector<reference<PathElement>> variable_occurrences;
	vector<std::pair<reference<PathElement>, PGQVertexCandidates>> anonymous_candidates;

	PGQUnlabeledVertices(vector<vector<PathElement *>> &patterns, const CreatePropertyGraphInfo &pg_table) {
		for (auto &elements : patterns) {
			for (idx_t i = 0; i < elements.size(); i++) {
				auto &vertex = *elements[i];
				if (vertex.match_type != PGQMatchType::MATCH_VERTEX || !vertex.label.empty()) {
					continue;
				}
				if (vertex.anonymous) {
					anonymous_candidates.emplace_back(vertex, PGQVertexCandidates());
					PGQNarrowByAdjacentEdges(anonymous_candidates.back().second, elements, i, pg_table);
					continue;
				}
				PGQNarrowByAdjacentEdges(variable_candidates[vertex.variable_binding], elements, i, pg_table);
				variable_occurrences.push_back(vertex);
			}
		}
	}

	//! Whether some vertex has labelled edges next to it and no vertex table that all of them can end at.
	bool AnyWithoutTable() const {
		auto without_table = [](const PGQVertexCandidates &candidates) {
			return !candidates.edges.empty() && candidates.tables.empty();
		};
		for (auto &entry : variable_candidates) {
			if (without_table(entry.second)) {
				return true;
			}
		}
		for (auto &entry : anonymous_candidates) {
			if (without_table(entry.second)) {
				return true;
			}
		}
		return false;
	}

	//! Give every vertex its one candidate table, or throw a BinderException when it has none or more than one.
	void Resolve(const CreatePropertyGraphInfo &pg_table) {
		for (auto &vertex : variable_occurrences) {
			vertex.get().label =
			    PGQResolveVertexLabel(vertex.get(), variable_candidates[vertex.get().variable_binding], pg_table);
		}
		for (auto &entry : anonymous_candidates) {
			entry.first.get().label = PGQResolveVertexLabel(entry.first.get(), entry.second, pg_table);
		}
	}
};

// Resolve the edge patterns of one path pattern that are still without a label, from their resolved endpoints.
static void PGQResolveEdgeLabels(vector<PathElement *> &elements, CreatePropertyGraphInfo &pg_table) {
	for (idx_t i = 0; i < elements.size(); i++) {
		auto element = elements[i];
		if (element->match_type == PGQMatchType::MATCH_VERTEX || !element->label.empty()) {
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

// Element patterns without a label (10.6: the label is optional in the <element pattern filler>). Every element binds
// to exactly one table, so a pattern that could bind to more than one is ambiguous. A label declared for the variable
// comes first; then vertices are resolved, from the labelled edges next to them, and last the edges, from the tables
// of their endpoints.
// The element patterns of each path pattern, those without a label given the label declared for their variable.
static vector<vector<PathElement *>> PGQTakeDeclaredLabels(vector<unique_ptr<PathPattern>> &path_patterns,
                                                           CreatePropertyGraphInfo &pg_table) {
	const auto declared_labels = PGQDeclaredLabels(path_patterns, pg_table);
	vector<vector<PathElement *>> patterns;
	for (auto &path_pattern : path_patterns) {
		patterns.emplace_back();
		PGQFlattenPathElements(path_pattern->path_elements, patterns.back());
		for (auto element : patterns.back()) {
			if (element->label.empty()) {
				PGQTakeDeclaredLabel(*element, declared_labels, pg_table);
			}
		}
	}
	return patterns;
}

void PGQResolveElementLabels(vector<unique_ptr<PathPattern>> &path_patterns, CreatePropertyGraphInfo &pg_table) {
	auto patterns = PGQTakeDeclaredLabels(path_patterns, pg_table);
	PGQUnlabeledVertices(patterns, pg_table).Resolve(pg_table);
	for (auto &elements : patterns) {
		PGQResolveEdgeLabels(elements, pg_table);
	}
}

bool PGQTryResolveVertexLabels(vector<unique_ptr<PathPattern>> &path_patterns, CreatePropertyGraphInfo &pg_table) {
	auto patterns = PGQTakeDeclaredLabels(path_patterns, pg_table);
	PGQUnlabeledVertices vertices(patterns, pg_table);
	if (vertices.AnyWithoutTable()) {
		return false;
	}
	vertices.Resolve(pg_table);
	return true;
}

// The rows of its table that the labels of the edge pattern [element] select, as SQL over the edge variable; empty when
// one of them is the table's main label. A label disjunction reaches this point with the labels that name this table
// only, see PGQExpandLabelDisjunctions; the edge matches a row that has any of them, as in CheckInheritance.
static string PGQSublabelFilter(const PathElement &element, const PropertyGraphTable &table) {
	vector<string> labels = element.label_disjunction;
	if (labels.empty()) {
		labels.push_back(element.label);
	}
	vector<string> conditions;
	for (auto &label : labels) {
		if (table.main_label == label) {
			return string();
		}
		auto condition = PGQSublabelCondition(table, label, element.variable_binding);
		if (condition.empty()) {
			// A label that is neither the main label nor a sublabel is reported by the path translation.
			return string();
		}
		conditions.push_back(std::move(condition));
	}
	return conditions.size() == 1 ? conditions[0] : "(" + StringUtil::Join(conditions, " OR ") + ")";
}

// The path translation applies a sublabel through CheckInheritance: for every vertex, for a bare edge and for an edge
// quantified with ?. It does not for an edge pattern with a WHERE or another quantifier, which is a single-element
// subpath, so there the sublabel was ignored. Its filter is added to the WHERE of that subpath instead, which makes
// it a join condition for a single edge and restricts the edges of the CSR under a quantifier.
void PGQApplyEdgeSublabelFilters(vector<unique_ptr<PathReference>> &path_list, CreatePropertyGraphInfo &pg_table) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = path_reference->Cast<SubPath>();
		bool single_element = subpath.path_list.size() == 1 &&
		                      subpath.path_list[0]->path_reference_type == PGQPathReferenceType::PATH_ELEMENT;
		if (!single_element) {
			PGQApplyEdgeSublabelFilters(subpath.path_list, pg_table);
			continue;
		}
		auto &element = subpath.path_list[0]->Cast<PathElement>();
		auto table = pg_table.label_map.find(element.label);
		if (element.match_type == PGQMatchType::MATCH_VERTEX || subpath.optional || table == pg_table.label_map.end()) {
			continue;
		}
		auto filter = PGQSublabelFilter(element, *table->second);
		if (filter.empty()) {
			continue;
		}
		auto condition = DuckPGQSQL::ParseExpression(filter);
		if (subpath.where_clause) {
			subpath.where_clause = make_uniq<ConjunctionExpression>(
			    ExpressionType::CONJUNCTION_AND, std::move(subpath.where_clause), std::move(condition));
		} else {
			subpath.where_clause = std::move(condition);
		}
	}
}

shared_ptr<PropertyGraphTable> PGQMatchFunction::FindGraphTable(const string &label,
                                                                CreatePropertyGraphInfo &pg_table) {
	const auto graph_table_entry = pg_table.label_map.find(label);
	if (graph_table_entry == pg_table.label_map.end()) {
		throw Exception(ExceptionType::BINDER,
		                "The label " + label + " is not registered in property graph " + pg_table.property_graph_name);
	}

	return graph_table_entry->second;
}

void PGQMatchFunction::CheckInheritance(const shared_ptr<PropertyGraphTable> &tableref, PathElement *element,
                                        vector<unique_ptr<ParsedExpression>> &conditions) {
	// A label disjunction reaches this point with the labels that name this table only, see PGQExpandLabelDisjunctions;
	// the element matches a row that has any of them.
	vector<string> labels = element->label_disjunction;
	if (labels.empty()) {
		labels.push_back(element->label);
	}
	for (auto &label : labels) {
		if (tableref->main_label == label) {
			return;
		}
	}
	vector<string> label_conditions;
	for (auto &label : labels) {
		auto condition = PGQSublabelCondition(*tableref, label, element->variable_binding);
		if (condition.empty()) {
			throw BinderException("Label %s is not a sublabel of %s", label, tableref->main_label.GetIdentifierName());
		}
		label_conditions.push_back(std::move(condition));
	}
	auto condition =
	    label_conditions.size() == 1 ? label_conditions[0] : "(" + StringUtil::Join(label_conditions, " OR ") + ")";
	conditions.push_back(DuckPGQSQL::ParseExpression(condition));
}

} // namespace duckdb
