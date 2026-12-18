#include "duckpgq/core/functions/table/match_label_disjunctions.hpp"

#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/functions/table/match_element_labels.hpp"
#include "duckpgq/core/functions/table/match_zero_length.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"

namespace duckdb {

namespace {

// The labels of a label disjunction that name one element table, in the order written.
struct PGQLabelGroup {
	shared_ptr<PropertyGraphTable> table;
	vector<string> labels;
};

// An element variable with a label disjunction A|B|...: the label expression as written and its labels grouped by
// element table.
struct PGQDisjunctionVariable {
	vector<string> label_disjunction;
	vector<PGQLabelGroup> groups;
};

void PGQSetLabels(PathElement &element, const PGQLabelGroup &group) {
	element.label = group.labels[0];
	element.label_disjunction.clear();
	if (group.labels.size() > 1) {
		element.label_disjunction = group.labels;
	}
}

void PGQCheckNoDisjunction(PathReference &path_reference, const string &message) {
	if (path_reference.path_reference_type == PGQPathReferenceType::SUBPATH) {
		for (auto &child : reinterpret_cast<SubPath &>(path_reference).path_list) {
			PGQCheckNoDisjunction(*child, message);
		}
		return;
	}
	auto &element = reinterpret_cast<PathElement &>(path_reference);
	if (!element.label_disjunction.empty()) {
		throw NotImplementedException(message, element.ToString());
	}
}

// Whether every edge of the branch can connect the tables its endpoint vertices are bound to. A combination of element
// tables that no edge table connects matches no rows. An edge that may be taken zero times also connects two vertices
// of one table.
bool PGQBranchConnects(MatchExpression &branch, const CreatePropertyGraphInfo &pg_table) {
	auto zero_length_edges = PGQZeroLengthEdgePatterns(branch);
	for (auto &path_pattern : branch.path_patterns) {
		vector<PathElement *> elements;
		PGQFlattenPathElements(path_pattern->path_elements, elements);
		for (idx_t i = 1; i + 1 < elements.size(); i++) {
			auto &edge = *elements[i];
			auto &prev_vertex = *elements[i - 1];
			auto &next_vertex = *elements[i + 1];
			if (edge.match_type == PGQMatchType::MATCH_VERTEX || prev_vertex.match_type != PGQMatchType::MATCH_VERTEX ||
			    next_vertex.match_type != PGQMatchType::MATCH_VERTEX) {
				continue;
			}
			if (PGQEdgeConnects(edge, prev_vertex, next_vertex, pg_table)) {
				continue;
			}
			if (!zero_length_edges.count(edge) || !PGQVerticesShareTable(prev_vertex, next_vertex, pg_table)) {
				return false;
			}
		}
	}
	return true;
}

// In one branch, a property reference <variable>.<property> whose variable is bound to a table without that property,
// while another table of its label disjunction has it, is the null value (SQL/PGQ 11.26).
void PGQNullMissingProperties(unique_ptr<ParsedExpression> &expression,
                              const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &branch_tables,
                              const case_insensitive_map_t<PGQDisjunctionVariable> &variables, bool selected) {
	if (!expression) {
		return;
	}
	if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &column_names = expression->Cast<ColumnRefExpression>().ColumnNames();
		if (column_names.size() != 2) {
			return;
		}
		auto variable = column_names[0].GetIdentifierName();
		auto branch_table = branch_tables.find(variable);
		if (branch_table == branch_tables.end() || branch_table->second->FindPropertyColumn(column_names[1])) {
			return;
		}
		bool known = false;
		for (auto &group : variables.at(variable).groups) {
			known = known || group.table->FindPropertyColumn(column_names[1]);
		}
		if (!known) {
			return;
		}
		auto alias = expression->HasAlias() ? expression->GetAlias() : column_names[1];
		expression = ConstantExpression::Null();
		if (selected) {
			expression->SetAlias(alias);
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(*expression, [&](unique_ptr<ParsedExpression> &child) {
		PGQNullMissingProperties(child, branch_tables, variables, false);
	});
}

void PGQNullMissingProperties(vector<unique_ptr<PathReference>> &path_list,
                              const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &branch_tables,
                              const case_insensitive_map_t<PGQDisjunctionVariable> &variables) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = reinterpret_cast<SubPath &>(*path_reference);
		PGQNullMissingProperties(subpath.where_clause, branch_tables, variables, false);
		PGQNullMissingProperties(subpath.path_list, branch_tables, variables);
	}
}

} // namespace

// A label disjunction that names several element tables is translated as one MATCH per table, so it cannot occur
// where the rows of the element are not independent of each other: on a quantified edge, whose path may mix edges of
// the tables, and on an edge quantified with ? and the vertex after it, which are LEFT JOINed.
void PGQCheckDisjunctionPositions(vector<unique_ptr<PathReference>> &path_list) {
	for (idx_t i = 0; i < path_list.size(); i++) {
		if (path_list[i]->path_reference_type != PGQPathReferenceType::SUBPATH) {
			continue;
		}
		auto &subpath = reinterpret_cast<SubPath &>(*path_list[i]);
		bool quantified = subpath.lower != 1 || subpath.upper != 1 || subpath.optional;
		if (!quantified) {
			PGQCheckDisjunctionPositions(subpath.path_list);
			continue;
		}
		PGQCheckNoDisjunction(subpath, "Label disjunction on the quantified edge %s is not supported yet");
		if (subpath.optional && i + 1 < path_list.size()) {
			PGQCheckNoDisjunction(
			    *path_list[i + 1],
			    "Label disjunction on the vertex %s after an edge quantified with ? is not supported yet");
		}
	}
}

// Label disjunctions (10.8 <label disjunction>, `(a:A|B)`): an element matches the rows of every element table one of
// its labels names. Labels of one table stay together on the element and are checked by CheckInheritance. When the
// labels of an element variable name several tables, the MATCH is copied once per combination of tables of these
// variables and returned as branches, whose translations are unioned. Combinations that no edge table connects are
// left out. Returns no branches when every element binds to one table; ref is then updated in place.
vector<unique_ptr<MatchExpression>> PGQExpandLabelDisjunctions(MatchExpression &ref,
                                                               CreatePropertyGraphInfo &pg_table) {
	vector<PathElement *> elements;
	for (auto &path_pattern : ref.path_patterns) {
		PGQFlattenPathElements(path_pattern->path_elements, elements);
	}
	case_insensitive_map_t<PGQDisjunctionVariable> variables;
	vector<string> variable_order;
	for (auto *element : elements) {
		if (element->label_disjunction.empty()) {
			continue;
		}
		auto entry = variables.find(element->variable_binding);
		if (entry != variables.end()) {
			if (entry->second.label_disjunction != element->label_disjunction) {
				throw NotImplementedException("Element variable %s is used with different label expressions; repeat "
				                              "the same label disjunction",
				                              element->variable_binding);
			}
			continue;
		}
		PGQDisjunctionVariable variable;
		variable.label_disjunction = element->label_disjunction;
		for (auto &label : element->label_disjunction) {
			auto table = PGQMatchFunction::FindGraphTable(label, pg_table);
			auto group = std::find_if(variable.groups.begin(), variable.groups.end(),
			                          [&](const PGQLabelGroup &candidate) { return candidate.table == table; });
			if (group == variable.groups.end()) {
				variable.groups.push_back(PGQLabelGroup {table, {label}});
			} else if (std::find(group->labels.begin(), group->labels.end(), label) == group->labels.end()) {
				group->labels.push_back(label);
			}
		}
		variables[element->variable_binding] = std::move(variable);
		variable_order.push_back(element->variable_binding);
	}
	if (variables.empty()) {
		return {};
	}
	for (auto *element : elements) {
		if (element->label_disjunction.empty() && !element->label.empty() &&
		    variables.count(element->variable_binding)) {
			throw NotImplementedException("Element variable %s is used with different label expressions; repeat the "
			                              "same label disjunction",
			                              element->variable_binding);
		}
	}
	idx_t combination_count = 1;
	for (auto &variable : variable_order) {
		combination_count *= variables[variable].groups.size();
		if (combination_count > PGQ_MAX_MATCH_BRANCHES) {
			throw NotImplementedException("The label disjunctions of the pattern combine more than %llu element tables",
			                              PGQ_MAX_MATCH_BRANCHES);
		}
	}
	if (combination_count == 1) {
		for (auto *element : elements) {
			auto entry = variables.find(element->variable_binding);
			if (entry != variables.end()) {
				PGQSetLabels(*element, entry->second.groups[0]);
			}
		}
		return {};
	}

	vector<unique_ptr<MatchExpression>> branches;
	for (idx_t combination = 0; combination < combination_count; combination++) {
		case_insensitive_map_t<shared_ptr<PropertyGraphTable>> branch_tables;
		case_insensitive_map_t<const PGQLabelGroup *> branch_groups;
		auto remainder = combination;
		for (auto &variable_name : variable_order) {
			auto &groups = variables[variable_name].groups;
			auto &group = groups[remainder % groups.size()];
			remainder /= groups.size();
			branch_tables[variable_name] = group.table;
			branch_groups[variable_name] = &group;
		}
		auto branch = unique_ptr_cast<ParsedExpression, MatchExpression>(ref.Copy());
		vector<PathElement *> branch_elements;
		for (auto &path_pattern : branch->path_patterns) {
			PGQFlattenPathElements(path_pattern->path_elements, branch_elements);
		}
		for (auto *element : branch_elements) {
			auto group = branch_groups.find(element->variable_binding);
			if (group != branch_groups.end()) {
				PGQSetLabels(*element, *group->second);
			}
		}
		// The vertices without a label are resolved in the branch, so that a branch where no table fits one of them is
		// left out, and its edges are then checked with the tables of all their endpoints.
		if (!PGQTryResolveVertexLabels(branch->path_patterns, pg_table) || !PGQBranchConnects(*branch, pg_table)) {
			continue;
		}
		for (auto &path_pattern : branch->path_patterns) {
			PGQNullMissingProperties(path_pattern->path_elements, branch_tables, variables);
		}
		for (auto &column : branch->column_list) {
			PGQNullMissingProperties(column, branch_tables, variables, true);
		}
		PGQNullMissingProperties(branch->where_clause, branch_tables, variables, false);
		branches.push_back(std::move(branch));
	}
	if (branches.empty()) {
		throw BinderException("No combination of the labels of the label disjunctions in the pattern is connected by "
		                      "the edge tables of property graph %s",
		                      pg_table.property_graph_name);
	}
	return branches;
}

} // namespace duckdb
