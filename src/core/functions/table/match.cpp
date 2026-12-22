#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/functions/table/match_cheapest_path.hpp"
#include "duckpgq/core/functions/table/match_clause_text.hpp"
#include "duckpgq/core/functions/table/match_column_stars.hpp"
#include "duckpgq/core/functions/table/match_element_labels.hpp"
#include "duckpgq/core/functions/table/match_element_rewrite.hpp"
#include "duckpgq/core/functions/table/match_label_disjunctions.hpp"
#include "duckpgq/core/functions/table/match_optional_segment.hpp"
#include "duckpgq/core/functions/table/match_property_refs.hpp"
#include "duckpgq/core/functions/table/match_repeated_vertex.hpp"
#include "duckpgq/core/functions/table/match_vertex_elimination.hpp"
#include "duckpgq/core/functions/table/match_zero_length.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/functions/table.hpp"
#include "duckpgq/core/parser/duckpgq_grammar.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq_state.hpp"

#include "duckdb/common/enums/set_operation_type.hpp"
#include "duckdb/function/function_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

namespace duckdb {

static void SetExpressionAlias(ParsedExpression &expr, const string &alias) {
	expr.SetAlias(Identifier(alias));
}

void PGQAppendCrossJoin(unique_ptr<TableRef> &from_clause, unique_ptr<TableRef> new_ref) {
	if (from_clause) {
		auto join = make_uniq<JoinRef>(JoinRefType::CROSS);
		join->left = std::move(from_clause);
		join->right = std::move(new_ref);
		from_clause = std::move(join);
	} else {
		from_clause = std::move(new_ref);
	}
}

static void PGQCountBindings(const PathReference &path_reference, case_insensitive_map_t<idx_t> &binding_counts) {
	if (path_reference.path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
		binding_counts[path_reference.Cast<PathElement>().variable_binding]++;
		return;
	}
	for (auto &child : path_reference.Cast<SubPath>().path_list) {
		PGQCountBindings(*child, binding_counts);
	}
}

static void PGQCheckPathModeSupport(const PathReference &path_reference, bool shortest);

static void PGQCheckPathModeSupport(const PathPattern &path_pattern) {
	if (path_pattern.all && path_pattern.shortest) {
		throw NotImplementedException("ALL SHORTEST has not been implemented yet.");
	}
	if (path_pattern.topk) {
		throw NotImplementedException("TopK has not been implemented yet.");
	}
	if (path_pattern.cheapest) {
		PGQCheckCheapestPathPattern(path_pattern);
	}
	for (auto &path_reference : path_pattern.path_elements) {
		PGQCheckPathModeSupport(*path_reference, path_pattern.shortest || path_pattern.cheapest);
	}
}

static void PGQCheckPathModeSupport(const PathReference &path_reference, bool shortest) {
	if (path_reference.path_reference_type != PGQPathReferenceType::SUBPATH) {
		return;
	}
	auto &subpath = reinterpret_cast<const SubPath &>(path_reference);
	if (subpath.path_mode != PGQPathMode::NONE && subpath.path_mode != PGQPathMode::WALK) {
		throw NotImplementedException("Path modes other than WALK have not been implemented yet.");
	}
	if (!shortest && subpath.upper == NumericLimits<int64_t>::Maximum() &&
	    (subpath.path_mode == PGQPathMode::NONE || subpath.path_mode == PGQPathMode::WALK)) {
		throw ConstraintException("ALL unbounded with path mode WALK is not possible as this could lead to infinite "
		                          "results. Consider specifying an upper bound or path mode other than WALK");
	}
	for (auto &child : subpath.path_list) {
		PGQCheckPathModeSupport(*child, shortest);
	}
}

PathElement *PGQMatchFunction::GetPathElement(const unique_ptr<PathReference> &path_reference) {
	if (path_reference->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
		return reinterpret_cast<PathElement *>(path_reference.get());
	}
	if (path_reference->path_reference_type == PGQPathReferenceType::SUBPATH) {
		return nullptr;
	}
	throw InternalException("Unknown path reference type detected");
}

SubPath *PGQMatchFunction::GetSubPath(const unique_ptr<PathReference> &path_reference) {
	if (path_reference->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
		return nullptr;
	}
	if (path_reference->path_reference_type == PGQPathReferenceType::SUBPATH) {
		return reinterpret_cast<SubPath *>(path_reference.get());
	}
	throw InternalException("Unknown path reference type detected");
}

unique_ptr<ParsedExpression> PGQMatchFunction::CreateWhereClause(vector<unique_ptr<ParsedExpression>> &conditions) {
	unique_ptr<ParsedExpression> where_clause;
	for (auto &condition : conditions) {
		if (!condition) {
			continue; // a clause already moved into another query
		}
		if (where_clause) {
			where_clause = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(where_clause),
			                                                std::move(condition));
		} else {
			where_clause = std::move(condition);
		}
	}
	return where_clause;
}

void PGQMatchFunction::ProcessPathList(vector<unique_ptr<PathReference>> &path_list,
                                       vector<unique_ptr<ParsedExpression>> &conditions,
                                       unique_ptr<SelectNode> &final_select_node,
                                       case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                                       CreatePropertyGraphInfo &pg_table, int32_t &extra_alias_counter,
                                       MatchExpression &original_ref, VertexJoinMap &vertex_joins,
                                       PathFindingCSRs &csrs, OptionalMatches &optional_matches,
                                       PathFindingOperatorPlan &operator_plan) {
	PathElement *previous_vertex_element = GetPathElement(path_list[0]);
	if (!previous_vertex_element) {
		const auto previous_vertex_subpath = reinterpret_cast<SubPath *>(path_list[0].get());
		if (previous_vertex_subpath->where_clause) {
			conditions.push_back(std::move(previous_vertex_subpath->where_clause));
		}
		if (!previous_vertex_subpath->path_variable.empty() && previous_vertex_subpath->path_list.size() > 1) {
			if (PGQHasOptionalEdge(previous_vertex_subpath->path_list)) {
				throw NotImplementedException("A path variable over an edge quantified with ? is not supported yet.");
			}
			CheckNamedSubpath(*previous_vertex_subpath, original_ref, pg_table, final_select_node, conditions, csrs,
			                  operator_plan);
		}
		if (previous_vertex_subpath->path_list.size() == 1) {
			previous_vertex_element = GetPathElement(previous_vertex_subpath->path_list[0]);
		} else {
			// Add the shortest path if the name is found in the column_list
			operator_plan.path_variable = previous_vertex_subpath->path_variable;
			ProcessPathList(previous_vertex_subpath->path_list, conditions, final_select_node, alias_map, pg_table,
			                extra_alias_counter, original_ref, vertex_joins, csrs, optional_matches, operator_plan);
			operator_plan.path_variable.clear();
			return;
		}
	}
	auto previous_vertex_table = FindGraphTable(previous_vertex_element->label, pg_table);
	CheckInheritance(previous_vertex_table, previous_vertex_element, conditions);
	alias_map[previous_vertex_element->variable_binding] = previous_vertex_table;

	for (idx_t idx_j = 1; idx_j < path_list.size(); idx_j = idx_j + 2) {
		auto optional_edge = GetSubPath(path_list[idx_j]);
		if (optional_edge && optional_edge->optional) {
			// Always the last edge of the path list, see AddOptionalSegment.
			AddOptionalSegment(path_list, idx_j, *previous_vertex_element, previous_vertex_table, pg_table,
			                   extra_alias_counter, vertex_joins, optional_matches);
			return;
		}
		PathElement *next_vertex_element = GetPathElement(path_list[idx_j + 1]);
		if (!next_vertex_element) {
			auto next_vertex_subpath = reinterpret_cast<SubPath *>(path_list[idx_j + 1].get());
			if (next_vertex_subpath->path_list.size() > 1) {
				throw NotImplementedException("Recursive patterns are not yet supported.");
			}
			if (next_vertex_subpath->where_clause) {
				conditions.push_back(std::move(next_vertex_subpath->where_clause));
			}
			next_vertex_element = GetPathElement(next_vertex_subpath->path_list[0]);
		}
		if (next_vertex_element->match_type != PGQMatchType::MATCH_VERTEX ||
		    previous_vertex_element->match_type != PGQMatchType::MATCH_VERTEX) {
			throw BinderException("Vertex and edge patterns must be alternated.");
		}
		auto next_vertex_table = FindGraphTable(next_vertex_element->label, pg_table);
		CheckInheritance(next_vertex_table, next_vertex_element, conditions);
		alias_map[next_vertex_element->variable_binding] = next_vertex_table;

		PathElement *edge_element = GetPathElement(path_list[idx_j]);
		if (!edge_element) {
			// We are dealing with a subpath
			auto edge_subpath = reinterpret_cast<SubPath *>(path_list[idx_j].get());
			// With zero iterations the edge pattern is never evaluated, so its WHERE does not apply. With more than one
			// iteration the edge variable is not bound in this query: the WHERE filters the edges of the CSR instead,
			// see PGQQuantifiedEdgeFilter.
			if (edge_subpath->where_clause && edge_subpath->upper == 1) {
				conditions.push_back(std::move(edge_subpath->where_clause));
			}
			if (edge_subpath->path_list.size() > 1) {
				throw NotImplementedException("Subpath on an edge is not yet supported.");
			}
			edge_element = GetPathElement(edge_subpath->path_list[0]);
			auto edge_table = FindGraphTable(edge_element->label, pg_table);

			if (edge_subpath->upper == 0) {
				// {0,0} traverses no edge, so the next vertex is the previous vertex itself. The edge variable is bound
				// to nulls by PGQBindZeroLengthEdges.
				vertex_joins.MarkRequired(previous_vertex_element->variable_binding);
				vertex_joins.MarkRequired(next_vertex_element->variable_binding);
				if (previous_vertex_table == next_vertex_table) {
					conditions.push_back(make_uniq<ComparisonExpression>(
					    ExpressionType::COMPARE_EQUAL,
					    CreateColumnRefExpression(string("rowid"), previous_vertex_element->variable_binding),
					    CreateColumnRefExpression(string("rowid"), next_vertex_element->variable_binding)));
				} else {
					// Vertices of different tables are never the same vertex.
					conditions.push_back(ConstantExpression::Boolean(false));
				}
			} else if (edge_subpath->upper > 1) {
				// Add the path-finding
				AddPathFinding(final_select_node, conditions, previous_vertex_element->variable_binding,
				               edge_element->variable_binding, next_vertex_element->variable_binding,
				               previous_vertex_table, next_vertex_table, edge_table, pg_table, edge_subpath,
				               edge_element->match_type, vertex_joins, csrs, operator_plan);
			} else {
				// {1,1}, or the branch of a {0,1} edge that takes the edge, see PGQExpandZeroOrOneEdges.
				AddEdgeJoins(edge_table, previous_vertex_table, next_vertex_table, edge_element->match_type,
				             edge_element->variable_binding, previous_vertex_element->variable_binding,
				             next_vertex_element->variable_binding, vertex_joins, alias_map, extra_alias_counter,
				             final_select_node->from_table);
			}
		} else {
			// The edge element is a path element without WHERE or path-finding.
			auto edge_table = FindGraphTable(edge_element->label, pg_table);
			CheckInheritance(edge_table, edge_element, conditions);
			// check aliases
			AddEdgeJoins(edge_table, previous_vertex_table, next_vertex_table, edge_element->match_type,
			             edge_element->variable_binding, previous_vertex_element->variable_binding,
			             next_vertex_element->variable_binding, vertex_joins, alias_map, extra_alias_counter,
			             final_select_node->from_table);
			// Check the edge type
			// If (a)-[b]->(c) 	-> 	b.src = a.id AND b.dst = c.id
			// If (a)<-[b]-(c) 	-> 	b.dst = a.id AND b.src = c.id
			// If (a)-[b]-(c)  	-> 	(b.src = a.id AND b.dst = c.id)
			//              FROM (src, dst, * from b UNION ALL dst, src, * from b)
			// If (a)<-[b]->(c)	->  (b.src = a.id AND b.dst = c.id) AND
			//						(b.dst = a.id AND b.src
			//= c.id)
		}
		previous_vertex_element = next_vertex_element;
		previous_vertex_table = next_vertex_table;
	}
}

namespace {

// UNION BY NAME rejects duplicate names, such as the id of two element variables. Name the later ones name_1,
// name_2, ... as DuckDB names the columns of a subquery, so that the branches still align.
void PGQMakeOutputNamesUnique(SelectNode &node) {
	case_insensitive_set_t names;
	for (auto &expression : node.select_list) {
		if (expression->GetExpressionClass() == ExpressionClass::STAR) {
			return;
		}
		names.insert(expression->GetName().GetIdentifierName());
	}
	case_insensitive_set_t seen;
	for (auto &expression : node.select_list) {
		auto name = expression->GetName().GetIdentifierName();
		if (seen.insert(name).second) {
			continue;
		}
		string unique_name;
		for (idx_t suffix = 1;; suffix++) {
			unique_name = name + "_" + std::to_string(suffix);
			if (!names.count(unique_name) && !seen.count(unique_name)) {
				break;
			}
		}
		seen.insert(unique_name);
		SetExpressionAlias(*expression, unique_name);
	}
}

} // namespace

// MATCHNUM() (6.7): a number unique per match within the GRAPH_TABLE. With label disjunctions the matches are the
// union of [branch_count] translations, so the row number of each is spread over its own residue class.
static string PGQMatchNumberSQL(idx_t branch_idx, idx_t branch_count) {
	if (branch_count <= 1) {
		return "row_number() OVER ()";
	}
	return "(row_number() OVER () - 1) * " + std::to_string(branch_count) + " + " + std::to_string(branch_idx + 1);
}

unique_ptr<TableRef> PGQMatchFunction::MatchBindReplace(ClientContext &context, TableFunctionBindInput &bind_input) {
	auto duckpgq_state = GetDuckPGQState(context);

	// The pattern comes parsed from GRAPH_TABLE, or as the text of the clause from a stored reference. Rewrite a copy:
	// the expansion consumes the expression, and a prepared statement can be bound again.
	auto match_info = dynamic_cast<DuckPGQMatchInfo *>(bind_input.ref.bind_info.get());
	auto match_expression = match_info ? unique_ptr_cast<ParsedExpression, MatchExpression>(match_info->match->Copy())
	                                   : PGQParseClauseText(context, bind_input);
	auto *ref = match_expression.get();
	QualifiedName graph_name(Identifier(ref->pg_catalog), Identifier(ref->pg_schema), Identifier(ref->pg_name));
	auto *pg_table = duckpgq_state->GetPropertyGraph(context, graph_name);

	// What the path patterns cannot express is reported before anything of them is bound.
	for (auto &path_pattern : ref->path_patterns) {
		PGQCheckDisjunctionPositions(path_pattern->path_elements);
		PGQCheckPathModeSupport(*path_pattern);
	}
	// The expansions below may replace the expression ref points to.
	const Identifier alias(ref->alias);
	auto branches = PGQExpandLabelDisjunctions(*ref, *pg_table);
	if (branches.empty()) {
		branches.push_back(std::move(match_expression));
	}
	branches = PGQExpandZeroOrOneEdges(std::move(branches), *pg_table);
	unique_ptr<QueryNode> node;
	if (branches.size() == 1) {
		node = TranslateMatch(context, *duckpgq_state, *branches[0], *pg_table, PGQMatchNumberSQL(0, 1), true);
	} else {
		// One translation per branch, matched rows are the union of their rows. BY NAME aligns the columns of element
		// variables whose tables have different properties, filling in NULL.
		auto union_node = make_uniq<SetOperationNode>();
		union_node->setop_type = SetOperationType::UNION_BY_NAME;
		union_node->setop_all = true;
		for (idx_t branch_idx = 0; branch_idx < branches.size(); branch_idx++) {
			auto branch_node = TranslateMatch(context, *duckpgq_state, *branches[branch_idx], *pg_table,
			                                  PGQMatchNumberSQL(branch_idx, branches.size()), false);
			PGQMakeOutputNamesUnique(*branch_node);
			union_node->children.push_back(std::move(branch_node));
		}
		node = std::move(union_node);
	}

	auto subquery = make_uniq<SelectStatement>();
	subquery->node = std::move(node);
	auto result = make_uniq<SubqueryRef>(std::move(subquery), alias);
	return std::move(result);
}

namespace {

// The element table of every element variable of [ref]. all_labels_known is false when a label names no table of the
// graph, which the path translation reports.
case_insensitive_map_t<shared_ptr<PropertyGraphTable>>
PGQElementTables(MatchExpression &ref, const CreatePropertyGraphInfo &pg_table, bool &all_labels_known) {
	case_insensitive_map_t<shared_ptr<PropertyGraphTable>> element_tables;
	all_labels_known = true;
	for (auto &path_pattern : ref.path_patterns) {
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

// Properties: check the selected ones against the property names, then resolve every property reference of the MATCH
// to its column. This happens before the path translation, which consumes the element WHERE clauses, so everything
// after this point sees column references only.
void PGQBindElementReferences(ClientContext &context, MatchExpression &ref, const CreatePropertyGraphInfo &pg_table,
                              const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables,
                              const string &matchnum_sql) {
	for (auto &column : ref.column_list) {
		PGQNormalizeGraphElementRefs(column, element_tables);
	}
	PGQNormalizeGraphElementRefs(ref.where_clause, element_tables);
	PGQCheckPropertyRefs(ref, element_tables);
	PGQMatchFunction::CheckColumnBinding(pg_table, ref, element_tables);
	PGQResolvePropertyRefs(ref, element_tables);

	// ELEMENT_ID of an element variable becomes an expression over its rowid, and a bare element variable the struct
	// of its row, before the path translation consumes the element WHERE clauses and before vertex-join elimination,
	// which keeps a vertex whose rowid is used.
	PGQRewriteMatchFunctions(context, ref, element_tables, pg_table, matchnum_sql);
}

// Vertex-join elimination: at this point every expression of the translated query is either in the column list or in
// conditions, so the planner can see all references to each vertex variable. The conditions of optional segments end
// up in their LEFT JOIN, but may reference other vertices; let the planner see and rewrite them along with the WHERE
// conditions, then take them back. Appends the vertex-edge join conditions to conditions.
void PGQPlanVertexElimination(VertexEliminationPlanner &vertex_elimination,
                              vector<unique_ptr<ParsedExpression>> &column_list,
                              vector<unique_ptr<ParsedExpression>> &conditions, OptionalMatches &optional_matches) {
	const auto mandatory_condition_count = conditions.size();
	for (auto &segment : optional_matches.segments) {
		for (auto &condition : segment.conditions) {
			conditions.push_back(std::move(condition));
		}
	}
	vertex_elimination.Plan(column_list, conditions);
	vertex_elimination.RewriteReferences(column_list, conditions);
	auto segment_condition_idx = mandatory_condition_count;
	for (auto &segment : optional_matches.segments) {
		for (auto &condition : segment.conditions) {
			condition = std::move(conditions[segment_condition_idx++]);
		}
	}
	conditions.erase(conditions.begin() + static_cast<int64_t>(mandatory_condition_count), conditions.end());
	vertex_elimination.EmitJoinConditions(conditions);
}

// Adds to from_clause the element tables that are not eliminated, the null rows of the {0,0} edges and the LEFT JOINs
// of the optional segments. The destination of the path-finding operator's reach mode is joined by the operator's
// outer query instead.
void PGQAppendElementTables(unique_ptr<TableRef> &from_clause, MatchExpression &ref,
                            const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                            CreatePropertyGraphInfo &pg_table, const VertexEliminationPlanner &vertex_elimination,
                            OptionalMatches &optional_matches, const PathFindingOperatorPlan &operator_plan) {
	for (auto &table_alias_entry : alias_map) {
		if (vertex_elimination.IsEliminated(table_alias_entry.first) ||
		    operator_plan.IsReachDestination(table_alias_entry.first)) {
			continue;
		}
		auto table_ref =
		    DuckPGQSQL::ParseFromTableRef(DuckPGQSQL::TableRef(*table_alias_entry.second, table_alias_entry.first));
		PGQAppendCrossJoin(from_clause, std::move(table_ref));
	}
	PGQBindZeroLengthEdges(ref.path_patterns, alias_map, pg_table, from_clause);
	for (auto &segment : optional_matches.segments) {
		PGQAppendOptionalSegment(segment, from_clause);
	}
}

// The select list of the translation, from the COLUMNS clause. A path function the path-finding operator answers is
// projected from the operator's result.
vector<unique_ptr<ParsedExpression>> PGQSelectList(vector<unique_ptr<ParsedExpression>> &column_list,
                                                   PathFindingOperatorPlan &operator_plan) {
	vector<unique_ptr<ParsedExpression>> final_column_list;

	for (auto &expression : column_list) {
		unordered_set<string> named_subpaths;

		// Handle ColumnRefExpression.
		auto *column_ref = dynamic_cast<ColumnRefExpression *>(expression.get());
		if (column_ref != nullptr) {
			auto &column_names = column_ref->ColumnNames();
			if (named_subpaths.count(column_names[0].GetIdentifierName()) && column_names.size() == 1) {
				final_column_list.emplace_back(make_uniq<ColumnRefExpression>("path", column_names[0]));
			} else {
				final_column_list.push_back(std::move(expression));
			}
			continue;
		}

		// Handle FunctionExpression.
		auto *function_ref = dynamic_cast<FunctionExpression *>(expression.get());
		if (function_ref != nullptr) {
			if (PGQMatchFunction::ProjectOperatorPathFunction(*function_ref, operator_plan, final_column_list)) {
				continue;
			}
			if (function_ref->FunctionName() == "path_length") {
				if (function_ref->GetArgumentsMutable().empty()) {
					continue;
				}
				column_ref = dynamic_cast<ColumnRefExpression *>(
				    function_ref->GetArgumentsMutable()[0].GetExpressionMutable().get());
				if (column_ref == nullptr) {
					continue;
				}
				auto &column_names = column_ref->ColumnNames();
				if (named_subpaths.count(column_names[0].GetIdentifierName()) && column_names.size() == 1) {
					auto path_name = column_names[0].GetIdentifierName();
					final_column_list.emplace_back(DuckPGQSQL::ParseExpression(
					    "len(" + DuckPGQSQL::Column(string("path"), path_name) + ") // 2", "path_length_" + path_name,
					    "DuckPGQ MATCH path_length projection"));
				}
			} else {
				final_column_list.push_back(std::move(expression));
			}

			continue;
		}

		// By default, directly handle expression without further processing.
		final_column_list.emplace_back(std::move(expression));
	}
	return final_column_list;
}

} // namespace

unique_ptr<SelectNode> PGQMatchFunction::TranslateMatch(ClientContext &context, DuckPGQState &duckpgq_state,
                                                        MatchExpression &ref, CreatePropertyGraphInfo &pg_table,
                                                        const string &matchnum_sql, bool allow_operator) {
	vector<unique_ptr<ParsedExpression>> conditions;
	auto final_select_node = make_uniq<SelectNode>();
	case_insensitive_map_t<shared_ptr<PropertyGraphTable>> alias_map;
	VertexJoinMap vertex_joins;
	int32_t extra_alias_counter = 0;
	PathFindingCSRs csrs(context, duckpgq_state);
	OptionalMatches optional_matches;
	// The path-finding operator serves a MATCH of one branch; the branches of a label disjunction or a {0,1} edge
	// keep the SQL translation.
	PathFindingOperatorPlan operator_plan(context, GetPathFindingOption(context), allow_operator);
	for (auto &path_pattern : ref.path_patterns) {
		for (auto &path_reference : path_pattern->path_elements) {
			PGQCountBindings(*path_reference, optional_matches.binding_counts);
		}
	}
	PGQResolveElementLabels(ref.path_patterns, pg_table);

	bool all_labels_known;
	auto element_tables = PGQElementTables(ref, pg_table, all_labels_known);
	if (all_labels_known) {
		PGQBindElementReferences(context, ref, pg_table, element_tables, matchnum_sql);
	}
	// After the property references are resolved: a sublabel filter references the discriminator column, which need
	// not be a property.
	for (auto &path_pattern : ref.path_patterns) {
		PGQApplyEdgeSublabelFilters(path_pattern->path_elements, pg_table);
	}
	// After the references are resolved and checked against the variables the user wrote.
	PGQSeparateRepeatedPathEndpoints(ref.path_patterns);

	CollectPathProjections(ref, operator_plan);
	for (auto &path_pattern : ref.path_patterns) {
		ProcessPathList(path_pattern->path_elements, conditions, final_select_node, alias_map, pg_table,
		                extra_alias_counter, ref, vertex_joins, csrs, optional_matches, operator_plan);
	}
	TranslateDeferredPathFunctions(ref, pg_table, final_select_node, conditions, csrs, operator_plan);
	if (ref.where_clause) {
		conditions.push_back(std::move(ref.where_clause));
	}

	PGQExpandColumnStars(ref, element_tables);
	VertexEliminationPlanner vertex_elimination(context, vertex_joins, alias_map, pg_table.verified);
	PGQPlanVertexElimination(vertex_elimination, ref.column_list, conditions, optional_matches);
	PlanPathFindingReach(operator_plan, ref, conditions, alias_map, optional_matches);
	PGQAppendElementTables(final_select_node->from_table, ref, alias_map, pg_table, vertex_elimination,
	                       optional_matches, operator_plan);

	auto final_column_list = PGQSelectList(ref.column_list, operator_plan);
	if (operator_plan.result) {
		return FinishPathFindingOperator(std::move(final_select_node), std::move(final_column_list), conditions,
		                                 operator_plan);
	}
	final_select_node->where_clause = CreateWhereClause(conditions);
	final_select_node->select_list = std::move(final_column_list);
	return final_select_node;
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterMatchTableFunction(ExtensionLoader &loader) {
	// Without an argument for GRAPH_TABLE, which passes the pattern in bind_info; with the clause as text for a
	// stored reference
	TableFunctionSet match_functions(GraphTableRef::FUNCTION_NAME);
	match_functions.AddFunction(PGQMatchFunction(vector<LogicalType>()));
	match_functions.AddFunction(PGQMatchFunction(vector<LogicalType> {LogicalType::VARCHAR}));
	loader.RegisterFunction(match_functions);
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.AddExtensionOption(Identifier(VertexEliminationPlanner::SETTING_NAME),
	                          "Leave vertex tables out of the MATCH translation when the query only uses their key, "
	                          "joining the incident edge tables to each other instead",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true));
}

} // namespace duckdb
