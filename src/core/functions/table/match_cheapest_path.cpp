#include "duckpgq/core/functions/table/match_cheapest_path.hpp"

#include "duckpgq/core/functions/table/match_edge_joins.hpp"
#include "duckpgq/core/functions/table/match_path_finding.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/planner/binder.hpp"

namespace duckdb {

// The elements of an ANY CHEAPEST path pattern: the path variable or path mode wraps them in one subpath.
static const vector<unique_ptr<PathReference>> &PGQCheapestPathElements(const PathPattern &path_pattern) {
	auto &elements = path_pattern.path_elements;
	if (elements.size() == 1 && elements[0]->path_reference_type == PGQPathReferenceType::SUBPATH) {
		auto &subpath = elements[0]->Cast<SubPath>();
		if (subpath.path_list.size() > 1) {
			return subpath.path_list;
		}
	}
	return elements;
}

// The edge pattern of [subpath] when it holds exactly one edge pattern, otherwise null.
static optional_ptr<const PathElement> PGQSingleEdge(const SubPath &subpath) {
	if (subpath.path_list.size() != 1 ||
	    subpath.path_list[0]->path_reference_type != PGQPathReferenceType::PATH_ELEMENT) {
		return nullptr;
	}
	auto &element = subpath.path_list[0]->Cast<PathElement>();
	if (element.match_type == PGQMatchType::MATCH_VERTEX) {
		return nullptr;
	}
	return &element;
}

void PGQCheckCheapestPathPattern(const PathPattern &path_pattern) {
	auto &elements = PGQCheapestPathElements(path_pattern);
	optional_ptr<const SubPath> edge_subpath;
	if (elements.size() == 3 && elements[1]->path_reference_type == PGQPathReferenceType::SUBPATH) {
		edge_subpath = &elements[1]->Cast<SubPath>();
	}
	if (!edge_subpath || !edge_subpath->cost || !PGQSingleEdge(*edge_subpath)) {
		throw NotImplementedException("ANY CHEAPEST supports a single edge with a COST between two vertex patterns, as "
		                              "in (a)-[e COST e.weight]->*(b)");
	}
	if (edge_subpath->lower != 0 || edge_subpath->upper != NumericLimits<int64_t>::Maximum()) {
		throw NotImplementedException("ANY CHEAPEST supports only the quantifier * on the edge with a COST");
	}
	auto &edge = *PGQSingleEdge(*edge_subpath);
	if (edge.match_type != PGQMatchType::MATCH_EDGE_RIGHT && edge.match_type != PGQMatchType::MATCH_EDGE_LEFT) {
		throw NotImplementedException("ANY CHEAPEST supports only the directed edge patterns -[]-> and <-[]-, not the "
		                              "edge %s",
		                              edge.variable_binding);
	}
}

bool PGQIsCheapestPath(const vector<unique_ptr<PathReference>> &path_list) {
	for (auto &path_reference : path_list) {
		if (path_reference->path_reference_type == PGQPathReferenceType::SUBPATH &&
		    path_reference->Cast<SubPath>().cost) {
			return true;
		}
	}
	return false;
}

PGQEdgeCost PGQBindEdgeCost(ClientContext &context, const PropertyGraphTable &edge_table, const string &edge_binding,
                            ParsedExpression &cost) {
	PGQCheckQuantifiedEdgeRefs(cost, edge_binding, "COST");
	const auto cost_sql = cost.ToString();
	// The type of the COST decides the type of the path costs, so bind it over the edge table.
	auto statement = DuckPGQSQL::ParseSelect(
	    "SELECT " + cost_sql + " FROM " + DuckPGQSQL::TableRef(edge_table, edge_binding), "DuckPGQ MATCH edge cost");
	auto binder = Binder::CreateBinder(context);
	auto bound = binder->Bind(static_cast<SQLStatement &>(*statement));
	// The COST becomes an argument of create_csr_edge, evaluated per edge: anything that plans to more than a
	// projection of the edge table (an aggregate, a window function, a subquery) is not a value of one edge.
	auto &plan = *bound.plan;
	if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION || plan.children.size() != 1 ||
	    plan.children[0]->type != LogicalOperatorType::LOGICAL_GET) {
		throw BinderException("The COST of the edge %s must be computed from the properties of one edge, without an "
		                      "aggregate, a window function or a subquery, but is %s",
		                      edge_binding, cost_sql);
	}
	auto type = bound.types[0];
	if (!type.IsNumeric()) {
		throw BinderException("The COST of the edge %s must be a number, but %s has type %s", edge_binding, cost_sql,
		                      type.ToString());
	}
	PGQEdgeCost result;
	result.integer_weights = type.IsIntegral();
	result.weight_sql = "CAST((" + cost_sql + ") AS " + (result.integer_weights ? "BIGINT" : "DOUBLE") + ")";
	// An edge without a cost cannot be traversed, as in the weighted searches of the graph algorithms.
	result.filter_sql = "(" + cost_sql + ") IS NOT NULL";
	return result;
}

unique_ptr<ParsedExpression> PGQMatchFunction::CheapestPathCost(PathFindingCSRs &csrs,
                                                                unique_ptr<SelectNode> &select_node,
                                                                const shared_ptr<PropertyGraphTable> &edge_table,
                                                                PGQMatchType edge_type, const string &prev_binding,
                                                                const string &edge_binding, const string &next_binding,
                                                                SubPath &edge_subpath) {
	if (!IsSameGraphVertexReference(*edge_table)) {
		throw NotImplementedException("ANY CHEAPEST is not supported over the edge table %s, whose source and "
		                              "destination are different vertex tables",
		                              edge_table->table_name.GetIdentifierName());
	}
	// (prev)<-[e]-(next) is (next)-[e]->(prev): search the directed CSR from next to prev.
	const bool reversed = edge_type == PGQMatchType::MATCH_EDGE_LEFT;
	const auto &src_binding = reversed ? next_binding : prev_binding;
	const auto &dst_binding = reversed ? prev_binding : next_binding;
	auto &csr =
	    GetPathFindingCSR(csrs, select_node, edge_table, true, src_binding, edge_binding, dst_binding, edge_subpath);
	if (!csr.joined_in_main_query) {
		PGQAppendCrossJoin(select_node->from_table,
		                   DuckPGQSQL::ParseSubqueryRef(DuckPGQSQL::CSRCountQuery(csr.cte_name), csr.count_alias));
		csr.joined_in_main_query = true;
	}
	// Adding the CSR count column (always 0) makes the call depend on the CSR CTE, which must run first.
	std::ostringstream cost;
	cost << "add(" << DuckPGQSQL::Column(string("temp"), csr.count_alias) << ", cheapest_path_length(" << csr.csr_id
	     << ", (" << DuckPGQSQL::CountTable(*edge_table->source_pg_table, src_binding, edge_table->source_pk[0])
	     << "), " << DuckPGQSQL::Column(string("rowid"), src_binding) << ", "
	     << DuckPGQSQL::Column(string("rowid"), dst_binding) << ", " << (csr.integer_weights ? "true" : "false")
	     << "))";
	return DuckPGQSQL::ParseExpression(cost.str(), "DuckPGQ MATCH cheapest path cost");
}

unique_ptr<ParsedExpression> PGQMatchFunction::NamedCheapestPathCost(vector<unique_ptr<PathReference>> &path_list,
                                                                     CreatePropertyGraphInfo &pg_table,
                                                                     unique_ptr<SelectNode> &select_node,
                                                                     PathFindingCSRs &csrs) {
	// PGQCheckCheapestPathPattern has checked that path_list is a vertex, an edge subpath and a vertex.
	auto vertex = [&](idx_t index) -> const PathElement & {
		auto element = GetPathElement(path_list[index]);
		return element ? *element : *GetPathElement(GetSubPath(path_list[index])->path_list[0]);
	};
	auto &edge_subpath = *GetSubPath(path_list[1]);
	auto &edge = *GetPathElement(edge_subpath.path_list[0]);
	return CheapestPathCost(csrs, select_node, FindGraphTable(edge.label, pg_table), edge.match_type,
	                        vertex(0).variable_binding, edge.variable_binding, vertex(2).variable_binding,
	                        edge_subpath);
}

} // namespace duckdb
