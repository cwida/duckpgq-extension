#include "duckpgq/core/functions/table/match_repeated_vertex.hpp"

#include "duckpgq/core/functions/table/match.hpp"
#include "duckpgq/core/functions/table/match_element_labels.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"

namespace duckdb {

namespace {

//! Adds condition to the WHERE of the vertex pattern at path_list[idx], wrapping the pattern in a subpath when it has
//! no WHERE yet.
void PGQAddVertexCondition(vector<unique_ptr<PathReference>> &path_list, idx_t idx,
                           unique_ptr<ParsedExpression> condition) {
	auto subpath = PGQMatchFunction::GetSubPath(path_list[idx]);
	if (!subpath) {
		auto wrapper = make_uniq<SubPath>(PGQPathReferenceType::SUBPATH);
		wrapper->path_list.push_back(std::move(path_list[idx]));
		subpath = wrapper.get();
		path_list[idx] = std::move(wrapper);
	}
	if (!subpath->where_clause) {
		subpath->where_clause = std::move(condition);
		return;
	}
	subpath->where_clause = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
	                                                         std::move(subpath->where_clause), std::move(condition));
}

void PGQSeparateRepeatedPathEndpoints(vector<unique_ptr<PathReference>> &path_list, idx_t &generated_count) {
	for (idx_t idx = 0; idx < path_list.size(); idx++) {
		auto subpath = PGQMatchFunction::GetSubPath(path_list[idx]);
		if (!subpath) {
			continue;
		}
		if (!PGQQuantifiedEdge(*subpath)) {
			PGQSeparateRepeatedPathEndpoints(subpath->path_list, generated_count);
			continue;
		}
		// {0,1} and {1,1} edges are joined, and a {0,0} edge binds no edge: only path finding needs two endpoints.
		if (subpath->upper <= 1 || idx == 0 || idx + 1 >= path_list.size()) {
			continue;
		}
		auto prev_vertex = PGQVertexPattern(path_list, idx - 1);
		auto next_vertex = PGQVertexPattern(path_list, idx + 1);
		if (!prev_vertex || !next_vertex ||
		    !StringUtil::CIEquals(prev_vertex->variable_binding, next_vertex->variable_binding)) {
			continue;
		}
		const auto variable = next_vertex->variable_binding;
		next_vertex->variable_binding = "__pgq_repeated_" + variable + "_" + std::to_string(generated_count++);
		PGQAddVertexCondition(
		    path_list, idx + 1,
		    make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
		                                    CreateColumnRefExpression(string("rowid"), next_vertex->variable_binding),
		                                    CreateColumnRefExpression(string("rowid"), variable)));
	}
}

} // namespace

void PGQSeparateRepeatedPathEndpoints(vector<unique_ptr<PathPattern>> &path_patterns) {
	idx_t generated_count = 0;
	for (auto &path_pattern : path_patterns) {
		PGQSeparateRepeatedPathEndpoints(path_pattern->path_elements, generated_count);
	}
}

} // namespace duckdb
