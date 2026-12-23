#include "duckpgq/core/functions/table/pagerank.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckpgq/core/functions/function_data/pagerank_function_data.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

PageRankFunction::PageRankFunction()
    : TableFunction("pagerank", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr, nullptr) {
	bind_replace = PageRankBindReplace;
	GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("damping_factor", LogicalType::DOUBLE);
		options.Add("convergence_threshold", LogicalType::DOUBLE);
	});
}

// Main binding function
unique_ptr<TableRef> PageRankFunction::PageRankBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	// Checked here as well as in the scalar bind: a NULL argument folds the scalar call to NULL before its bind
	auto damping_factor = PageRankFunctionData::CheckDampingFactor(
	    GetNamedParameter(input, "damping_factor", Value::DOUBLE(PageRankFunctionData::DEFAULT_DAMPING_FACTOR)));
	auto convergence_threshold = PageRankFunctionData::CheckConvergenceThreshold(GetNamedParameter(
	    input, "convergence_threshold", Value::DOUBLE(PageRankFunctionData::DEFAULT_CONVERGENCE_THRESHOLD)));

	auto extra_arguments =
	    Value::DOUBLE(damping_factor).ToSQLString() + ", " + Value::DOUBLE(convergence_threshold).ToSQLString();
	return CreateDirectedAlgorithmQuery(context, input, "pagerank", "pagerank", "pagerank", extra_arguments);
}

unique_ptr<TableRef> PersonalizedPageRankFunction::PersonalizedPageRankBindReplace(ClientContext &context,
                                                                                   TableFunctionBindInput &input) {
	static constexpr idx_t SOURCE_INDEX = 3;
	const string name = "personalized_pagerank";
	auto edge_pg_entry = ValidateSingleSourceEdgeTable(context, input, name, SOURCE_INDEX);

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	// The source key becomes a rowid by a scalar subquery, NULL when no vertex has that key
	auto source_rowid =
	    SourceVertexRowidSQL(*edge_pg_entry->source_pg_table, edge_pg_entry->source_pk[0], input.inputs[SOURCE_INDEX]);
	auto select_node = CreateSelectNode(edge_pg_entry, name, "pagerank", csr_id, source_rowid);

	return CreateTableFunctionSubquery(
	    std::move(select_node), CreateDirectedCSRCTE(edge_pg_entry, "src", "edge", "dst", csr_id), "csr_cte", name);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterPageRankTableFunctions(ExtensionLoader &loader) {
	loader.RegisterFunction(PageRankFunction());
	loader.RegisterFunction(PersonalizedPageRankFunction());
}

} // namespace duckdb
