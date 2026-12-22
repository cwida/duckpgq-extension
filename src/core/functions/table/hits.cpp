#include "duckpgq/core/functions/table/hits.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckpgq/core/functions/function_data/hits_function_data.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

HITSFunction::HITSFunction()
    : TableFunction("hits", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr, nullptr) {
	bind_replace = HITSBindReplace;
	GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("max_iterations", LogicalType::BIGINT);
		options.Add("tolerance", LogicalType::DOUBLE);
	});
}

unique_ptr<TableRef> HITSFunction::HITSBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	// Checked here as well as in the scalar bind: a NULL argument folds the scalar call to NULL before its bind
	auto max_iterations = HITSFunctionData::CheckMaxIterations(
	    GetNamedParameter(input, "max_iterations", Value::BIGINT(HITSFunctionData::DEFAULT_MAX_ITERATIONS)));
	auto tolerance = HITSFunctionData::CheckTolerance(
	    GetNamedParameter(input, "tolerance", Value::DOUBLE(HITSFunctionData::DEFAULT_TOLERANCE)));

	auto edge_pg_entry = ValidateVertexAndEdgeTable(context, input, "hits");

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto extra_arguments = Value::BIGINT(max_iterations).ToSQLString() + ", " + Value::DOUBLE(tolerance).ToSQLString();
	// Both columns read the scores of one run, kept with the CSR
	auto select_node = CreateSelectNode(edge_pg_entry, {{"hits_hub", "hub"}, {"hits_authority", "authority"}}, csr_id,
	                                    extra_arguments);

	return CreateTableFunctionSubquery(
	    std::move(select_node), CreateDirectedCSRCTE(edge_pg_entry, "src", "edge", "dst", csr_id), "csr_cte", "hits");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterHITSTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(HITSFunction());
}

} // namespace duckdb
