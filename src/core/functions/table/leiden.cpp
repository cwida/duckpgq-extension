#include "duckpgq/core/functions/table/leiden.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckpgq/core/functions/function_data/leiden_function_data.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

LeidenFunction::LeidenFunction()
    : TableFunction("leiden", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr, nullptr) {
	bind_replace = LeidenBindReplace;
	GetSignature().WithTypedKwargs("options",
	                               [](TypedKwargs &options) { options.Add("resolution", LogicalType::DOUBLE); });
}

unique_ptr<TableRef> LeidenFunction::LeidenBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	auto resolution = GetNamedParameter(input, "resolution", Value::DOUBLE(LeidenFunctionData::DEFAULT_RESOLUTION));
	// Checked here as well as in the scalar bind: a NULL argument folds the scalar call to NULL before its bind
	LeidenFunctionData::CheckResolution(resolution);

	return CreateUndirectedAlgorithmQuery(context, input, "leiden", "community", "leiden", resolution.ToSQLString());
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterLeidenTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(LeidenFunction());
}

} // namespace duckdb
