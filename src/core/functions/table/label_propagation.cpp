#include "duckpgq/core/functions/table/label_propagation.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckpgq/core/functions/function_data/label_propagation_function_data.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

LabelPropagationFunction::LabelPropagationFunction()
    : TableFunction("label_propagation", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr,
                    nullptr) {
	bind_replace = LabelPropagationBindReplace;
	GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("max_iterations", LogicalType::BIGINT);
		options.Add("seed", LogicalType::BIGINT);
	});
}

unique_ptr<TableRef> LabelPropagationFunction::LabelPropagationBindReplace(ClientContext &context,
                                                                           TableFunctionBindInput &input) {
	// Checked here as well as in the scalar bind: a NULL argument folds the scalar call to NULL before its bind
	auto max_iterations = LabelPropagationFunctionData::CheckMaxIterations(GetNamedParameter(
	    input, "max_iterations", Value::BIGINT(LabelPropagationFunctionData::DEFAULT_MAX_ITERATIONS)));
	auto seed = LabelPropagationFunctionData::CheckSeed(
	    GetNamedParameter(input, "seed", Value::BIGINT(LabelPropagationFunctionData::DEFAULT_SEED)));

	auto extra_arguments = Value::BIGINT(max_iterations).ToSQLString() + ", " + Value::BIGINT(seed).ToSQLString();
	return CreateUndirectedAlgorithmQuery(context, input, "label_propagation", "community", "label_propagation",
	                                      extra_arguments);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterLabelPropagationTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(LabelPropagationFunction());
}

} // namespace duckdb
