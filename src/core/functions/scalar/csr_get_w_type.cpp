#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"

#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

static void GetCsrWTypeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CSRFunctionData>();

	auto duckpgq_state = GetDuckPGQState(info.context);

	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	auto result_data = ConstantVector::GetData<int32_t>(result);
	auto &csr = duckpgq_state->GetCSR(info.id, "csr_get_w_type");
	result_data[0] = static_cast<int32_t>(csr.WeightType());
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterGetCSRWTypeScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function("csr_get_w_type", {LogicalType::INTEGER}, LogicalType::INTEGER, GetCsrWTypeFunction,
	                        CSRFunctionData::CSRBind);
	// A CSR id that is not a CSR of the query is reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
