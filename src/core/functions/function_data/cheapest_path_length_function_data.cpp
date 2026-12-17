#include "duckpgq/core/functions/function_data/cheapest_path_length_function_data.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckdb/execution/expression_executor.hpp"

namespace duckdb {

unique_ptr<FunctionData> CheapestPathLengthFunctionData::CheapestPathLengthBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}

	auto duckpgq_state = GetDuckPGQState(context);

	int32_t csr_id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]).GetValue<int32_t>();
	CSR *csr = duckpgq_state->GetCSR(csr_id);
	duckpgq_state->csr_to_delete.insert(csr_id);

	if (!(csr->initialized_v && csr->initialized_e && csr->initialized_w)) {
		throw ConstraintException("Need to initialize CSR before doing cheapest path");
	}

	if (csr->WeightType() == CSRWeightType::INT64) {
		bound_function.SetReturnType(LogicalType::BIGINT);
	} else {
		bound_function.SetReturnType(LogicalType::DOUBLE);
	}

	return make_uniq<CheapestPathLengthFunctionData>(context, csr_id);
}

unique_ptr<FunctionData> CheapestPathLengthFunctionData::Copy() const {
	return make_uniq<CheapestPathLengthFunctionData>(context, csr_id);
}

bool CheapestPathLengthFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<CheapestPathLengthFunctionData>();
	return other.csr_id == csr_id;
}

} // namespace duckdb
