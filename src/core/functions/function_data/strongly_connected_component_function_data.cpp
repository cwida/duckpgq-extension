#include "duckpgq/core/functions/function_data/strongly_connected_component_function_data.hpp"

#include "duckdb/execution/expression_executor.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

StronglyConnectedComponentFunctionData::StronglyConnectedComponentFunctionData(ClientContext &context, int32_t csr_id)
    : context(context), csr_id(csr_id), computed(false) {
}

unique_ptr<FunctionData>
StronglyConnectedComponentFunctionData::StronglyConnectedComponentBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}

	int32_t csr_id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]).GetValue<int32_t>();
	auto duckpgq_state = GetDuckPGQState(context);
	duckpgq_state->csr_to_delete.insert(csr_id);

	return make_uniq<StronglyConnectedComponentFunctionData>(context, csr_id);
}

unique_ptr<FunctionData> StronglyConnectedComponentFunctionData::Copy() const {
	return make_uniq<StronglyConnectedComponentFunctionData>(context, csr_id);
}

bool StronglyConnectedComponentFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<StronglyConnectedComponentFunctionData>();
	return csr_id == other.csr_id;
}

} // namespace duckdb
