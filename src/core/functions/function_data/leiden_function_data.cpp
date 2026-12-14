#include "duckpgq/core/functions/function_data/leiden_function_data.hpp"

#include "duckdb/execution/expression_executor.hpp"

#include <cmath>

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

LeidenFunctionData::LeidenFunctionData(ClientContext &context, int32_t csr_id, double resolution)
    : context(context), csr_id(csr_id), resolution(resolution), computed(false) {
}

double LeidenFunctionData::CheckResolution(const Value &resolution) {
	auto value = resolution.IsNull() ? 0.0 : resolution.GetValue<double>();
	if (!(value > 0) || !std::isfinite(value)) {
		throw InvalidInputException("The resolution of leiden must be a positive number, got %s.",
		                            resolution.ToString());
	}
	return value;
}

unique_ptr<FunctionData> LeidenFunctionData::LeidenBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}
	if (!arguments[2]->IsFoldable()) {
		throw InvalidInputException("The resolution of leiden must be constant.");
	}

	int32_t csr_id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]).GetValue<int32_t>();
	auto resolution_value = ExpressionExecutor::EvaluateScalar(context, *arguments[2]);
	auto resolution = CheckResolution(resolution_value);
	auto duckpgq_state = GetDuckPGQState(context);
	duckpgq_state->csr_to_delete.insert(csr_id);

	return make_uniq<LeidenFunctionData>(context, csr_id, resolution);
}

unique_ptr<FunctionData> LeidenFunctionData::Copy() const {
	auto result = make_uniq<LeidenFunctionData>(context, csr_id, resolution);
	result->computed = computed;
	if (computed) {
		result->community_memory = DuckPGQMemoryReservation(context);
		result->community_memory.Reserve(community.size() * sizeof(int64_t));
	}
	result->community = community;
	return std::move(result);
}

bool LeidenFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<LeidenFunctionData>();
	return csr_id == other.csr_id && resolution == other.resolution && computed == other.computed &&
	       community == other.community;
}

} // namespace duckdb
