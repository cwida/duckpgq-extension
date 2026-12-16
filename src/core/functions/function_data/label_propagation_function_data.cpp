#include "duckpgq/core/functions/function_data/label_propagation_function_data.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

LabelPropagationFunctionData::LabelPropagationFunctionData(int32_t csr_id, int64_t max_iterations, int64_t seed)
    : csr_id(csr_id), max_iterations(max_iterations), seed(seed) {
}

int64_t LabelPropagationFunctionData::CheckMaxIterations(const Value &max_iterations) {
	auto value = max_iterations.IsNull() ? 0 : max_iterations.GetValue<int64_t>();
	if (value <= 0) {
		throw InvalidInputException("The max_iterations of label_propagation must be a positive integer, got %s.",
		                            max_iterations.ToString());
	}
	return value;
}

int64_t LabelPropagationFunctionData::CheckSeed(const Value &seed) {
	auto value = seed.IsNull() ? -1 : seed.GetValue<int64_t>();
	if (value < 0) {
		throw InvalidInputException("The seed of label_propagation must be a non-negative integer, got %s.",
		                            seed.ToString());
	}
	return value;
}

unique_ptr<FunctionData> LabelPropagationFunctionData::LabelPropagationBind(BindScalarFunctionInput &input) {
	auto csr_id = BindCSRId(input);
	auto max_iterations = CheckMaxIterations(BindConstantArgument(input, 2, "label_propagation", "max_iterations"));
	auto seed = CheckSeed(BindConstantArgument(input, 3, "label_propagation", "seed"));
	return make_uniq<LabelPropagationFunctionData>(csr_id, max_iterations, seed);
}

unique_ptr<FunctionData> LabelPropagationFunctionData::Copy() const {
	return make_uniq<LabelPropagationFunctionData>(csr_id, max_iterations, seed);
}

bool LabelPropagationFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<LabelPropagationFunctionData>();
	return csr_id == other.csr_id && max_iterations == other.max_iterations && seed == other.seed;
}

} // namespace duckdb
