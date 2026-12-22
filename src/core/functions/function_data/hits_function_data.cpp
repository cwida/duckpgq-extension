#include "duckpgq/core/functions/function_data/hits_function_data.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

HITSFunctionData::HITSFunctionData(int32_t csr_id, int64_t max_iterations, double tolerance)
    : csr_id(csr_id), max_iterations(max_iterations), tolerance(tolerance) {
}

int64_t HITSFunctionData::CheckMaxIterations(const Value &max_iterations) {
	auto value = max_iterations.IsNull() ? 0 : max_iterations.GetValue<int64_t>();
	if (value <= 0) {
		throw InvalidInputException("The max_iterations of hits must be a positive integer, got %s.",
		                            max_iterations.ToString());
	}
	return value;
}

double HITSFunctionData::CheckTolerance(const Value &tolerance) {
	auto value = tolerance.IsNull() ? -1.0 : tolerance.GetValue<double>();
	if (!Value::IsFinite(value) || value < 0) {
		throw InvalidInputException("The tolerance of hits must be a finite, non-negative number, got %s.",
		                            tolerance.ToString());
	}
	return value;
}

unique_ptr<FunctionData> HITSFunctionData::HITSBind(BindScalarFunctionInput &input) {
	auto csr_id = BindCSRId(input);
	auto max_iterations = CheckMaxIterations(BindConstantArgument(input, 2, "hits", "max_iterations"));
	auto tolerance = CheckTolerance(BindConstantArgument(input, 3, "hits", "tolerance"));
	return make_uniq<HITSFunctionData>(csr_id, max_iterations, tolerance);
}

string HITSFunctionData::SlotName() const {
	return "hits(max_iterations := " + to_string(max_iterations) +
	       ", tolerance := " + Value::DOUBLE(tolerance).ToString() + ")";
}

unique_ptr<FunctionData> HITSFunctionData::Copy() const {
	return make_uniq<HITSFunctionData>(csr_id, max_iterations, tolerance);
}

bool HITSFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<HITSFunctionData>();
	return csr_id == other.csr_id && max_iterations == other.max_iterations && tolerance == other.tolerance;
}

} // namespace duckdb
