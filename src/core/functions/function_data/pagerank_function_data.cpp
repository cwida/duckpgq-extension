#include "duckpgq/core/functions/function_data/pagerank_function_data.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

PageRankFunctionData::PageRankFunctionData(int32_t csr_id, double damping_factor, double convergence_threshold)
    : csr_id(csr_id), damping_factor(damping_factor), convergence_threshold(convergence_threshold) {
}

double PageRankFunctionData::CheckDampingFactor(const Value &damping_factor) {
	auto value = damping_factor.IsNull() ? -1.0 : damping_factor.GetValue<double>();
	// At 1 the walk never restarts, and the ranks need not converge
	if (!Value::IsFinite(value) || value < 0 || value >= 1) {
		throw InvalidInputException("The damping_factor of pagerank must be at least 0 and less than 1, got %s.",
		                            damping_factor.ToString());
	}
	return value;
}

double PageRankFunctionData::CheckConvergenceThreshold(const Value &convergence_threshold) {
	auto value = convergence_threshold.IsNull() ? 0.0 : convergence_threshold.GetValue<double>();
	if (!Value::IsFinite(value) || value <= 0) {
		throw InvalidInputException("The convergence_threshold of pagerank must be a positive number, got %s.",
		                            convergence_threshold.ToString());
	}
	return value;
}

unique_ptr<FunctionData> PageRankFunctionData::PageRankBind(BindScalarFunctionInput &input) {
	auto csr_id = BindCSRId(input);
	if (input.GetArguments().size() == 2) {
		return make_uniq<PageRankFunctionData>(csr_id, DEFAULT_DAMPING_FACTOR, DEFAULT_CONVERGENCE_THRESHOLD);
	}
	auto damping_factor = CheckDampingFactor(BindConstantArgument(input, 2, "pagerank", "damping_factor"));
	auto convergence_threshold =
	    CheckConvergenceThreshold(BindConstantArgument(input, 3, "pagerank", "convergence_threshold"));
	return make_uniq<PageRankFunctionData>(csr_id, damping_factor, convergence_threshold);
}

string PageRankFunctionData::SlotName() const {
	return "pagerank(damping_factor := " + Value::DOUBLE(damping_factor).ToString() +
	       ", convergence_threshold := " + Value::DOUBLE(convergence_threshold).ToString() + ")";
}

unique_ptr<FunctionData> PageRankFunctionData::Copy() const {
	return make_uniq<PageRankFunctionData>(csr_id, damping_factor, convergence_threshold);
}

bool PageRankFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<PageRankFunctionData>();
	return csr_id == other.csr_id && damping_factor == other.damping_factor &&
	       convergence_threshold == other.convergence_threshold;
}

} // namespace duckdb
