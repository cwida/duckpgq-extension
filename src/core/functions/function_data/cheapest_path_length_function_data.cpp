#include "duckpgq/core/functions/function_data/cheapest_path_length_function_data.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckdb/execution/expression_executor.hpp"

namespace duckdb {

static LogicalType CheapestPathLengthType(bool integer_weights) {
	return integer_weights ? LogicalType::BIGINT : LogicalType::DOUBLE;
}

unique_ptr<FunctionData> CheapestPathLengthFunctionData::CheapestPathLengthBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto csr_id = BindCSRId(input);
	CSR *csr = GetDuckPGQState(context)->GetCSR(csr_id);
	if (!(csr->initialized_v && csr->initialized_e && csr->initialized_w)) {
		throw ConstraintException("Need to initialize CSR before doing cheapest path");
	}
	auto integer_weights = csr->WeightType() == CSRWeightType::INT64;
	input.GetBoundFunction().SetReturnType(CheapestPathLengthType(integer_weights));
	return make_uniq<CheapestPathLengthFunctionData>(csr_id, integer_weights, false);
}

unique_ptr<FunctionData> CheapestPathLengthFunctionData::CheapestPathLengthTypedBind(BindScalarFunctionInput &input) {
	auto csr_id = BindCSRId(input);
	auto weight_type = BindConstantArgument(input, 4, CHEAPEST_PATH_LENGTH, "weight type");
	if (weight_type.IsNull()) {
		throw InvalidInputException("The weight type of %s must not be NULL.", CHEAPEST_PATH_LENGTH);
	}
	auto integer_weights = weight_type.GetValue<bool>();
	input.GetBoundFunction().SetReturnType(CheapestPathLengthType(integer_weights));
	return make_uniq<CheapestPathLengthFunctionData>(csr_id, integer_weights, true);
}

unique_ptr<FunctionData> CheapestPathLengthFunctionData::Copy() const {
	return make_uniq<CheapestPathLengthFunctionData>(csr_id, integer_weights, non_negative_weights);
}

bool CheapestPathLengthFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<CheapestPathLengthFunctionData>();
	return other.csr_id == csr_id && other.integer_weights == integer_weights &&
	       other.non_negative_weights == non_negative_weights;
}

} // namespace duckdb
