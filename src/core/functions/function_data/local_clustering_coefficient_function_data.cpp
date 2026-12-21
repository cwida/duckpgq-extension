#include "duckpgq/core/functions/function_data/local_clustering_coefficient_function_data.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

LocalClusteringCoefficientFunctionData::LocalClusteringCoefficientFunctionData(int32_t csr_id) : csr_id(csr_id) {
}

unique_ptr<FunctionData>
LocalClusteringCoefficientFunctionData::LocalClusteringCoefficientBind(BindScalarFunctionInput &input) {
	return make_uniq<LocalClusteringCoefficientFunctionData>(BindCSRId(input));
}

unique_ptr<FunctionData> LocalClusteringCoefficientFunctionData::Copy() const {
	return make_uniq<LocalClusteringCoefficientFunctionData>(csr_id);
}

bool LocalClusteringCoefficientFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<LocalClusteringCoefficientFunctionData>();
	return other.csr_id == csr_id;
}

} // namespace duckdb
