#include "duckpgq/core/functions/function_data/k_core_function_data.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

KCoreFunctionData::KCoreFunctionData(int32_t csr_id) : csr_id(csr_id) {
}

unique_ptr<FunctionData> KCoreFunctionData::KCoreBind(BindScalarFunctionInput &input) {
	return make_uniq<KCoreFunctionData>(BindCSRId(input));
}

unique_ptr<FunctionData> KCoreFunctionData::Copy() const {
	return make_uniq<KCoreFunctionData>(csr_id);
}

bool KCoreFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<KCoreFunctionData>();
	return csr_id == other.csr_id;
}

} // namespace duckdb
