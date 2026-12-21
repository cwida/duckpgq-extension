#include "duckpgq/core/functions/function_data/strongly_connected_component_function_data.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

StronglyConnectedComponentFunctionData::StronglyConnectedComponentFunctionData(int32_t csr_id) : csr_id(csr_id) {
}

unique_ptr<FunctionData>
StronglyConnectedComponentFunctionData::StronglyConnectedComponentBind(BindScalarFunctionInput &input) {
	return make_uniq<StronglyConnectedComponentFunctionData>(BindCSRId(input));
}

unique_ptr<FunctionData> StronglyConnectedComponentFunctionData::Copy() const {
	return make_uniq<StronglyConnectedComponentFunctionData>(csr_id);
}

bool StronglyConnectedComponentFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<StronglyConnectedComponentFunctionData>();
	return csr_id == other.csr_id;
}

} // namespace duckdb
