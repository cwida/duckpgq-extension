#include "duckpgq/core/functions/function_data/weakly_connected_component_function_data.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

WeaklyConnectedComponentFunctionData::WeaklyConnectedComponentFunctionData(int32_t csr_id) : csr_id(csr_id) {
}

unique_ptr<FunctionData>
WeaklyConnectedComponentFunctionData::WeaklyConnectedComponentBind(BindScalarFunctionInput &input) {
	return make_uniq<WeaklyConnectedComponentFunctionData>(BindCSRId(input));
}

unique_ptr<FunctionData> WeaklyConnectedComponentFunctionData::Copy() const {
	return make_uniq<WeaklyConnectedComponentFunctionData>(csr_id);
}

bool WeaklyConnectedComponentFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<WeaklyConnectedComponentFunctionData>();
	return csr_id == other.csr_id;
}

} // namespace duckdb
