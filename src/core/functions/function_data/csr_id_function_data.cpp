#include "duckpgq/core/functions/function_data/csr_id_function_data.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

CSRIdFunctionData::CSRIdFunctionData(int32_t csr_id) : csr_id(csr_id) {
}

unique_ptr<FunctionData> CSRIdFunctionData::Bind(BindScalarFunctionInput &input) {
	return make_uniq<CSRIdFunctionData>(BindCSRId(input));
}

unique_ptr<FunctionData> CSRIdFunctionData::Copy() const {
	return make_uniq<CSRIdFunctionData>(csr_id);
}

bool CSRIdFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<CSRIdFunctionData>();
	return csr_id == other.csr_id;
}

} // namespace duckdb
