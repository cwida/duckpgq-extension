#include "duckpgq/core/utils/csr_vertex_values.hpp"

#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq_state.hpp"

namespace duckdb {

CSRVertexValuesBase &GetCSRVertexValuesSlot(ClientContext &context, int32_t csr_id, const string &function_name,
                                            const std::function<unique_ptr<CSRVertexValuesBase>()> &make) {
	return GetDuckPGQState(context)->GetCSRVertexValues(csr_id, function_name, make);
}

CSR &GetCompleteCSR(ClientContext &context, int32_t csr_id, const string &function_name) {
	return GetDuckPGQState(context)->GetCompleteCSR(csr_id, function_name);
}

} // namespace duckdb
