#include "duckpgq/core/utils/csr_vertex_values.hpp"

#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq_state.hpp"

namespace duckdb {

CSRVertexValuesBase &GetCSRVertexValuesSlot(ClientContext &context, int32_t csr_id, const string &function_name,
                                            const std::function<unique_ptr<CSRVertexValuesBase>()> &make) {
	return GetDuckPGQState(context)->GetCSRVertexValues(csr_id, function_name, make);
}

CSR &GetBuiltCSR(ClientContext &context, int32_t csr_id, const string &function_name) {
	auto csr = GetDuckPGQState(context)->TryGetCSR(csr_id);
	if (!csr) {
		throw InvalidInputException("CSR not found. Is the graph populated?");
	}
	if (!(csr->initialized_v && csr->initialized_e)) {
		throw InvalidInputException("Need to initialize CSR before running %s.", function_name);
	}
	return *csr;
}

} // namespace duckdb
