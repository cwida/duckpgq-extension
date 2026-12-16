#include "duckpgq/core/utils/csr_vertex_values.hpp"

#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq_state.hpp"

namespace duckdb {

const vector<int64_t> &ComputeCSRVertexValues(ClientContext &context, int32_t csr_id, const string &function_name,
                                              const CSRVertexKernel &kernel) {
	auto duckpgq_state = GetDuckPGQState(context);
	auto &slot = duckpgq_state->GetCSRVertexValues(csr_id);
	lock_guard<mutex> guard(slot.lock);
	if (slot.computed) {
		return slot.values;
	}
	auto &csr = duckpgq_state->GetCompleteCSR(csr_id, function_name);
	auto *v = reinterpret_cast<int64_t *>(csr.v);
	auto vertex_count = NumericCast<idx_t>(csr.VertexCount());
	slot.memory = DuckPGQMemoryReservation(context);
	slot.memory.Reserve(vertex_count * sizeof(int64_t));
	slot.values.resize(vertex_count);
	kernel(v, csr.e, vertex_count, slot.values);
	slot.computed = true;
	return slot.values;
}

} // namespace duckdb
