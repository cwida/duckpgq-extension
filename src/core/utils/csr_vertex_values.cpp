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
	auto csr = duckpgq_state->TryGetCSR(csr_id);
	if (!csr) {
		throw InvalidInputException("CSR not found. Is the graph populated?");
	}
	if (!(csr->initialized_v && csr->initialized_e)) {
		throw InvalidInputException("Need to initialize CSR before running %s.", function_name);
	}
	auto *v = reinterpret_cast<int64_t *>(csr->v);
	auto vertex_count = NumericCast<idx_t>(csr->vsize - 2);
	slot.memory = DuckPGQMemoryReservation(context);
	slot.memory.Reserve(vertex_count * sizeof(int64_t));
	slot.values.resize(vertex_count);
	kernel(v, csr->e, vertex_count, slot.values);
	slot.computed = true;
	return slot.values;
}

} // namespace duckdb
