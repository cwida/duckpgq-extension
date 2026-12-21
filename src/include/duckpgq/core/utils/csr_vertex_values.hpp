//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/csr_vertex_values.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"

#include <functional>

namespace duckdb {

//! The values a kernel computed for every vertex of a CSR, by the first chunk of the query that needs them. They belong
//! to the query, not to the plan: DuckPGQState keeps them next to the CSR, one slot per kernel, and drops them with the
//! CSR at the end of the query.
struct CSRVertexValuesBase {
	virtual ~CSRVertexValuesBase() = default;

	mutex lock;
	bool computed = false;
	//! The memory of the values, counted against memory_limit
	DuckPGQMemoryReservation memory;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
};

template <class T>
struct CSRVertexValues : CSRVertexValuesBase {
	//! Indexed by the rowid of the vertex
	vector<T> values;
};

//! Fills values, which has vertex_count elements, from the CSR arrays v and e
template <class T>
using CSRVertexKernel =
    std::function<void(const int64_t *v, const vector<int64_t> &e, idx_t vertex_count, vector<T> &values)>;

//! The slot of kernel [function_name] for CSR [csr_id] of the running query, made by [make] on first use
CSRVertexValuesBase &GetCSRVertexValuesSlot(ClientContext &context, int32_t csr_id, const string &function_name,
                                            const std::function<unique_ptr<CSRVertexValuesBase>()> &make);

//! CSR [csr_id] of the running query, completed as a graph without edges when no edge reached it
//! (DuckPGQState::GetCompleteCSR). Throws an InvalidInputException naming [function_name] when it does not exist or
//! its vertices are not built.
CSR &GetCompleteCSR(ClientContext &context, int32_t csr_id, const string &function_name);

//! The values of every vertex of CSR [csr_id] of the running query, computed once by [kernel], under the lock of the
//! slot [slot_name], so that every thread of the query reads the same values. [function_name] names the caller in the
//! error for a CSR that does not exist or is not built.
template <class T>
const vector<T> &ComputeCSRVertexValues(ClientContext &context, int32_t csr_id, const string &function_name,
                                        const string &slot_name, const CSRVertexKernel<T> &kernel) {
	auto &slot = GetCSRVertexValuesSlot(context, csr_id, slot_name, []() -> unique_ptr<CSRVertexValuesBase> {
		             return make_uniq<CSRVertexValues<T>>();
	             }).template Cast<CSRVertexValues<T>>();
	lock_guard<mutex> guard(slot.lock);
	if (slot.computed) {
		return slot.values;
	}
	auto &csr = GetCompleteCSR(context, csr_id, function_name);
	auto *v = reinterpret_cast<int64_t *>(csr.v);
	auto vertex_count = csr.VertexCount();
	slot.memory = DuckPGQMemoryReservation(context);
	slot.memory.Reserve(vertex_count * sizeof(T));
	slot.values.resize(vertex_count);
	kernel(v, csr.e, vertex_count, slot.values);
	slot.computed = true;
	return slot.values;
}

//! ComputeCSRVertexValues with the slot named after the function, for a kernel that computes one result per CSR
template <class T>
const vector<T> &ComputeCSRVertexValues(ClientContext &context, int32_t csr_id, const string &function_name,
                                        const CSRVertexKernel<T> &kernel) {
	return ComputeCSRVertexValues<T>(context, csr_id, function_name, function_name, kernel);
}

} // namespace duckdb
