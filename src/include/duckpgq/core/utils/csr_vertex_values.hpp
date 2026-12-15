//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/csr_vertex_values.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"

#include <functional>

namespace duckdb {

//! One value per vertex of a CSR, computed by the first chunk of the query that needs them. It belongs to the query,
//! not to the plan: DuckPGQState keeps it next to the CSR and drops it with the CSR at the end of the query.
struct CSRVertexValues {
	mutex lock;
	bool computed = false;
	//! Indexed by the rowid of the vertex
	vector<int64_t> values;
	//! The memory of values, counted against memory_limit
	DuckPGQMemoryReservation memory;
};

//! Fills values, which has vertex_count elements, from the CSR arrays v and e
using CSRVertexKernel =
    std::function<void(const int64_t *v, const vector<int64_t> &e, idx_t vertex_count, vector<int64_t> &values)>;

//! The values of every vertex of CSR [csr_id] of the running query, computed once by [kernel]. [function_name] names
//! the caller in the error for a CSR that does not exist or is not built.
const vector<int64_t> &ComputeCSRVertexValues(ClientContext &context, int32_t csr_id, const string &function_name,
                                              const CSRVertexKernel &kernel);

} // namespace duckdb
