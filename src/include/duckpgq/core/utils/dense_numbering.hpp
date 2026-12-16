//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/dense_numbering.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"

namespace duckdb {

//! Numbers the count values of a partition 0, 1, ... in order of first occurrence and writes the numbers to out, which
//! may be the partition itself. Every value is below id_count, and the largest value of ID is not one of them.
//! Returns the number of distinct values.
template <class ID, class OUT>
idx_t RenumberDensely(ClientContext &context, const ID *partition, idx_t count, idx_t id_count, OUT *out) {
	DuckPGQMemoryReservation memory(context);
	memory.Reserve(id_count * sizeof(ID));
	unsafe_vector<ID> new_id(id_count, NumericLimits<ID>::Maximum());
	idx_t next = 0;
	for (idx_t i = 0; i < count; i++) {
		auto id = partition[i];
		if (new_id[id] == NumericLimits<ID>::Maximum()) {
			new_id[id] = ID(next++);
		}
		out[i] = OUT(new_id[id]);
	}
	return next;
}

template <class ID>
idx_t RenumberDensely(ClientContext &context, unsafe_vector<ID> &partition, idx_t id_count) {
	return RenumberDensely(context, partition.data(), partition.size(), id_count, partition.data());
}

} // namespace duckdb
