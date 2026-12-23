//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/duckpgq_bitmap.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/common/vector.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"

namespace duckdb {

//! A set of the numbers 0 .. size - 1, one bit each, counted against memory_limit before it is allocated. The bits are
//! laid out and addressed by DuckDB's ValidityMask, with "valid" meaning "in the set".
class DuckPGQBitmap {
public:
	DuckPGQBitmap(ClientContext &context, idx_t size);
	void set(idx_t index);
	bool test(idx_t index) const;
	//! Clears one bit; cheaper than reset() when only a few bits were set.
	void clear(idx_t index);
	void reset();

private:
	DuckPGQMemoryReservation memory;
	idx_t size;
	vector<validity_t> entries;
	//! A view of entries
	ValidityMask bits;
};

} // namespace duckdb
