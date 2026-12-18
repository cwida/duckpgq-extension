//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/duckpgq_bitmap.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"
#include "duckdb/common/vector.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"

namespace duckdb {

//! A set of the numbers 0 .. size - 1, one bit each, counted against memory_limit before it is allocated
class DuckPGQBitmap {
public:
	DuckPGQBitmap(ClientContext &context, size_t size);
	void set(size_t index);
	bool test(size_t index) const;
	void reset();

private:
	DuckPGQMemoryReservation memory;
	vector<uint64_t> bitmap;
};

} // namespace duckdb
