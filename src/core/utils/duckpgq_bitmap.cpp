#include "duckpgq/core/utils/duckpgq_bitmap.hpp"

namespace duckdb {

DuckPGQBitmap::DuckPGQBitmap(ClientContext &context, idx_t size) : memory(context), size(size) {
	auto entry_count = ValidityMask::EntryCount(size);
	memory.Reserve(entry_count * sizeof(validity_t));
	entries.resize(entry_count, 0);
	bits.Initialize(entries.data(), size);
}

void DuckPGQBitmap::set(idx_t index) {
	bits.SetValidUnsafe(index);
}

bool DuckPGQBitmap::test(idx_t index) const {
	return bits.RowIsValidUnsafe(index);
}

void DuckPGQBitmap::clear(idx_t index) {
	bits.SetInvalidUnsafe(index);
}

void DuckPGQBitmap::reset() {
	bits.SetAllInvalid(size);
}

} // namespace duckdb
