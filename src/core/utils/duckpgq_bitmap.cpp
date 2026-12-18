#include "duckpgq/core/utils/duckpgq_bitmap.hpp"

namespace duckdb {

static constexpr size_t BITS_PER_WORD = 64;

DuckPGQBitmap::DuckPGQBitmap(ClientContext &context, size_t size) : memory(context) {
	auto words = (size + BITS_PER_WORD - 1) / BITS_PER_WORD;
	memory.Reserve(words * sizeof(uint64_t));
	bitmap.resize(words, 0);
}

void DuckPGQBitmap::set(size_t index) {
	bitmap[index / BITS_PER_WORD] |= (1ULL << (index % BITS_PER_WORD));
}

bool DuckPGQBitmap::test(size_t index) const {
	return (bitmap[index / BITS_PER_WORD] & (1ULL << (index % BITS_PER_WORD))) != 0;
}

void DuckPGQBitmap::reset() {
	fill(bitmap.begin(), bitmap.end(), 0);
}

} // namespace duckdb
