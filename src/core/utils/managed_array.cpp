#include "duckpgq/core/utils/managed_array.hpp"

namespace duckdb {

void MemoryReservation::Set(BufferManager &manager, idx_t bytes) {
	if (!reserved_memory) {
		reserved_memory = DuckPGQReservedMemory::Get(manager.GetDatabase());
	}
	if (bytes > reserved) {
		reserved_memory->Account(bytes - reserved);
	} else if (bytes < reserved) {
		reserved_memory->Free(reserved - bytes);
	}
	reserved = bytes;
}

void MemoryReservation::Reset() {
	if (reserved > 0) {
		reserved_memory->Free(reserved);
		reserved = 0;
	}
}

} // namespace duckdb
