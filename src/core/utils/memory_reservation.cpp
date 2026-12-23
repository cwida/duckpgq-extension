#include "duckpgq/core/utils/memory_reservation.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/storage/buffer/buffer_pool.hpp"

namespace duckdb {

DuckPGQReservedMemory::DuckPGQReservedMemory(DatabaseInstance &db)
    : buffer_manager(BufferManager::GetBufferManager(db)) {
}

shared_ptr<DuckPGQReservedMemory> DuckPGQReservedMemory::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<DuckPGQReservedMemory>(ObjectType(), db);
}

void DuckPGQReservedMemory::Reserve(idx_t bytes) {
	auto limit = buffer_manager.GetMaxMemory();
	auto current = reserved.load();
	do {
		if (current > limit || bytes > limit - current) {
			throw OutOfMemoryException("failed to reserve memory data of size %s (%s/%s used)",
			                           StringUtil::BytesToHumanReadableString(bytes),
			                           StringUtil::BytesToHumanReadableString(buffer_manager.GetUsedMemory()),
			                           StringUtil::BytesToHumanReadableString(limit));
		}
	} while (!reserved.compare_exchange_weak(current, current + bytes));
	try {
		buffer_manager.ReserveMemory(bytes);
	} catch (...) {
		reserved -= bytes;
		throw;
	}
}

void DuckPGQReservedMemory::Account(idx_t bytes) {
	try {
		Reserve(bytes);
	} catch (const OutOfMemoryException &) {
		reserved += bytes;
		buffer_manager.GetBufferPool().UpdateUsedMemory(MemoryTag::EXTENSION, NumericCast<int64_t>(bytes));
	}
}

void DuckPGQReservedMemory::Free(idx_t bytes) {
	// The buffer manager first: a request that passes the check must find the memory free there
	buffer_manager.FreeReservedMemory(bytes);
	reserved -= bytes;
}

} // namespace duckdb
