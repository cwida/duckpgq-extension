//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/memory_reservation.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

//! Memory that DuckPGQ allocates itself (the CSR, the working state of the path-finding functions), registered with
//! the buffer manager of the database. Reserve() counts the bytes against memory_limit before they are allocated, so
//! that a request beyond the limit fails with an Out of Memory Error instead of being allocated, and duckdb_memory()
//! reports them under the tag EXTENSION. The bytes are released when the reservation is destroyed or Release()d.
class DuckPGQMemoryReservation {
public:
	DuckPGQMemoryReservation() = default;
	explicit DuckPGQMemoryReservation(ClientContext &context) : db(context.db) {
	}
	~DuckPGQMemoryReservation() {
		Release();
	}
	DuckPGQMemoryReservation(const DuckPGQMemoryReservation &) = delete;
	DuckPGQMemoryReservation &operator=(const DuckPGQMemoryReservation &) = delete;
	DuckPGQMemoryReservation(DuckPGQMemoryReservation &&other) noexcept : db(std::move(other.db)), size(other.size) {
		other.size = 0;
	}
	DuckPGQMemoryReservation &operator=(DuckPGQMemoryReservation &&other) noexcept {
		if (this != &other) {
			Release();
			db = std::move(other.db);
			size = other.size;
			other.size = 0;
		}
		return *this;
	}

	//! Adds bytes to the reservation; throws OutOfMemoryException if they do not fit under memory_limit.
	void Reserve(idx_t bytes) {
		if (bytes == 0) {
			return;
		}
		D_ASSERT(db);
		BufferManager::GetBufferManager(*db).ReserveMemory(bytes);
		size += bytes;
	}
	//! Adds count elements of type T.
	template <class T>
	void Reserve(int64_t count) {
		Reserve(NumericCast<idx_t>(MaxValue<int64_t>(count, 0)) * sizeof(T));
	}
	//! Sets the reservation to bytes, reserving or releasing the difference.
	void Resize(idx_t bytes) {
		if (bytes > size) {
			Reserve(bytes - size);
		} else if (bytes < size) {
			BufferManager::GetBufferManager(*db).FreeReservedMemory(size - bytes);
			size = bytes;
		}
	}
	void Release() {
		if (db && size > 0) {
			BufferManager::GetBufferManager(*db).FreeReservedMemory(size);
		}
		size = 0;
	}
	idx_t Size() const {
		return size;
	}

private:
	//! Kept alive so that the buffer manager outlives the reservation.
	shared_ptr<DatabaseInstance> db;
	idx_t size = 0;
};

} // namespace duckdb
