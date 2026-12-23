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
#include "duckdb/storage/object_cache.hpp"

namespace duckdb {

//! The bytes DuckPGQ has reserved in a database, over all its connections. None of them can be evicted, so a request
//! that does not fit under memory_limit next to them is rejected before it reaches the buffer manager, which counts a
//! request as used memory while it evicts blocks for it: until it gives up, the allocations of every other query would
//! fail, and the blocks would be evicted for nothing. The sum includes requests the buffer manager is still evicting
//! blocks for, so a request can be rejected because of one that fails afterwards. Thread safe. One object per
//! database, kept in its object cache; it must not be used after the database is gone.
class DuckPGQReservedMemory : public ObjectCacheEntry {
public:
	explicit DuckPGQReservedMemory(DatabaseInstance &db);

	static shared_ptr<DuckPGQReservedMemory> Get(DatabaseInstance &db);

	//! Reserves bytes with the buffer manager; throws OutOfMemoryException if they do not fit under memory_limit.
	void Reserve(idx_t bytes);
	//! Counts bytes that are in use already: reserves them if they fit, and otherwise counts them beyond memory_limit.
	void Account(idx_t bytes);
	//! Returns bytes counted by Reserve() or Account().
	void Free(idx_t bytes);

	static string ObjectType() {
		return "duckpgq_reserved_memory";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	//! Never evicted
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}

private:
	BufferManager &buffer_manager;
	atomic<idx_t> reserved {0};
};

//! Memory that DuckPGQ allocates itself (the CSR, the working state of the path-finding functions), registered with
//! the buffer manager of the database. Reserve() counts the bytes against memory_limit before they are allocated, so
//! that a request beyond the limit fails with an Out of Memory Error instead of being allocated, and duckdb_memory()
//! reports them under the tag EXTENSION. The bytes are released when the reservation is destroyed or Release()d.
class DuckPGQMemoryReservation {
public:
	DuckPGQMemoryReservation() = default;
	explicit DuckPGQMemoryReservation(ClientContext &context) : db(context.db) {
	}
	explicit DuckPGQMemoryReservation(shared_ptr<DatabaseInstance> db_p) : db(std::move(db_p)) {
	}
	~DuckPGQMemoryReservation() {
		Release();
	}
	DuckPGQMemoryReservation(const DuckPGQMemoryReservation &) = delete;
	DuckPGQMemoryReservation &operator=(const DuckPGQMemoryReservation &) = delete;
	DuckPGQMemoryReservation(DuckPGQMemoryReservation &&other) noexcept
	    : db(std::move(other.db)), reserved_memory(std::move(other.reserved_memory)), size(other.size) {
		other.size = 0;
	}
	DuckPGQMemoryReservation &operator=(DuckPGQMemoryReservation &&other) noexcept {
		if (this != &other) {
			Release();
			reserved_memory = std::move(other.reserved_memory);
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
		if (!reserved_memory) {
			reserved_memory = DuckPGQReservedMemory::Get(*db);
		}
		reserved_memory->Reserve(bytes);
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
			reserved_memory->Free(size - bytes);
			size = bytes;
		}
	}
	void Release() {
		if (size > 0) {
			reserved_memory->Free(size);
		}
		size = 0;
	}
	idx_t Size() const {
		return size;
	}

private:
	//! Kept alive so that the buffer manager outlives the reservation.
	shared_ptr<DatabaseInstance> db;
	//! Looked up by the first Reserve()
	shared_ptr<DuckPGQReservedMemory> reserved_memory;
	idx_t size = 0;
};

//! The reservation of containers that grow as they are appended to (the frontier lists of a search, the edge buffers
//! of a build), whose size is not known before. Add() counts the bytes appended and reserves them once they amount
//! to STEP, so a structure that stays small costs no call to the buffer manager, and at most one step per
//! reservation is in use without being counted. Not thread safe: one per thread, or used from a serial step. It
//! only keeps the context until its first step, so one per search of a query of many searches costs nothing.
class DuckPGQSteppedMemoryReservation {
public:
	static constexpr idx_t STEP = idx_t(1) << 16;

	DuckPGQSteppedMemoryReservation() = default;
	explicit DuckPGQSteppedMemoryReservation(ClientContext &context_p) : context(&context_p) {
	}

	//! Counts bytes appended; throws OutOfMemoryException when a step does not fit under memory_limit.
	void Add(idx_t bytes) {
		pending += bytes;
		if (pending >= STEP) {
			D_ASSERT(context);
			if (!bound) {
				memory = DuckPGQMemoryReservation(*context);
				bound = true;
			}
			memory.Reserve(pending);
			pending = 0;
		}
	}
	void Release() {
		memory.Release();
		pending = 0;
	}
	//! Bytes reserved so far (without the step being counted)
	idx_t Size() const {
		return memory.Size();
	}

private:
	optional_ptr<ClientContext> context;
	DuckPGQMemoryReservation memory;
	bool bound = false;
	idx_t pending = 0;
};

} // namespace duckdb
