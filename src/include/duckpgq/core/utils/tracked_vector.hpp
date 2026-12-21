//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/tracked_vector.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"

namespace duckdb {

//! A vector that grows at the back while a query runs (a stack, a heap, a list of results), whose capacity is counted
//! against memory_limit before it is allocated: a growth beyond the limit fails with an Out of Memory Error.
template <class T>
class TrackedVector {
public:
	static constexpr idx_t DEFAULT_INITIAL_CAPACITY = 64;

	explicit TrackedVector(ClientContext &context, idx_t initial_capacity = DEFAULT_INITIAL_CAPACITY)
	    : initial_capacity(initial_capacity), memory(context) {
	}

	template <class... ARGS>
	void EmplaceBack(ARGS &&... args) {
		if (values.size() == values.capacity()) {
			auto capacity = MaxValue<idx_t>(initial_capacity, 2 * values.capacity());
			memory.Resize(capacity * sizeof(T));
			values.reserve(capacity);
		}
		values.emplace_back(std::forward<ARGS>(args)...);
	}
	void PopBack() {
		values.pop_back();
	}
	//! Drops the elements from [size] on; the capacity stays.
	void Truncate(idx_t size) {
		D_ASSERT(size <= values.size());
		values.resize(size);
	}

	T &Back() {
		return values.back();
	}
	T &operator[](idx_t index) {
		return values[index];
	}
	const T &operator[](idx_t index) const {
		return values[index];
	}
	idx_t Size() const {
		return values.size();
	}
	bool Empty() const {
		return values.empty();
	}
	typename vector<T>::iterator begin() {
		return values.begin();
	}
	typename vector<T>::iterator end() {
		return values.end();
	}

private:
	idx_t initial_capacity;
	vector<T> values;
	DuckPGQMemoryReservation memory;
};

} // namespace duckdb
