//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/weighted_search.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/operator/add.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/interrupt_checker.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"

#include <algorithm>
#include <type_traits>

namespace duckdb {

//! Throws when a weight is negative or NaN: the searches over weighted CSRs need non-negative edge weights.
//! [weight_name] is what the error calls a weight.
template <class T>
void CheckNonNegativeWeight(T weight, const char *function_name, const char *weight_name = "weight") {
	// The negated comparison also rejects NaN.
	if (!(weight >= T(0))) {
		throw InvalidInputException("%s requires non-negative edge %ss, found the %s %s", function_name, weight_name,
		                            weight_name, Value::CreateValue<T>(weight).ToString());
	}
}

template <class T>
void CheckNonNegativeWeights(ClientContext &context, const vector<T> &weights, const char *function_name,
                             const char *weight_name = "weight") {
	InterruptChecker interrupt(context);
	for (idx_t index = 0; index < weights.size(); index++) {
		interrupt.Step();
		CheckNonNegativeWeight(weights[index], function_name, weight_name);
	}
}

//! The length of a path extended by an edge; throws when an integer length overflows BIGINT.
template <class T>
T AddPathLength(T length, T weight, const char *function_name) {
	if constexpr (std::is_integral<T>::value) {
		T result;
		if (!TryAddOperator::Operation<T, T, T>(length, weight, result)) {
			throw OutOfRangeException("%s: the length of a path overflows BIGINT", function_name);
		}
		return result;
	} else {
		return length + weight;
	}
}

//! A binary min-heap of (key, vertex) whose buffer is counted against memory_limit before it grows.
template <class K>
class WeightedSearchHeap {
public:
	using entry_t = pair<K, int64_t>;

	explicit WeightedSearchHeap(ClientContext &context) : memory(context) {
	}
	bool Empty() const {
		return entries.empty();
	}
	void Push(K key, int64_t vertex) {
		if (entries.size() == entries.capacity()) {
			auto capacity = MaxValue<idx_t>(INITIAL_CAPACITY, 2 * entries.capacity());
			memory.Resize(capacity * sizeof(entry_t));
			entries.reserve(capacity);
		}
		entries.emplace_back(key, vertex);
		std::push_heap(entries.begin(), entries.end(), EntryGreater());
	}
	entry_t Pop() {
		std::pop_heap(entries.begin(), entries.end(), EntryGreater());
		auto top = entries.back();
		entries.pop_back();
		return top;
	}

private:
	//! Orders entries so that the one with the smallest key is on top.
	struct EntryGreater {
		bool operator()(const entry_t &left, const entry_t &right) const {
			return left > right;
		}
	};

	static constexpr idx_t INITIAL_CAPACITY = 1024;
	vector<entry_t> entries;
	DuckPGQMemoryReservation memory;
};

//! Settles the vertices the source reaches in the order of their distance plus estimate(vertex): Dijkstra's
//! algorithm with a zero estimate, A* with a consistent one. distance and reached are sized by the caller.
//! on_reach(vertex, from) runs when a cheaper path to vertex is found; on_settle(vertex) returns true to stop.
template <class T, class ESTIMATE, class ON_REACH, class ON_SETTLE>
void RunWeightedSearch(ClientContext &context, const CSR &csr, int64_t source, const vector<T> &weights,
                       vector<T> &distance, vector<bool> &reached, const char *function_name, ESTIMATE &&estimate,
                       ON_REACH &&on_reach, ON_SETTLE &&on_settle) {
	using key_t = decltype(estimate(source));
	auto vertex_count = distance.size();
	DuckPGQMemoryReservation settled_memory(context);
	settled_memory.Reserve((vertex_count + 7) / 8);
	vector<bool> settled(vertex_count, false);
	WeightedSearchHeap<key_t> queue(context);
	reached[source] = true;
	queue.Push(estimate(source), source);
	while (!queue.Empty()) {
		context.InterruptCheck();
		auto vertex = queue.Pop().second;
		if (settled[vertex]) {
			// A cheaper entry for this vertex was popped before.
			continue;
		}
		settled[vertex] = true;
		if (on_settle(vertex)) {
			return;
		}
		for (int64_t index = csr.v[vertex]; index < csr.v[vertex + 1]; index++) {
			auto neighbour = csr.e[index];
			if (settled[neighbour]) {
				continue;
			}
			auto candidate = AddPathLength(distance[vertex], weights[index], function_name);
			if (!reached[neighbour] || candidate < distance[neighbour]) {
				reached[neighbour] = true;
				distance[neighbour] = candidate;
				on_reach(neighbour, vertex);
				queue.Push(static_cast<key_t>(candidate) + estimate(neighbour), neighbour);
			}
		}
	}
}

} // namespace duckdb
