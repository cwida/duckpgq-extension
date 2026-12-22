#pragma once

#include "duckdb/common/bit_utils.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include <unordered_set>

namespace duckdb {

//! The distances of the destinations a source group found. Appended as they are found, sorted by destination once
//! the search is over (Seal) and then looked up by binary search: one array per group, where a hash map would hold a
//! node per destination.
class TargetDistances {
public:
	void Set(uint32_t target, int64_t distance) {
		entries.emplace_back(target, NumericCast<int32_t>(distance));
		sealed = false;
	}
	void Seal() {
		std::sort(entries.begin(), entries.end());
		sealed = true;
	}
	const vector<std::pair<uint32_t, int32_t>> &Entries() const {
		return entries;
	}
	void Clear() {
		entries.clear();
		sealed = false;
	}
	//! -1 when the destination was not found
	int64_t Find(uint32_t target) const {
		if (!sealed) {
			// Not reached by a search that ends with Seal(): the few entries a group has before it runs
			for (auto &entry : entries) {
				if (entry.first == target) {
					return entry.second;
				}
			}
			return -1;
		}
		auto found = std::lower_bound(entries.begin(), entries.end(), std::make_pair(target, int32_t(-1)));
		return found != entries.end() && found->first == target ? found->second : -1;
	}

private:
	vector<std::pair<uint32_t, int32_t>> entries;
	bool sealed = false;
};

//! The destinations of one source group: a hash set while they are few, a bitmap over the vertex ids once a group
//! targets a large part of the graph (sources x all vertices registers one entry per vertex per group)
class SourceGroupTargets {
public:
	void Reserve(idx_t expected_count, idx_t v_size) {
		if (!use_bits && expected_count * 64 > v_size) {
			use_bits = true;
			bits.assign((v_size + 63) / 64, 0);
			for (auto value : set) {
				bits[value >> 6] |= uint64_t(1) << (value & 63);
			}
			set.clear();
		}
	}

	//! True when the value was not registered before
	bool Insert(uint32_t value) {
		if (use_bits) {
			auto &word = bits[value >> 6];
			auto mask = uint64_t(1) << (value & 63);
			if (word & mask) {
				return false;
			}
			word |= mask;
			count++;
			return true;
		}
		return set.insert(value).second;
	}

	bool Contains(uint32_t value) const {
		if (use_bits) {
			return (bits[value >> 6] >> (value & 63)) & 1;
		}
		return set.count(value) != 0;
	}

	bool Empty() const {
		return use_bits ? count == 0 : set.empty();
	}

	//! Every registered value, in ascending order for the bitmap and in set order otherwise
	template <class FUNC>
	void ForEach(FUNC &&fn) const {
		if (use_bits) {
			for (idx_t word_idx = 0; word_idx < bits.size(); word_idx++) {
				auto word = bits[word_idx];
				while (word) {
					auto bit = CountZeros<uint64_t>::Trailing(word);
					fn(NumericCast<uint32_t>(word_idx * 64 + bit));
					word &= word - 1;
				}
			}
			return;
		}
		for (auto value : set) {
			fn(value);
		}
	}

	void Release() {
		std::unordered_set<uint32_t>().swap(set);
		vector<uint64_t>().swap(bits);
		use_bits = false;
		count = 0;
	}

private:
	std::unordered_set<uint32_t> set;
	vector<uint64_t> bits;
	bool use_bits = false;
	idx_t count = 0;
};
} // namespace duckdb
