#include "duckdb/parser/constraints/foreign_key_constraint.hpp"
#include "duckdb/common/bit_utils.hpp"
#include "duckpgq/core/utils/parallel_for.hpp"
#include "duckpgq/core/index/csr_index.hpp"
#include "duckdb/main/attached_database.hpp"

#include "duckpgq/core/operator/bidirectional_pair_search.hpp"
#include "duckpgq/core/operator/partitioned_csr_geometry.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/csr_build.hpp"
#include "duckpgq/core/utils/interrupt_checker.hpp"
#include "duckpgq/parser/property_graph_table.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/partial_block_manager.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table_io_manager.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

#include <algorithm>
#include <bitset>
#include <chrono>
#include <mutex>
#include <cstring>
#include <tuple>

namespace duckdb {

namespace {
//! Keys of the index's entries in IndexStorageInfo::options
constexpr const char *STORAGE_OPTION_FORMAT = "csr_format";
constexpr const char *STORAGE_OPTION_BYTES = "csr_bytes";
constexpr const char *STORAGE_OPTION_SEGMENTS = "csr_segments";

//! An epoch position names an edge by its partition and its offset in that partition's edge array, packed into one
//! idx_t (the tombstone position vectors and the suppression bitmaps address epoch edges this way)
inline idx_t PackPosition(idx_t partition_idx, idx_t offset) {
	return (partition_idx << 32) | offset;
}
inline idx_t PositionPartition(idx_t position) {
	return position >> 32;
}
inline idx_t PositionOffset(idx_t position) {
	return position & 0xFFFFFFFF;
}

//! A storage segment pointer travels in the storage options as one UBIGINT: buffer id high, offset low
//! Byte offset of the first segment inside a FixedSizeAllocator buffer: the validity bitmask words come first. This
//! replicates the constructor of duckdb::FixedSizeAllocator (bitmask_offset is private); the loader reads the blocks
//! directly, so the layout must match what WriteSegments produced through the allocator
inline idx_t FixedSizeSegmentDataOffset(idx_t block_size, idx_t segment_size) {
	const idx_t bits_per_value = sizeof(validity_t) * 8;
	idx_t byte_count = 0;
	idx_t bitmask_count = 0;
	idx_t available_segments = 0;
	while (byte_count < block_size) {
		if (!bitmask_count || (bitmask_count * bits_per_value) % available_segments == 0) {
			bitmask_count++;
			byte_count += sizeof(validity_t);
		}
		auto remaining_bytes = block_size - byte_count;
		auto remaining_segments = MinValue<idx_t>(remaining_bytes / segment_size, bits_per_value);
		if (remaining_segments == 0) {
			break;
		}
		available_segments += remaining_segments;
		byte_count += remaining_segments * segment_size;
	}
	return bitmask_count * sizeof(validity_t);
}

inline uint64_t PackSegment(const IndexPointer &pointer) {
	return (static_cast<uint64_t>(pointer.GetBufferId()) << 32) | pointer.GetOffset();
}
inline idx_t SegmentBufferId(uint64_t packed) {
	return packed >> 32;
}
inline IndexPointer UnpackSegment(uint64_t packed) {
	return IndexPointer(NumericCast<uint32_t>(SegmentBufferId(packed)), NumericCast<uint32_t>(packed & 0xFFFFFFFF));
}

//! Bytes of a block that WriteSegments leaves to the FixedSizeAllocator so that one segment fits per block: the
//! allocator puts an 8-byte validity word in front of the segment and rejects anything larger than block size minus
//! that word. 64 is more than it needs, but every existing file was written with this segment size, so it stays.
constexpr idx_t SEGMENT_HEADER_RESERVE = 64;

//! Segments (one block each) a checkpoint fills before it writes them to disk and unpins them: 4 MiB of pinned
//! buffers at the default block size
constexpr idx_t CHECKPOINT_FLUSH_SEGMENTS = 16;

//! Mixing constants of the snapshot cache's visibility hash (FNV-1a style: xor the value, multiply by the 64-bit FNV
//! prime; the seed is arbitrary). The hash only compares decisions within one process, it is never persisted.
constexpr uint64_t VISIBILITY_HASH_SEED = 1469598103934665603ULL;
constexpr uint64_t VISIBILITY_HASH_PRIME = 1099511628211ULL;
} // namespace

namespace {

bool ReadBooleanOption(const case_insensitive_map_t<Value> &options, const char *name) {
	auto entry = options.find(name);
	if (entry == options.end() || entry->second.IsNull()) {
		return false;
	}
	return entry->second.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
}

bool ReadUndirectedOption(const case_insensitive_map_t<Value> &options) {
	return ReadBooleanOption(options, CSRIndex::UNDIRECTED_OPTION);
}

//! A stored reverse side is pointless for an undirected index: its forward partitions hold both directions
bool ReadReverseOption(const case_insensitive_map_t<Value> &options) {
	return ReadBooleanOption(options, CSRIndex::REVERSE_OPTION) && !ReadUndirectedOption(options);
}

//! Appends the BIGINT-cast keys and the row ids of a chunk to an edge list. Rows with a NULL key have no endpoint
//! and are skipped, like the endpoint join of the on-the-fly build drops them.
void CollectEdges(ClientContext &context, DataChunk &key_chunk, Vector &row_id_vector, idx_t count,
                  CSRIndexEdgeList &list) {
	if (key_chunk.ColumnCount() != 2) {
		throw BinderException("A CSR index needs exactly two key columns: the edge source and destination");
	}
	Vector src_cast(LogicalType::BIGINT);
	Vector dst_cast(LogicalType::BIGINT);
	VectorOperations::Cast(context, key_chunk.data[0], src_cast, count);
	VectorOperations::Cast(context, key_chunk.data[1], dst_cast, count);
	auto src_values = src_cast.Values<int64_t>();
	auto dst_values = dst_cast.Values<int64_t>();
	auto row_values = row_id_vector.Values<row_t>();
	list.Reserve(context, count);
	for (idx_t row = 0; row < count; row++) {
		auto src_entry = src_values[row];
		auto dst_entry = dst_values[row];
		if (!src_entry.IsValid() || !dst_entry.IsValid()) {
			continue;
		}
		auto src = src_entry.GetValue();
		auto dst = dst_entry.GetValue();
		list.src_keys.push_back(src);
		list.dst_keys.push_back(dst);
		list.row_ids.push_back(row_values[row].GetValue());
		list.min_key = std::min(list.min_key, std::min(src, dst));
		list.max_key = std::max(list.max_key, std::max(src, dst));
	}
}

} // namespace

void CSRIndexEdgeList::Reserve(ClientContext &context, idx_t additional) {
	auto capacity = row_ids.capacity();
	auto required = row_ids.size() + additional;
	if (required <= capacity) {
		return;
	}
	if (!memory_bound) {
		memory = DuckPGQMemoryReservation(context);
		memory_bound = true;
	}
	// Doubling, as the vectors would grow by themselves, so that a list is not copied once per chunk
	auto new_capacity = std::max<idx_t>(required, 2 * capacity);
	memory.Reserve((new_capacity - capacity) * BYTES_PER_EDGE);
	src_keys.reserve(new_capacity);
	dst_keys.reserve(new_capacity);
	row_ids.reserve(new_capacity);
}

namespace {

inline idx_t PopCount(uint64_t word) {
	return std::bitset<64>(word).count();
}

//! A contiguous range of one edge list, the unit of parallel work over the collected edges
struct EdgeSlice {
	idx_t list_idx;
	idx_t begin;
	idx_t end;
	//! Position of the slice's first edge in the flat edge arrays
	idx_t offset;
};

constexpr idx_t EDGE_SLICE_SIZE = 65536;

vector<EdgeSlice> MakeEdgeSlices(const vector<CSRIndexEdgeList> &lists, idx_t directions) {
	vector<EdgeSlice> slices;
	idx_t offset = 0;
	for (idx_t list_idx = 0; list_idx < lists.size(); list_idx++) {
		auto size = lists[list_idx].Size();
		for (idx_t begin = 0; begin < size; begin += EDGE_SLICE_SIZE) {
			auto end = std::min(size, begin + EDGE_SLICE_SIZE);
			slices.push_back({list_idx, begin, end, offset});
			offset += (end - begin) * directions;
		}
	}
	return slices;
}

//! The buffer manager that owns index memory. An epoch outlives the query that builds it, so this is the database's
//! manager: the one a ClientContext hands out is a wrapper owned by the connection.
BufferManager &IndexBufferManager(ClientContext &context) {
	return BufferManager::GetBufferManager(DatabaseInstance::GetDatabase(context));
}

//! Heap bytes of a std::unordered_map: one bucket pointer per bucket and one node (next pointer plus the pair) per
//! entry
template <class MAP>
idx_t HashMapBytes(const MAP &map) {
	return map.bucket_count() * sizeof(void *) + map.size() * (sizeof(void *) + sizeof(typename MAP::value_type));
}

//! Bytes of one partition's arrays: edges, sparse rows with their offsets and bucket index, owned row ids (epoch
//! partitions point at the epoch's row ids instead, counted separately)
idx_t PartitionBytes(const LocalCSR &partition) {
	return partition.e.size() * sizeof(uint16_t) + partition.row_offsets.size() * sizeof(uint32_t) +
	       partition.source_vertices.size() * sizeof(uint32_t) + partition.row_buckets.size() * sizeof(uint32_t) +
	       partition.owned_row_ids.size() * sizeof(row_t);
}

//! Builds the dictionary: a presence bitmap when the key space is compact, a sorted key array otherwise. The loops
//! over the edges, here and in the other steps of an epoch's build, report to an InterruptChecker of their thread:
//! an epoch is built inside a query (a fold, the first read of an index), which must stay cancellable.
shared_ptr<CSRIndexDictionary> BuildDictionary(ClientContext &context, const vector<CSRIndexEdgeList> &lists,
                                               idx_t total_edges, int64_t min_key, int64_t max_key, idx_t thread_count,
                                               BufferManager &buffer_manager) {
	auto dictionary = make_shared_ptr<CSRIndexDictionary>(&buffer_manager);
	if (total_edges == 0) {
		return dictionary;
	}
	// The largest key offset. The number of keys in [min_key, max_key] is one more, which is 2^64 and does not fit
	// when the keys span the whole BIGINT range, so the choice is made on the offset.
	auto span = static_cast<uint64_t>(max_key) - static_cast<uint64_t>(min_key);
	// A bitmap costs range / 8 bytes; use it unless the keys are far sparser than the edges that reference them
	bool dense = span < 8 * static_cast<uint64_t>(total_edges) * 2 + 4096;
	auto slices = MakeEdgeSlices(lists, 1);

	if (dense) {
		dictionary->dense = true;
		dictionary->min_key = min_key;
		auto range = span + 1;
		auto word_count = (range + 63) / 64;
		// The bitmap the threads set bits in, copied into the dictionary's buffers below
		DuckPGQMemoryReservation bits_memory(context);
		bits_memory.Reserve(word_count * sizeof(std::atomic<uint64_t>));
		unique_ptr<std::atomic<uint64_t>[]> bits(new std::atomic<uint64_t>[word_count]());
		ParallelFor(context, slices.size(), thread_count, [&](idx_t begin, idx_t end, idx_t) {
			InterruptChecker interrupt(context);
			for (idx_t slice_idx = begin; slice_idx < end; slice_idx++) {
				auto &slice = slices[slice_idx];
				auto &list = lists[slice.list_idx];
				for (idx_t edge_idx = slice.begin; edge_idx < slice.end; edge_idx++) {
					auto src = static_cast<uint64_t>(list.src_keys[edge_idx]) - static_cast<uint64_t>(min_key);
					auto dst = static_cast<uint64_t>(list.dst_keys[edge_idx]) - static_cast<uint64_t>(min_key);
					bits[src >> 6].fetch_or(uint64_t(1) << (src & 63), std::memory_order_relaxed);
					bits[dst >> 6].fetch_or(uint64_t(1) << (dst & 63), std::memory_order_relaxed);
				}
				interrupt.Step(slice.end - slice.begin);
			}
		});
		dictionary->bitmap.resize(word_count);
		dictionary->word_rank.resize(word_count);
		idx_t rank = 0;
		InterruptChecker interrupt(context);
		for (idx_t word_idx = 0; word_idx < word_count; word_idx++) {
			auto word = bits[word_idx].load(std::memory_order_relaxed);
			dictionary->bitmap[word_idx] = word;
			dictionary->word_rank[word_idx] = NumericCast<uint32_t>(rank);
			rank += PopCount(word);
			interrupt.Step();
		}
		dictionary->count = rank;
		if (rank == range) {
			// Every key in the range is a vertex: ids are offsets, the bitmap is not needed
			dictionary->identity = true;
			dictionary->bitmap.Release();
			dictionary->word_rank.Release();
		}
		return dictionary;
	}

	// Sparse keys: bucket by the top bits of the key offset so that the buckets are ordered, sort and deduplicate
	// each bucket independently, then concatenate; no merge pass over all keys is needed
	constexpr idx_t KEY_BUCKET_BITS = 10;
	constexpr idx_t KEY_BUCKETS = idx_t(1) << KEY_BUCKET_BITS;
	idx_t range_bits = 1;
	while (range_bits < 64 && (uint64_t(1) << range_bits) <= span) {
		range_bits++;
	}
	auto bucket_shift = range_bits > KEY_BUCKET_BITS ? range_bits - KEY_BUCKET_BITS : 0;
	// Both keys of every edge go into a bucket; the buckets are emptied as their keys are gathered, sorted and
	// deduplicated, so the keys are held once
	DuckPGQMemoryReservation bucket_memory(context);
	bucket_memory.Reserve(2 * total_edges * sizeof(int64_t));
	vector<vector<vector<int64_t>>> thread_buckets(thread_count, vector<vector<int64_t>>(KEY_BUCKETS));
	ParallelFor(context, slices.size(), thread_count, [&](idx_t begin, idx_t end, idx_t thread_idx) {
		auto &buckets = thread_buckets[thread_idx];
		InterruptChecker interrupt(context);
		for (idx_t slice_idx = begin; slice_idx < end; slice_idx++) {
			auto &slice = slices[slice_idx];
			auto &list = lists[slice.list_idx];
			for (idx_t edge_idx = slice.begin; edge_idx < slice.end; edge_idx++) {
				auto src = list.src_keys[edge_idx];
				auto dst = list.dst_keys[edge_idx];
				auto src_offset = static_cast<uint64_t>(src) - static_cast<uint64_t>(min_key);
				auto dst_offset = static_cast<uint64_t>(dst) - static_cast<uint64_t>(min_key);
				buckets[std::min<idx_t>(KEY_BUCKETS - 1, src_offset >> bucket_shift)].push_back(src);
				buckets[std::min<idx_t>(KEY_BUCKETS - 1, dst_offset >> bucket_shift)].push_back(dst);
			}
			interrupt.Step(slice.end - slice.begin);
		}
	});
	vector<vector<int64_t>> bucket_keys(KEY_BUCKETS);
	ParallelFor(context, KEY_BUCKETS, thread_count, [&](idx_t begin, idx_t end, idx_t) {
		InterruptChecker interrupt(context);
		for (idx_t bucket_idx = begin; bucket_idx < end; bucket_idx++) {
			auto &keys = bucket_keys[bucket_idx];
			for (auto &buckets : thread_buckets) {
				auto &bucket = buckets[bucket_idx];
				keys.insert(keys.end(), bucket.begin(), bucket.end());
				bucket.clear();
				bucket.shrink_to_fit();
			}
			interrupt.Step(keys.size());
			std::sort(keys.begin(), keys.end());
			keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
		}
	});
	vector<idx_t> bucket_offsets(KEY_BUCKETS + 1, 0);
	for (idx_t bucket_idx = 0; bucket_idx < KEY_BUCKETS; bucket_idx++) {
		bucket_offsets[bucket_idx + 1] = bucket_offsets[bucket_idx] + bucket_keys[bucket_idx].size();
	}
	dictionary->sorted_keys.resize(bucket_offsets[KEY_BUCKETS]);
	auto keys = dictionary->sorted_keys.data();
	ParallelFor(context, KEY_BUCKETS, thread_count, [&](idx_t begin, idx_t end, idx_t) {
		InterruptChecker interrupt(context);
		for (idx_t bucket_idx = begin; bucket_idx < end; bucket_idx++) {
			std::copy(bucket_keys[bucket_idx].begin(), bucket_keys[bucket_idx].end(),
			          keys + bucket_offsets[bucket_idx]);
			interrupt.Step(bucket_keys[bucket_idx].size());
		}
	});
	dictionary->count = dictionary->sorted_keys.size();
	return dictionary;
}

//----------------------------------------------------------------------------------------------------------------------
// CREATE INDEX build pipeline
//----------------------------------------------------------------------------------------------------------------------
struct CSRBuildBindData : public IndexBuildBindData {};

struct CSRBuildGlobalState : public IndexBuildGlobalState {
	explicit CSRBuildGlobalState(ClientContext &context_p, AttachedDatabase &db_p) : context(context_p), db(db_p) {
	}
	ClientContext &context;
	AttachedDatabase &db;
	unique_ptr<CSRIndex> index;
	mutex lock;
	vector<CSRIndexEdgeList> lists;
};

struct CSRBuildLocalState : public IndexBuildLocalState {
	explicit CSRBuildLocalState(ClientContext &context_p) : context(context_p) {
	}
	ClientContext &context;
	CSRIndexEdgeList list;
};

unique_ptr<IndexBuildBindData> CSRBuildBind(IndexBuildBindInput &input) {
	if (input.expressions.size() != 2) {
		throw BinderException("A CSR index needs exactly two key columns: the edge source and destination");
	}
	for (auto &expr : input.expressions) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			throw BinderException("CSR index keys must be plain columns, not expressions");
		}
		auto physical = expr->GetReturnType().InternalType();
		if (!expr->GetReturnType().IsIntegral() || physical == PhysicalType::UINT64 ||
		    physical == PhysicalType::INT128 || physical == PhysicalType::UINT128) {
			throw BinderException("CSR index keys must be integer columns that fit a BIGINT, got %s",
			                      expr->GetReturnType().ToString());
		}
	}
	// duckpgq_csr_index_requires_foreign_key: the index holds every edge row, also one whose vertex row
	// is missing; a foreign key on each key column lets DuckDB refuse such rows. CREATE INDEX names the edge table
	// and its key columns but no vertex table, so here every key column needs a foreign key of its own; that the keys
	// reference the vertex tables of the graph is checked when a query chooses its route (match.cpp).
	if (GetCSRIndexRequiresForeignKey(input.context)) {
		for (auto column_id : input.info.column_ids) {
			auto column_name =
			    input.table.GetColumns().GetColumn(PhysicalIndex(column_id)).GetName().GetIdentifierName();
			bool held = false;
			for (auto &constraint : input.table.GetConstraints()) {
				if (constraint->type != ConstraintType::FOREIGN_KEY) {
					continue;
				}
				auto &foreign_key = constraint->Cast<ForeignKeyConstraint>();
				if (foreign_key.info.type != ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE &&
				    foreign_key.fk_columns.size() == 1 &&
				    StringUtil::CIEquals(foreign_key.fk_columns[0].GetIdentifierName(), column_name)) {
					held = true;
					break;
				}
			}
			if (!held) {
				throw BinderException(
				    "CSR index on table \"%s\": column \"%s\" has no FOREIGN KEY. With "
				    "duckpgq_csr_index_requires_foreign_key the source and the destination column of the edge table "
				    "must each reference the key of the vertex table, so that every edge in the index has both of "
				    "its vertices. Declare them in CREATE TABLE, for example %s BIGINT REFERENCES <vertex "
				    "table>(<key>): "
				    "DuckDB cannot add a foreign key to an existing table. To create the index without the keys, "
				    "SET duckpgq_csr_index_requires_foreign_key = false",
				    input.table.name, column_name, column_name);
			}
		}
	}
	return make_uniq<CSRBuildBindData>();
}

bool CSRBuildSort(IndexBuildSortInput &) {
	return false;
}

unique_ptr<IndexBuildGlobalState> CSRBuildGlobalInit(IndexBuildInitGlobalStateInput &input) {
	auto &storage = input.table.GetStorage();
	auto state = make_uniq<CSRBuildGlobalState>(input.context, storage.db);
	state->index = make_uniq<CSRIndex>(input.info.GetIndexName(), input.info.constraint_type, input.storage_ids,
	                                   TableIOManager::Get(storage), input.expressions, storage.db, input.info.options);
	return std::move(state);
}

unique_ptr<IndexBuildLocalState> CSRBuildLocalInit(IndexBuildInitLocalStateInput &input) {
	return make_uniq<CSRBuildLocalState>(input.context);
}

void CSRBuildSink(IndexBuildSinkInput &input, DataChunk &key_chunk, DataChunk &row_chunk) {
	auto &lstate = input.local_state.Cast<CSRBuildLocalState>();
	CollectEdges(lstate.context, key_chunk, row_chunk.data[0], key_chunk.size(), lstate.list);
}

void CSRBuildCombine(IndexBuildCombineInput &input) {
	auto &gstate = input.global_state.Cast<CSRBuildGlobalState>();
	auto &lstate = input.local_state.Cast<CSRBuildLocalState>();
	lock_guard<mutex> guard(gstate.lock);
	gstate.lists.push_back(std::move(lstate.list));
}

unique_ptr<BoundIndex> CSRBuildFinalize(IndexBuildFinalizeInput &input) {
	auto &gstate = input.global_state.Cast<CSRBuildGlobalState>();
	auto &transaction = DuckTransaction::Get(gstate.context, gstate.db);
	auto epoch = CSRIndex::BuildEpoch(gstate.context, gstate.lists, gstate.index->IsUndirected(),
	                                  gstate.index->IsReverse(), transaction.view.visibility_bound);
	gstate.index->InstallEpoch(std::move(epoch));
	return std::move(gstate.index);
}

} // namespace

//----------------------------------------------------------------------------------------------------------------------
// CSRIndexDictionary
//----------------------------------------------------------------------------------------------------------------------
void CSRIndexDictionary::AccountExtraKeys(BufferManager &buffers) {
	extra_memory.Set(buffers, extra_keys.capacity() * sizeof(int64_t) + HashMapBytes(extra_ids));
}

idx_t CSRIndexDictionary::Lookup(int64_t key) const {
	auto id = LookupOrdered(key);
	if (id != DConstants::INVALID_INDEX || extra_ids.empty()) {
		return id;
	}
	auto entry = extra_ids.find(key);
	return entry == extra_ids.end() ? DConstants::INVALID_INDEX : entry->second;
}

idx_t CSRIndexDictionary::LookupOrdered(int64_t key) const {
	if (ordered_part) {
		return ordered_part->LookupOrdered(key);
	}
	if (dense) {
		if (key < min_key) {
			return DConstants::INVALID_INDEX;
		}
		auto offset = static_cast<uint64_t>(key) - static_cast<uint64_t>(min_key);
		if (identity) {
			return offset < count ? offset : DConstants::INVALID_INDEX;
		}
		auto word_idx = offset >> 6;
		if (word_idx >= bitmap.size()) {
			return DConstants::INVALID_INDEX;
		}
		auto bit = offset & 63;
		auto word = bitmap[word_idx];
		if (!((word >> bit) & 1)) {
			return DConstants::INVALID_INDEX;
		}
		return word_rank[word_idx] + PopCount(word & ((uint64_t(1) << bit) - 1));
	}
	auto entry = std::lower_bound(sorted_keys.begin(), sorted_keys.end(), key);
	if (entry == sorted_keys.end() || *entry != key) {
		return DConstants::INVALID_INDEX;
	}
	return static_cast<idx_t>(entry - sorted_keys.begin());
}

int64_t CSRIndexDictionary::KeyOf(idx_t id) const {
	if (id >= count) {
		return extra_keys[id - count];
	}
	if (ordered_part) {
		return ordered_part->KeyOf(id);
	}
	if (!dense) {
		return sorted_keys[id];
	}
	if (identity) {
		return min_key + NumericCast<int64_t>(id);
	}
	// The word whose rank range contains id, then the (id - rank)-th set bit of that word
	auto word_entry = std::upper_bound(word_rank.begin(), word_rank.end(), NumericCast<uint32_t>(id));
	auto word_idx = static_cast<idx_t>(word_entry - word_rank.begin()) - 1;
	auto word = bitmap[word_idx];
	auto remaining = id - word_rank[word_idx];
	for (idx_t bit = 0; bit < 64; bit++) {
		if ((word >> bit) & 1) {
			if (remaining == 0) {
				return min_key + NumericCast<int64_t>(word_idx * 64 + bit);
			}
			remaining--;
		}
	}
	throw InternalException("CSR index dictionary rank out of range");
}

void CSRIndexDictionary::KeyCursor::Seek(idx_t id) {
	auto word_entry =
	    std::upper_bound(dictionary.word_rank.begin(), dictionary.word_rank.end(), NumericCast<uint32_t>(id));
	word_idx = static_cast<idx_t>(word_entry - dictionary.word_rank.begin()) - 1;
	word = dictionary.bitmap[word_idx];
	for (idx_t skip = id - dictionary.word_rank[word_idx]; skip > 0; skip--) {
		word &= word - 1;
	}
	next_id = id;
	positioned = true;
}

int64_t CSRIndexDictionary::KeyCursor::KeyOf(idx_t id) {
	if (id >= outer.count || !dictionary.dense || dictionary.identity) {
		return outer.KeyOf(id);
	}
	if (!positioned || id < next_id || id >= next_id + 64) {
		Seek(id);
	}
	while (next_id < id) {
		word &= word - 1;
		next_id++;
		while (word == 0) {
			word_idx++;
			word = dictionary.bitmap[word_idx];
		}
	}
	return dictionary.min_key + NumericCast<int64_t>(word_idx * 64 + CountZeros<uint64_t>::Trailing(word));
}

//----------------------------------------------------------------------------------------------------------------------
// CSRIndex
//----------------------------------------------------------------------------------------------------------------------
CSRIndex::CSRIndex(const Identifier &name, IndexConstraintType constraint_type, const vector<column_t> &column_ids,
                   TableIOManager &table_io_manager, const vector<unique_ptr<Expression>> &unbound_expressions,
                   AttachedDatabase &db, const case_insensitive_map_t<Value> &options)
    : BoundIndex(name, TYPE_NAME, constraint_type, column_ids, table_io_manager, unbound_expressions, db),
      undirected(ReadUndirectedOption(options)), reverse(ReadReverseOption(options)) {
	if (constraint_type != IndexConstraintType::NONE) {
		throw BinderException("A CSR index cannot enforce a constraint");
	}
}

IndexType CSRIndex::GetCSRIndexType() {
	IndexType index_type;
	index_type.name = TYPE_NAME;
	index_type.create_instance = CSRIndex::Create;
	index_type.build_bind = CSRBuildBind;
	index_type.build_sort = CSRBuildSort;
	index_type.build_global_init = CSRBuildGlobalInit;
	index_type.build_local_init = CSRBuildLocalInit;
	index_type.build_sink = CSRBuildSink;
	index_type.build_combine = CSRBuildCombine;
	index_type.build_finalize = CSRBuildFinalize;
	return index_type;
}

void BuildEpochDirectories(ParallelScheduler where, CSRIndexEpoch &epoch, BufferManager &buffers, idx_t threads) {
	if (!epoch.csr) {
		return;
	}
	// Two more than the vertices, as the partitions' own arrays: a reader's ids go that far
	auto vertices = epoch.vertex_count + 2;
	epoch.forward_directory = VertexPartitionDirectory::Build(where, epoch.csr->forward_partitions, vertices, threads);
	if (!epoch.csr->reverse_partitions.empty()) {
		epoch.reverse_directory =
		    VertexPartitionDirectory::Build(where, epoch.csr->reverse_partitions, vertices, threads);
	}
	idx_t bytes = 0;
	for (auto &directory : {epoch.forward_directory, epoch.reverse_directory}) {
		if (directory) {
			bytes += directory->Bytes();
		}
	}
	epoch.directory_memory.Set(buffers, bytes);
}

unique_ptr<BoundIndex> CSRIndex::Create(CreateIndexInput &input) {
	// Binding after a restart: load the checkpointed state when there is one, else the epoch is rebuilt from the table
	// on first use
	auto index = make_uniq<CSRIndex>(input.name, input.constraint_type, input.column_ids, input.table_io_manager,
	                                 input.unbound_expressions, input.db, input.options);
	index->DeferLoad(input.storage_info);
	return std::move(index);
}

shared_ptr<CSRIndexEpoch> CSRIndex::BuildEpoch(ClientContext &context, vector<CSRIndexEdgeList> &lists, bool undirected,
                                               bool reverse, VisibilityBound bound) {
	auto rows_per_bucket = GetPathFindingRowBucketRows(context);
	auto epoch = make_shared_ptr<CSRIndexEpoch>();
	epoch->bound = bound;
	auto thread_count = std::max<idx_t>(1, TaskScheduler::GetScheduler(context).NumberOfThreads());
	// The dictionary, the partitions and the row ids are buffers of this manager. An allocation that does not fit
	// memory_limit throws; the epoch built so far is destroyed with the exception and returns its buffers.
	auto &buffer_manager = IndexBufferManager(context);

	idx_t total_edges = 0;
	int64_t min_key = NumericLimits<int64_t>::Maximum();
	int64_t max_key = NumericLimits<int64_t>::Minimum();
	for (auto &list : lists) {
		total_edges += list.Size();
		min_key = std::min(min_key, list.min_key);
		max_key = std::max(max_key, list.max_key);
	}

	auto dictionary = BuildDictionary(context, lists, total_edges, min_key, max_key, thread_count, buffer_manager);
	auto vertex_count = dictionary->Size();
	if (vertex_count > NumericLimits<uint32_t>::Maximum()) {
		throw OutOfRangeException("A CSR index supports at most %llu distinct vertices",
		                          NumericLimits<uint32_t>::Maximum());
	}
	epoch->dictionary = dictionary;
	epoch->vertex_count = vertex_count;

	// The same destination-range partitioning the on-the-fly build uses
	idx_t directions = undirected ? 2 : 1;
	auto width = GetBufferedPartitionedCSRWidth(vertex_count, thread_count, context);
	auto partition_count = GetPartitionedCSRRangeCount(vertex_count, width);
	epoch->partition_width = width;

	// Pass 1: map every edge (both directions when undirected) to dense ids and bucket it by destination partition.
	// Each thread appends to its own buckets, so there is no shared state and no per-vertex counter array.
	struct BuildEdge {
		uint32_t src;
		uint16_t local_dst;
		row_t row;
	};
	auto slices = MakeEdgeSlices(lists, directions);
	// The buckets hold every edge once per direction until pass 2 has emptied them; they are reserved here, before
	// the edges are pushed, and returned when the epoch is built
	DuckPGQMemoryReservation bucket_memory(context);
	bucket_memory.Reserve(total_edges * (directions + (reverse ? 1 : 0)) * sizeof(BuildEdge));
	vector<vector<vector<BuildEdge>>> thread_buckets(thread_count, vector<vector<BuildEdge>>(partition_count));
	// The reverse side buckets (dst, src) by the source's range; it carries no row ids (lengths only)
	vector<vector<vector<BuildEdge>>> reverse_buckets(reverse ? thread_count : 0,
	                                                  vector<vector<BuildEdge>>(partition_count));
	ParallelFor(context, slices.size(), thread_count, [&](idx_t begin, idx_t end, idx_t thread_idx) {
		auto &buckets = thread_buckets[thread_idx];
		InterruptChecker interrupt(context);
		for (idx_t slice_idx = begin; slice_idx < end; slice_idx++) {
			auto &slice = slices[slice_idx];
			auto &list = lists[slice.list_idx];
			interrupt.Step(slice.end - slice.begin);
			for (idx_t edge_idx = slice.begin; edge_idx < slice.end; edge_idx++) {
				auto src = NumericCast<uint32_t>(dictionary->Lookup(list.src_keys[edge_idx]));
				auto dst = NumericCast<uint32_t>(dictionary->Lookup(list.dst_keys[edge_idx]));
				auto row = list.row_ids[edge_idx];
				buckets[dst / width].push_back({src, NumericCast<uint16_t>(dst % width), row});
				if (undirected) {
					buckets[src / width].push_back({dst, NumericCast<uint16_t>(src % width), row});
				} else if (reverse) {
					reverse_buckets[thread_idx][src / width].push_back({dst, NumericCast<uint16_t>(src % width), 0});
				}
			}
		}
	});
	lists.clear();

	// Pass 2: per partition, gather the thread buckets, radix-sort by source in cache, and emit the sparse rows,
	// the destination offsets, and the row ids in one sweep
	auto src_bits = CSRSourceBits(vertex_count);
	auto csr = make_shared_ptr<PartitionedCSRIndex>();
	csr->vertex_count = vertex_count + 2;
	csr->capabilities = PartitionedCSRCapabilities::FORWARD;
	csr->forward_partitions.resize(partition_count);
	epoch->partition_row_ids.resize(partition_count);
	std::atomic<idx_t> total_edge_count {0};
	ParallelFor(context, partition_count, thread_count, [&](idx_t begin, idx_t end, idx_t) {
		vector<BuildEdge> edges;
		vector<BuildEdge> scratch;
		vector<idx_t> histogram;
		InterruptChecker interrupt(context);
		// The edges of the partition being sorted and the scratch array of the sort, at the largest partition of
		// this thread so far
		DuckPGQMemoryReservation sort_memory(context);
		for (idx_t partition_idx = begin; partition_idx < end; partition_idx++) {
			idx_t partition_edges = 0;
			for (auto &buckets : thread_buckets) {
				partition_edges += buckets[partition_idx].size();
			}
			interrupt.Step(partition_edges + 1);
			if (2 * partition_edges * sizeof(BuildEdge) > sort_memory.Size()) {
				sort_memory.Resize(2 * partition_edges * sizeof(BuildEdge));
			}
			edges.clear();
			edges.reserve(partition_edges);
			for (auto &buckets : thread_buckets) {
				auto &bucket = buckets[partition_idx];
				edges.insert(edges.end(), bucket.begin(), bucket.end());
				bucket.clear();
				bucket.shrink_to_fit();
			}
			CSRRadixSortBySource(edges, scratch, histogram, src_bits);
			auto start_vertex = partition_idx * width;
			auto end_vertex = std::min<idx_t>(start_vertex + width, vertex_count + 2);
			epoch->partition_row_ids[partition_idx] = make_shared_ptr<ManagedArray<row_t>>(&buffer_manager);
			auto &row_ids = *epoch->partition_row_ids[partition_idx];
			row_ids.resize(edges.size());
			auto rows = row_ids.data();
			csr->forward_partitions[partition_idx] = CSREmitSparsePartition(
			    start_vertex, end_vertex, vertex_count, edges,
			    [&](idx_t position, const BuildEdge &edge) { rows[position] = edge.row; }, rows_per_bucket,
			    &buffer_manager);
			csr->forward_partitions[partition_idx]->row_ids = row_ids.data();
			total_edge_count.fetch_add(edges.size(), std::memory_order_relaxed);
		}
	});
	csr->edge_count = total_edge_count.load();
	if (reverse) {
		csr->capabilities |= PartitionedCSRCapabilities::REVERSE;
		csr->reverse_partitions.resize(partition_count);
		ParallelFor(context, partition_count, thread_count, [&](idx_t begin, idx_t end, idx_t) {
			vector<BuildEdge> edges;
			vector<BuildEdge> scratch;
			vector<idx_t> histogram;
			InterruptChecker interrupt(context);
			DuckPGQMemoryReservation sort_memory(context);
			for (idx_t partition_idx = begin; partition_idx < end; partition_idx++) {
				idx_t partition_edges = 0;
				for (auto &buckets : reverse_buckets) {
					partition_edges += buckets[partition_idx].size();
				}
				if (2 * partition_edges * sizeof(BuildEdge) > sort_memory.Size()) {
					sort_memory.Resize(2 * partition_edges * sizeof(BuildEdge));
				}
				edges.clear();
				edges.reserve(partition_edges);
				for (auto &buckets : reverse_buckets) {
					auto &bucket = buckets[partition_idx];
					edges.insert(edges.end(), bucket.begin(), bucket.end());
					bucket.clear();
					bucket.shrink_to_fit();
				}
				interrupt.Step(edges.size() + 1);
				CSRRadixSortBySource(edges, scratch, histogram, src_bits);
				auto start_vertex = partition_idx * width;
				auto end_vertex = std::min<idx_t>(start_vertex + width, vertex_count + 2);
				csr->reverse_partitions[partition_idx] = CSREmitSparsePartition(
				    start_vertex, end_vertex, vertex_count, edges, [](idx_t, const BuildEdge &) {}, rows_per_bucket,
				    &buffer_manager);
			}
		});
	}
	epoch->edge_count = csr->edge_count;
	epoch->csr = std::move(csr);
	BuildEpochDirectories(context, *epoch, buffer_manager, thread_count);
	return epoch;
}

void CSRIndex::InstallEpoch(shared_ptr<CSRIndexEpoch> epoch_p) {
	IndexLock l(*this);
	// CREATE INDEX builds a fresh index: no earlier state (or pending load) applies
	ClearStateLocked();
	epoch_p->generation = next_generation++;
	epochs.push_back(std::move(epoch_p));
}

void CSRIndex::ClearStateLocked() const {
	log_compactions++;
	storage_pending = false;
	pending_storage = IndexStorageInfo();
	change_count++;
	epochs.clear();
	delta.clear();
	tombstones.clear();
	tombstone_rows.clear();
	tombstone_rows_size = DConstants::INVALID_INDEX;
	max_row_known = false;
	newest_covered_delta = 0;
	newest_excluded_tombstones = 0;
	delta_row_index.clear();
	cached_snapshot.reset();
	PruneGroupBoundsLocked();
	AccountChangeLogLocked();
}

CSRIndexReadScope::CSRIndexReadScope(shared_ptr<IndexEntry> entry_p) : entry(std::move(entry_p)) {
	handle = make_uniq<IndexReadHandle<CSRIndex>>(entry->GetReadHandle<CSRIndex>());
	identity = handle->operator->();
}

void CSRIndexReadScope::Release() {
	handle.reset();
}

void CSRIndexReadScope::Reacquire() {
	handle = make_uniq<IndexReadHandle<CSRIndex>>(entry->GetReadHandle<CSRIndex>());
	if (handle->operator->() != identity) {
		throw InvalidInputException("The CSR index was dropped or replaced while a query was reading it");
	}
}

shared_ptr<CSRIndexEpoch> CSRIndex::RebuildFromTable(ClientContext &context, DuckTransaction &transaction,
                                                     DataTable &table) const {
	return BuildEpochFromTable(context, transaction, table, column_ids, undirected, reverse);
}

shared_ptr<CSRIndexEpoch> CSRIndex::BuildEpochFromTable(ClientContext &context, DuckTransaction &transaction,
                                                        DataTable &table, const vector<column_t> &column_ids,
                                                        bool undirected, bool reverse, uint64_t *scan_us) {
	auto types = table.GetTypes();
	vector<StorageIndex> scan_columns {StorageIndex(column_ids[0]), StorageIndex(column_ids[1]),
	                                   StorageIndex(COLUMN_IDENTIFIER_ROW_ID)};
	vector<LogicalType> scan_types {types[column_ids[0]], types[column_ids[1]], LogicalType::ROW_TYPE};
	auto scan_start = std::chrono::steady_clock::now();
	// The row groups are claimed by the threads one at a time (DataTable::NextParallelScan, the mechanism of the
	// table scan operator) and every thread collects into its own edge list; the version checks of a row group are
	// made against the transaction's start time and need no shared scan state, which is how CREATE INDEX's parallel
	// sink reads the same table. BuildEpoch slices the lists in parallel as it does for the sink's lists.
	auto thread_count = std::max<idx_t>(
	    1, std::min<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads(), table.MaxThreads(context)));
	vector<ColumnIndex> column_indexes;
	for (auto &column : scan_columns) {
		column_indexes.emplace_back(column.GetPrimaryIndex());
	}
	ParallelTableScanState parallel_state;
	table.InitializeParallelScan(context, parallel_state, column_indexes);
	vector<CSRIndexEdgeList> lists(thread_count);
	ParallelFor(context, thread_count, thread_count, [&](idx_t, idx_t, idx_t thread_idx) {
		auto &list = lists[thread_idx];
		TableScanState state;
		state.Initialize(scan_columns, context);
		DataChunk chunk;
		chunk.Initialize(context, scan_types);
		InterruptChecker interrupt(context);
		while (table.NextParallelScan(context, parallel_state, state).IsValid()) {
			while (true) {
				chunk.Reset();
				table.Scan(transaction, chunk, state);
				if (chunk.size() == 0) {
					break;
				}
				DataChunk key_chunk;
				key_chunk.InitializeEmpty({scan_types[0], scan_types[1]});
				key_chunk.ReferenceColumns(chunk, {0, 1});
				key_chunk.CheckCardinality(chunk.size());
				CollectEdges(context, key_chunk, chunk.data[2], chunk.size(), list);
				interrupt.Step(chunk.size());
			}
		}
	});
	if (scan_us) {
		*scan_us = static_cast<uint64_t>(
		    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - scan_start)
		        .count());
	}
	return BuildEpoch(context, lists, undirected, reverse, transaction.view.visibility_bound);
}

void CSRIndex::InstallEpochAndCompact(DuckTransaction &transaction, DataTable &table, shared_ptr<CSRIndexEpoch> epoch_p,
                                      CSRIndexReadScope &scope) const {
	// Decide, with the live transaction that built the epoch, which existing entries it accounts for. Entries appended
	// after this point are stamped by a later epoch. Only the fields the decision reads are copied under the lock.
	struct PendingDelta {
		row_t row;
		uint32_t group;
		uint32_t deleted_group;
	};
	vector<PendingDelta> delta_prefix;
	vector<row_t> tombstone_prefix;
	bool sees_logged_deletes = false;
	{
		IndexLock l(*this);
		EnsureLoadedLocked(l);
		sees_logged_deletes = SeesEveryLoggedDeleteLocked(transaction);
		delta_prefix.reserve(delta.size());
		for (auto &entry : delta) {
			delta_prefix.push_back({entry.row, entry.group, entry.deleted_group});
		}
		tombstone_prefix.reserve(tombstones.size());
		for (auto &tombstone : tombstones) {
			tombstone_prefix.push_back(tombstone.row);
		}
	}
	vector<uint8_t> delta_covered(delta_prefix.size());
	vector<uint8_t> tombstone_excluded(tombstone_prefix.size());
	// The row-version checks below wait for the table; the entry's lock is not held across them (CSRIndexReadScope)
	scope.Release();
	// A row the folding transaction can fetch is in the new epoch. A deleted delta row whose insert the folding
	// transaction sees was deleted before the fold, so the new epoch accounts for it (by excluding it) as well;
	// the insert's visibility is that of any undeleted row of the same change group. A group whose rows are all
	// deleted has no such row: the folding transaction cannot fetch a row of it because it sees the delete or
	// because it does not see the insert. When it sees the commit of every delete in the log it is the delete (or
	// the delete is the revert of an insert that failed, a row nobody ever sees), which every reader of the new
	// epoch sees as well. Otherwise the entry stays for a later fold, and until then no reader can tell that it has
	// seen every change (BuildSnapshot).
	unordered_map<uint32_t, bool> group_insert_visible;
	for (idx_t i = 0; i < delta_prefix.size(); i++) {
		auto &entry = delta_prefix[i];
		if (entry.group == CSRIndexDeltaEdge::DEAD_GROUP) {
			delta_covered[i] = true; // never visible: every epoch accounts for it by not containing it
			continue;
		}
		if (entry.group != 0 && entry.deleted_group == 0) {
			auto known = group_insert_visible.find(entry.group);
			if (known == group_insert_visible.end()) {
				known = group_insert_visible.emplace(entry.group, table.CanFetch(transaction, entry.row)).first;
			}
			delta_covered[i] = known->second;
			continue;
		}
		delta_covered[i] = table.CanFetch(transaction, entry.row);
	}
	// Up to here an entry is covered exactly when the folding transaction can fetch its row, that is when the row is
	// an edge of the new epoch (a dead entry aside). The loop below adds the rows the epoch accounts for by leaving
	// them out.
	auto row_in_epoch = delta_covered;
	for (idx_t i = 0; i < delta_prefix.size(); i++) {
		if (delta_prefix[i].group == CSRIndexDeltaEdge::DEAD_GROUP) {
			row_in_epoch[i] = false;
		}
	}
	for (idx_t i = 0; i < delta_prefix.size(); i++) {
		auto &entry = delta_prefix[i];
		if (!delta_covered[i] && entry.deleted_group != 0 && entry.group != 0) {
			auto known = group_insert_visible.find(entry.group);
			delta_covered[i] = known != group_insert_visible.end() ? known->second : sees_logged_deletes;
		}
	}
	for (idx_t i = 0; i < tombstone_prefix.size(); i++) {
		tombstone_excluded[i] = !table.CanFetch(transaction, tombstone_prefix[i]);
	}
	scope.Reacquire();
	IndexLock l(*this);
	auto generation = next_generation++;
	epoch_p->generation = generation;
	for (idx_t i = 0; i < delta_covered.size() && i < delta.size(); i++) {
		if (!delta_covered[i]) {
			continue;
		}
		auto position = i;
		if (row_in_epoch[i] && delta[i].group == CSRIndexDeltaEdge::DEAD_GROUP) {
			// The entry died since the decision above: a delete of its row failed at its commit meanwhile, and the
			// revert logged the row again (Append). The row is still the one the folding transaction fetched, an
			// edge of the new epoch, so the epoch accounts for the entry that stands for the row now. Left
			// unaccounted for, that entry would add the edge to the snapshots of the new epoch a second time.
			delta[i].covered_epoch = std::min(delta[i].covered_epoch, generation);
			auto current = delta_row_index.find(delta[i].row);
			if (current == delta_row_index.end()) {
				continue;
			}
			position = current->second;
		}
		auto &entry = delta[position];
		bool newly_covered = entry.covered_epoch == NumericLimits<uint32_t>::Maximum();
		entry.covered_epoch = std::min(entry.covered_epoch, generation);
		if (newly_covered && row_in_epoch[i] && entry.deleted_group != 0) {
			// The row is an edge of the new epoch and is deleted by a commit the folding transaction did not see: the
			// delete came before this install, when the row was only in the log, and stamped the entry. Readers of
			// the new epoch skip the entry (the epoch accounts for it), so the delete needs a tombstone to reach
			// them, as a delete after the install gets one in TryDelete. Without it the row would stay in the
			// epoch for readers that see the delete, until the next fold scanned the table.
			tombstones.push_back({entry.row, NumericLimits<uint32_t>::Maximum(), entry.deleted_group, true,
			                      entry.src_key, entry.dst_key});
		}
	}
	for (idx_t i = 0; i < tombstone_excluded.size() && i < tombstones.size(); i++) {
		if (tombstone_excluded[i]) {
			tombstones[i].excluded_epoch = std::min(tombstones[i].excluded_epoch, generation);
		}
	}
	// Keep the previous epoch for transactions that started before this fold
	epochs.push_back(std::move(epoch_p));
	while (epochs.size() > MAX_RETAINED_EPOCHS) {
		epochs.erase(epochs.begin());
	}
	cached_snapshot.reset();
	CompactChangeLogLocked();
	// What the newest epoch accounts for; the fold trigger measures the rest (entries appended later are uncovered)
	newest_covered_delta = 0;
	for (auto &edge : delta) {
		newest_covered_delta += edge.covered_epoch <= generation ? 1 : 0;
	}
	newest_excluded_tombstones = 0;
	for (auto &tombstone : tombstones) {
		newest_excluded_tombstones += tombstone.excluded_epoch <= generation ? 1 : 0;
	}
	change_count++;
	// The new dictionary is rebuilt in key order: ids resolved against the previous one no longer apply
	ResolveDeltaIdsLocked();
}

void CSRIndex::NoteChangeLocked() const {
	commit_before_newest_change = DuckTransactionManager::Get(db).GetLastCommit();
	change_logged = true;
}

bool CSRIndex::SeesEveryLoggedDeleteLocked(DuckTransaction &transaction) const {
	auto last_commit = DuckTransactionManager::Get(db).GetLastCommit();
	if (change_logged && last_commit == commit_before_newest_change) {
		return false;
	}
	return last_commit < transaction.view.visibility_bound;
}

idx_t CSRIndex::PendingLogLocked() const {
	return delta.size() - newest_covered_delta + tombstones.size() - newest_excluded_tombstones;
}

void CSRIndex::CompactChangeLogLocked() const {
	if (epochs.empty()) {
		return;
	}
	log_compactions++;
	// An entry the oldest retained epoch accounts for is accounted for by every retained epoch
	auto oldest_generation = epochs.front()->generation;
	vector<CSRIndexDeltaEdge> new_delta;
	for (auto &edge : delta) {
		if (edge.covered_epoch > oldest_generation && edge.group != CSRIndexDeltaEdge::DEAD_GROUP) {
			new_delta.push_back(edge);
		}
	}
	vector<CSRIndexTombstone> new_tombstones;
	for (auto &tombstone : tombstones) {
		if (tombstone.excluded_epoch > oldest_generation && tombstone.group != CSRIndexTombstone::DEAD_GROUP) {
			new_tombstones.push_back(tombstone);
		}
	}
	tombstone_rows.clear();
	tombstone_rows_size = DConstants::INVALID_INDEX;
	delta = std::move(new_delta);
	tombstones = std::move(new_tombstones);
	RebuildDeltaRowIndexLocked();
	PruneGroupBoundsLocked();
	for (auto &epoch : epochs) {
		epoch->tombstone_positions.clear();
		epoch->reverse_tombstone_positions.clear();
		epoch->mirror_tombstone_positions.clear();
	}
	AccountChangeLogLocked();
}

idx_t CSRIndex::ChangeLogBytesLocked() const {
	return delta.capacity() * sizeof(CSRIndexDeltaEdge) + tombstones.capacity() * sizeof(CSRIndexTombstone) +
	       HashMapBytes(delta_row_index) + group_bounds.capacity() * sizeof(GroupBounds);
}

void CSRIndex::AccountChangeLogLocked() const {
	change_log_memory.Set(BufferManager::GetBufferManager(db), ChangeLogBytesLocked());
}

void CSRIndex::AccountPositionsLocked(CSRIndexEpoch &epoch) const {
	auto entries = epoch.tombstone_positions.capacity() + epoch.reverse_tombstone_positions.capacity() +
	               epoch.mirror_tombstone_positions.capacity();
	epoch.position_memory.Set(BufferManager::GetBufferManager(db), entries * sizeof(idx_t));
}

void CSRIndex::PruneGroupBoundsLocked() const {
	// The oldest group a log entry still refers to; group ids are never reused, so everything below it is gone
	uint32_t oldest = next_change_group;
	auto consider = [&](uint32_t group) {
		if (group != 0 && group != CSRIndexDeltaEdge::DEAD_GROUP) {
			oldest = std::min(oldest, group);
		}
	};
	for (auto &edge : delta) {
		consider(edge.group);
		consider(edge.deleted_group);
	}
	for (auto &tombstone : tombstones) {
		consider(tombstone.group);
	}
	if (oldest <= group_bounds_base) {
		return;
	}
	auto drop = std::min<idx_t>(oldest - group_bounds_base, group_bounds.size());
	group_bounds.erase(group_bounds.begin(), group_bounds.begin() + NumericCast<int64_t>(drop));
	group_bounds_base = oldest;
}

shared_ptr<CSRIndexEpoch> CSRIndex::EpochForLocked(VisibilityBound bound) const {
	for (auto it = epochs.rbegin(); it != epochs.rend(); ++it) {
		if (VisibilityBound::Min((*it)->bound, bound) == (*it)->bound) {
			return *it;
		}
	}
	return nullptr;
}

void CSRIndex::ResolveTombstonePositions(ClientContext &context, CSRIndexEpoch &epoch, idx_t tombstone_count) const {
	vector<CSRIndexTombstone> pending_entries;
	idx_t known;
	uint64_t compactions;
	{
		IndexLock l(*this);
		compactions = log_compactions;
		known = epoch.tombstone_positions.size();
		if (known >= tombstone_count) {
			return;
		}
		for (idx_t i = known; i < tombstone_count && i < tombstones.size(); i++) {
			pending_entries.push_back(tombstones[i]);
		}
	}
	// Positions per pending tombstone, by its index in `pending_entries`: the forward position, and for undirected
	// indexes the position of the mirrored edge. Arrays, so that the tombstones of a bulk delete are
	// resolved in parallel.
	auto pending_count = pending_entries.size();
	vector<idx_t> positions(pending_count, DConstants::INVALID_INDEX);
	vector<idx_t> mirror_positions(pending_count, DConstants::INVALID_INDEX);
	// A tombstone with keys names its edge: the destination's partition, the source's sparse row, and the row id
	// among that row's edges (a few dozen comparisons). Rows without keys (loaded from storage) are found by one
	// scan over the epoch's row ids below.
	std::unordered_map<row_t, idx_t> scan_rows;
	auto &dictionary = *epoch.dictionary;
	auto width = epoch.partition_width;
	auto &partition_row_ids = epoch.partition_row_ids;
	// The position of the edge src -> dst with row id `row`, or INVALID_INDEX when the epoch has no such edge. Both
	// BuildEpoch and the loader lay the partitions out as consecutive ranges of `width` ids over every vertex, so the
	// destination names its partition; anything else is a broken epoch.
	// An undirected index holds a self-loop twice in the same row, with the same row id: `skip` matches are passed
	// over, so that 1 finds the second copy.
	auto locate = [&](idx_t src, idx_t dst, row_t row, idx_t skip) -> idx_t {
		auto partition_idx = dst / width;
		if (partition_idx >= epoch.csr->forward_partitions.size() || partition_idx >= partition_row_ids.size()) {
			throw InternalException("CSR index: vertex %llu has no partition in an epoch of %llu partitions", dst,
			                        epoch.csr->forward_partitions.size());
		}
		auto &forward = *epoch.csr->forward_partitions[partition_idx];
		if (forward.start_vertex != partition_idx * width) {
			throw InternalException("CSR index: partition %llu starts at vertex %llu, expected %llu", partition_idx,
			                        forward.start_vertex, partition_idx * width);
		}
		auto row_idx = forward.FindSparseRow(src);
		if (row_idx == std::numeric_limits<idx_t>::max() || row_idx + 1 >= forward.row_offsets.size()) {
			return DConstants::INVALID_INDEX;
		}
		auto &rows = *partition_row_ids[partition_idx];
		for (idx_t o = forward.row_offsets[row_idx]; o < forward.row_offsets[row_idx + 1]; o++) {
			if (rows[o] != row) {
				continue;
			}
			if (skip == 0) {
				return PackPosition(partition_idx, o);
			}
			skip--;
		}
		return DConstants::INVALID_INDEX;
	};
	// The epoch is immutable and every tombstone writes its own slots, so the lookups run in parallel; a handful of
	// tombstones (the usual commit) stays on the calling thread, where scheduling tasks would cost more than the work
	auto thread_count = std::max<idx_t>(1, TaskScheduler::GetScheduler(db.GetDatabase()).NumberOfThreads());
	auto resolve_threads = pending_count >= PARALLEL_TOMBSTONE_THRESHOLD ? thread_count : 1;
	for (idx_t i = 0; i < pending_count; i++) {
		if (!pending_entries[i].has_keys) {
			scan_rows.emplace(pending_entries[i].row, i);
		}
	}
	ParallelFor(context, pending_count, resolve_threads, [&](idx_t begin, idx_t end, idx_t) {
		InterruptChecker interrupt(context);
		for (idx_t i = begin; i < end; i++) {
			interrupt.Step();
			auto &tombstone = pending_entries[i];
			if (!tombstone.has_keys) {
				continue;
			}
			auto src = dictionary.Lookup(tombstone.src_key);
			auto dst = dictionary.Lookup(tombstone.dst_key);
			// A vertex the epoch does not know means the row is not an epoch edge: the positions stay INVALID_INDEX
			if (src != DConstants::INVALID_INDEX && dst != DConstants::INVALID_INDEX) {
				positions[i] = locate(src, dst, tombstone.row, 0);
				if (undirected) {
					// The mirrored edge dst -> src; of a self-loop, the second copy in the same row
					mirror_positions[i] = locate(dst, src, tombstone.row, src == dst ? 1 : 0);
				}
			}
		}
	});
	if (!scan_rows.empty()) {
		// Every position of a scanned row: one for a directed edge, two for an undirected one (both directions carry
		// the row id)
		mutex positions_lock;
		std::unordered_map<row_t, vector<idx_t>> found_positions;
		ParallelFor(context, partition_row_ids.size(), thread_count, [&](idx_t begin, idx_t end, idx_t) {
			vector<std::pair<row_t, idx_t>> found;
			InterruptChecker interrupt(context);
			for (idx_t partition_idx = begin; partition_idx < end; partition_idx++) {
				auto &rows = *partition_row_ids[partition_idx];
				interrupt.Step(rows.size() + 1);
				for (idx_t offset = 0; offset < rows.size(); offset++) {
					if (scan_rows.find(rows[offset]) != scan_rows.end()) {
						found.emplace_back(rows[offset], PackPosition(partition_idx, offset));
					}
				}
			}
			if (!found.empty()) {
				lock_guard<mutex> guard(positions_lock);
				for (auto &entry : found) {
					found_positions[entry.first].push_back(entry.second);
				}
			}
		});
		for (auto &entry : found_positions) {
			std::sort(entry.second.begin(), entry.second.end());
			auto i = scan_rows[entry.first];
			positions[i] = entry.second[0];
			if (entry.second.size() > 1) {
				mirror_positions[i] = entry.second[1];
			}
		}
	}
	// The same rows on the reverse side: the forward position names the edge (its source row and destination
	// offset); the reverse partition of the source's range holds it in the destination's row
	vector<idx_t> reverse_positions;
	if (!epoch.csr->reverse_partitions.empty()) {
		reverse_positions.assign(pending_count, DConstants::INVALID_INDEX);
		ParallelFor(context, pending_count, resolve_threads, [&](idx_t begin, idx_t end, idx_t) {
			InterruptChecker interrupt(context);
			for (idx_t i = begin; i < end; i++) {
				interrupt.Step();
				auto position = positions[i];
				if (position == DConstants::INVALID_INDEX) {
					continue;
				}
				auto partition_idx = PositionPartition(position);
				auto offset = PositionOffset(position);
				auto &forward = *epoch.csr->forward_partitions[partition_idx];
				// The sparse row that holds `offset`: row_offsets is sorted, row r covers [row_offsets[r],
				// row_offsets[r+1])
				auto row_it = std::upper_bound(forward.row_offsets.begin(), forward.row_offsets.end(), offset);
				auto row_idx = NumericCast<idx_t>(row_it - forward.row_offsets.begin()) - 1;
				auto src = forward.source_vertices[row_idx];
				auto dst = NumericCast<uint32_t>(forward.start_vertex + forward.e[offset]);
				auto &reverse_partition = *epoch.csr->reverse_partitions[src / width];
				auto reverse_row = reverse_partition.FindSparseRow(dst);
				if (reverse_row != std::numeric_limits<idx_t>::max()) {
					auto local_src = NumericCast<uint16_t>(src - (src / width) * width);
					for (auto o = reverse_partition.row_offsets[reverse_row];
					     o < reverse_partition.row_offsets[reverse_row + 1]; o++) {
						if (reverse_partition.e[o] == local_src) {
							reverse_positions[i] = PackPosition(src / width, o);
							break;
						}
					}
				}
			}
		});
	}
	IndexLock l(*this);
	if (epoch.tombstone_positions.size() != known || log_compactions != compactions) {
		// Another reader resolved them meanwhile, or the log was compacted. The compaction count is compared as well
		// as the length: a compaction empties the positions and rewrites the tombstone list, and a reader that
		// started on an empty list would find the length unchanged and store the old list's positions against the
		// new one. The caller looks again.
		return;
	}
	epoch.tombstone_positions.insert(epoch.tombstone_positions.end(), positions.begin(), positions.end());
	epoch.mirror_tombstone_positions.insert(epoch.mirror_tombstone_positions.end(), mirror_positions.begin(),
	                                        mirror_positions.end());
	if (!reverse_positions.empty()) {
		epoch.reverse_tombstone_positions.insert(epoch.reverse_tombstone_positions.end(), reverse_positions.begin(),
		                                         reverse_positions.end());
	}
	AccountPositionsLocked(epoch);
}

shared_ptr<CSRIndexSnapshot> CSRIndex::BuildSnapshot(ClientContext &context, DuckTransaction &transaction,
                                                     DataTable &table, const shared_ptr<CSRIndexEpoch> &epoch_p,
                                                     idx_t delta_count, idx_t tombstone_count, bool shareable,
                                                     CSRIndexReadScope &scope) const {
	auto &epoch = *epoch_p;
	auto width = epoch.partition_width;
	auto epoch_vertex_count = epoch.vertex_count;

	// The change log this reader considers: the publish lengths copied by the caller
	vector<CSRIndexDeltaEdge> delta_edges;
	vector<row_t> tombstone_rows;
	vector<uint32_t> tombstone_groups;
	vector<idx_t> tombstone_positions;
	vector<idx_t> reverse_tombstone_positions;
	vector<idx_t> mirror_tombstone_positions;
	// A shareable epoch is one of the index's retained epochs; a private one was built for this transaction alone
	if (shareable) {
		IndexLock l(*this);
		if (cached_snapshot && cached_snapshot_complete && cached_snapshot->epoch == epoch_p &&
		    cached_snapshot_change_count == change_count &&
		    VisibilityBound::Min(cached_snapshot_bound, transaction.view.visibility_bound) == cached_snapshot_bound) {
			snapshot_fast_hits++;
			return cached_snapshot;
		}
	}
	auto phase_start = std::chrono::steady_clock::now();
	auto snapshot_start = phase_start;
	auto phase_us = [&]() {
		auto now = std::chrono::steady_clock::now();
		auto us =
		    static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(now - phase_start).count());
		phase_start = now;
		return us;
	};
	// For the fast path: the log version this snapshot is taken at, and whether it has the whole log of that version
	uint64_t log_version = 0;
	bool whole_log = false;
	// The positions of the deleted epoch rows are resolved outside the index's mutex and the log is copied under it.
	// A fold can compact the log in between, or retire the epoch altogether; the copy is only taken when the
	// positions cover the tombstones it copies and the epoch is still one of the retained ones.
	// What earlier readers learned about the groups' commits (see GroupBounds). Only for a reader whose bound is a
	// commit timestamp: the bounds order such readers, and the reader has no changes of its own in the log (a
	// transaction with changes gets a private epoch and an empty log).
	auto reader_bound = transaction.view.visibility_bound;
	bool use_memo = !(MAX_COMMIT_ID < reader_bound);
	vector<GroupBounds> known_bounds;
	uint32_t known_bounds_base = 0;
	uint64_t resolve_us = 0;
	auto wanted_tombstones = tombstone_count;
	while (true) {
		phase_us();
		if (wanted_tombstones > 0) {
			ResolveTombstonePositions(context, epoch, wanted_tombstones);
		}
		resolve_us += phase_us();
		IndexLock l(*this);
		if (shareable && std::find(epochs.begin(), epochs.end(), epoch_p) == epochs.end()) {
			// Two folds since the epoch was chosen: the log no longer has what this epoch lacks. The caller chooses
			// an epoch again.
			return nullptr;
		}
		auto needed_tombstones = std::min<idx_t>(wanted_tombstones, tombstones.size());
		if (epoch.tombstone_positions.size() < needed_tombstones) {
			continue;
		}
		if (use_memo) {
			known_bounds = group_bounds;
			known_bounds_base = group_bounds_base;
		}
		delta_count = std::min<idx_t>(delta_count, delta.size());
		delta_edges.assign(delta.begin(), delta.begin() + NumericCast<int64_t>(delta_count));
		tombstone_count = needed_tombstones;
		log_version = change_count;
		whole_log = delta_count == delta.size() && tombstone_count == tombstones.size();
		for (idx_t i = 0; i < tombstone_count; i++) {
			tombstone_rows.push_back(tombstones[i].row);
			tombstone_groups.push_back(tombstones[i].group);
		}
		tombstone_positions.assign(epoch.tombstone_positions.begin(),
		                           epoch.tombstone_positions.begin() + NumericCast<int64_t>(tombstone_count));
		if (epoch.mirror_tombstone_positions.size() >= tombstone_count) {
			mirror_tombstone_positions.assign(epoch.mirror_tombstone_positions.begin(),
			                                  epoch.mirror_tombstone_positions.begin() +
			                                      NumericCast<int64_t>(tombstone_count));
		}
		if (epoch.reverse_tombstone_positions.size() >= tombstone_count) {
			reverse_tombstone_positions.assign(epoch.reverse_tombstone_positions.begin(),
			                                   epoch.reverse_tombstone_positions.begin() +
			                                       NumericCast<int64_t>(tombstone_count));
		}
		break;
	}

	auto copy_us = phase_us();
	// From here to the cache look-up the reader works on its copies and asks the table about row versions; the
	// entry's lock is not held while it does (CSRIndexReadScope)
	scope.Release();

	// Pass 1: which change groups' commits does this reader see? One row-version check per group; rows without a
	// group (loaded from storage) and deleted delta rows are checked individually. Commits are serialized, so the
	// visible groups are a prefix of the group sequence (aborted groups are visible to nobody) and the newest
	// visible group identifies the visible set.
	unordered_map<uint32_t, bool> commit_visible;
	uint32_t newest_visible_group = 0;
	//! Groups this reader had to ask the table about, with the answer
	vector<std::pair<uint32_t, bool>> learned_groups;
	// For the fast path: stays true while every change in the log is one this reader sees as committed. A commit it
	// does not see, or a row whose state it cannot tell apart (below), makes the snapshot one that a later reader
	// may not share without looking.
	bool every_change_seen = whole_log;
	auto group_commit_visible = [&](uint32_t group, bool visible_if_fetchable, row_t representative) {
		auto known = commit_visible.find(group);
		if (known == commit_visible.end()) {
			bool visible = false;
			bool decided = false;
			if (use_memo && group >= known_bounds_base && group - known_bounds_base < known_bounds.size()) {
				auto &bounds = known_bounds[group - known_bounds_base];
				if (bounds.seen && BoundAtMost(bounds.seen_from, reader_bound)) {
					visible = true;
					decided = true;
				} else if (bounds.unseen && BoundAtMost(reader_bound, bounds.unseen_until)) {
					visible = false;
					decided = true;
				}
			}
			if (!decided) {
				visible = table.CanFetch(transaction, representative) == visible_if_fetchable;
				if (use_memo) {
					learned_groups.emplace_back(group, visible);
				}
			}
			known = commit_visible.emplace(group, visible).first;
			if (known->second) {
				newest_visible_group = std::max(newest_visible_group, group);
			} else {
				every_change_seen = false;
			}
		}
		return known->second;
	};
	// Insert groups are decided on an undeleted row (a deleted row is unfetchable for two possible reasons)
	for (auto &entry : delta_edges) {
		if (entry.group != 0 && entry.group != CSRIndexDeltaEdge::DEAD_GROUP && entry.deleted_group == 0) {
			group_commit_visible(entry.group, true, entry.row);
		}
	}
	vector<bool> delta_visible(delta_edges.size());
	for (idx_t i = 0; i < delta_edges.size(); i++) {
		auto &entry = delta_edges[i];
		bool insert_visible;
		if (entry.group == CSRIndexDeltaEdge::DEAD_GROUP) {
			delta_visible[i] = false;
			continue;
		}
		if (entry.group == 0) {
			// Loaded from storage: committed before the restart, so visible unless deleted
			if (entry.deleted_group == 0) {
				delta_visible[i] = table.CanFetch(transaction, entry.row);
				every_change_seen = every_change_seen && delta_visible[i];
				continue;
			}
			insert_visible = true;
		} else {
			auto known = commit_visible.find(entry.group);
			if (known == commit_visible.end()) {
				// Every row of the group is deleted: this row's fetchability decides for it. Fetchable, the reader
				// does not see the delete; not fetchable, it sees the delete or does not see the insert. Neither
				// says that it has seen both commits, unless the reader's epoch accounts for the row: the fold
				// that built it had seen both, and the row is no change to a reader of that epoch.
				delta_visible[i] = table.CanFetch(transaction, entry.row);
				if (entry.covered_epoch > epoch.generation) {
					every_change_seen = false;
				}
				continue;
			}
			insert_visible = known->second;
		}
		if (!insert_visible) {
			delta_visible[i] = false;
		} else if (entry.deleted_group == 0) {
			delta_visible[i] = true;
		} else {
			// The insert is visible, so the row is unfetchable exactly when the reader sees the deleting commit
			delta_visible[i] = !group_commit_visible(entry.deleted_group, false, entry.row);
		}
	}
	vector<bool> tombstone_applied(tombstone_rows.size());
	for (idx_t i = 0; i < tombstone_rows.size(); i++) {
		if (tombstone_positions[i] == DConstants::INVALID_INDEX) {
			continue; // a row no retained epoch contains
		}
		if (tombstone_groups[i] == CSRIndexTombstone::DEAD_GROUP) {
			continue; // its delete was reverted
		}
		// An epoch row is visible to every reader of the epoch, so it is not fetchable exactly when the reader sees
		// the deleting commit
		tombstone_applied[i] = tombstone_groups[i] == 0
		                           ? !table.CanFetch(transaction, tombstone_rows[i])
		                           : group_commit_visible(tombstone_groups[i], false, tombstone_rows[i]);
		every_change_seen = every_change_seen && tombstone_applied[i];
	}

	// Two readers share a snapshot only when they see the same visible groups and made the same per-row decisions (a
	// fully deleted change group is decided per row, so the newest visible group alone does not identify the view).
	auto visibility_us = phase_us();
	uint64_t visibility_hash = VISIBILITY_HASH_SEED;
	auto mix = [&](uint64_t value) {
		visibility_hash = (visibility_hash ^ value) * VISIBILITY_HASH_PRIME;
	};
	mix(newest_visible_group);
	for (idx_t i = 0; i < delta_visible.size(); i++) {
		mix(delta_visible[i] ? i * 2 + 1 : i * 2);
	}
	for (idx_t i = 0; i < tombstone_applied.size(); i++) {
		mix(tombstone_applied[i] ? i * 2 + 1 : i * 2);
	}
	mix(delta_visible.size());
	mix(tombstone_applied.size());
	scope.Reacquire();
	if (!learned_groups.empty()) {
		// Record what this reader learned for the readers after it. A commit that was still running, or that failed,
		// when this reader asked is recorded as unseen at this reader's bound, which stays true: its commit
		// timestamp, if it gets one, is later than every bound handed out before.
		IndexLock l(*this);
		for (auto &learned : learned_groups) {
			auto group = learned.first;
			if (group < group_bounds_base) {
				continue; // left the log meanwhile
			}
			auto position = group - group_bounds_base;
			if (position >= group_bounds.size()) {
				group_bounds.resize(position + 1);
			}
			auto &bounds = group_bounds[position];
			if (learned.second) {
				if (!bounds.seen || BoundAtMost(reader_bound, bounds.seen_from)) {
					bounds.seen_from = reader_bound;
					bounds.seen = true;
				}
			} else if (!bounds.unseen || BoundAtMost(bounds.unseen_until, reader_bound)) {
				bounds.unseen_until = reader_bound;
				bounds.unseen = true;
			}
		}
		AccountChangeLogLocked();
	}
	auto hash_us = phase_us();
	if (shareable) {
		IndexLock l(*this);
		if (cached_snapshot && cached_snapshot->epoch == epoch_p && cached_snapshot_generation == epoch.generation &&
		    cached_snapshot_group == newest_visible_group && cached_snapshot_visibility == visibility_hash) {
			snapshot_cache_hits++;
			if (every_change_seen && !cached_snapshot_complete && log_version == change_count) {
				// The same snapshot, now found by a reader that has seen every change: later readers may take it
				// without looking
				cached_snapshot_complete = true;
				cached_snapshot_change_count = log_version;
				cached_snapshot_bound = transaction.view.visibility_bound;
			}
			snapshot_hit_copy_us = copy_us;
			snapshot_hit_visibility_us = visibility_us;
			snapshot_hit_hash_us = hash_us;
			snapshot_hit_us = resolve_us + copy_us + visibility_us + hash_us;
			return cached_snapshot;
		}
	}

	auto snapshot = make_shared_ptr<CSRIndexSnapshot>();
	snapshot->undirected = undirected;
	snapshot->epoch = epoch_p;
	snapshot->partition_width = width;
	snapshot->partitions = epoch.csr->forward_partitions;
	snapshot->edge_count = epoch.edge_count;

	snapshot->directory = epoch.forward_directory;
	bool stored_reverse = !epoch.csr->reverse_partitions.empty();
	if (stored_reverse) {
		snapshot->reverse_partitions = epoch.csr->reverse_partitions;
		snapshot->reverse_directory = epoch.reverse_directory;
	}

	// Tombstones: epoch edges deleted by commits this reader sees are suppressed, on both sides
	auto suppress = [&](unsafe_vector<shared_ptr<vector<uint64_t>>> &suppressed,
	                    const unsafe_vector<shared_ptr<LocalCSR>> &partitions, idx_t position) {
		auto partition_idx = PositionPartition(position);
		auto offset = PositionOffset(position);
		auto &bitmap = suppressed[partition_idx];
		if (!bitmap) {
			bitmap = make_shared_ptr<vector<uint64_t>>((partitions[partition_idx]->e.size() + 63) / 64);
		}
		(*bitmap)[offset >> 6] |= uint64_t(1) << (offset & 63);
	};
	if (tombstone_count > 0) {
		snapshot->suppressed.resize(snapshot->partitions.size());
		if (stored_reverse) {
			snapshot->reverse_suppressed.resize(snapshot->reverse_partitions.size());
		}
		for (idx_t i = 0; i < tombstone_count; i++) {
			if (!tombstone_applied[i]) {
				continue;
			}
			suppress(snapshot->suppressed, snapshot->partitions, tombstone_positions[i]);
			snapshot->edge_count--;
			if (i < mirror_tombstone_positions.size() && mirror_tombstone_positions[i] != DConstants::INVALID_INDEX) {
				// Undirected: the mirrored edge of the same row goes too. The epoch counts both directions.
				suppress(snapshot->suppressed, snapshot->partitions, mirror_tombstone_positions[i]);
				snapshot->edge_count--;
			}
			if (stored_reverse && i < reverse_tombstone_positions.size() &&
			    reverse_tombstone_positions[i] != DConstants::INVALID_INDEX) {
				suppress(snapshot->reverse_suppressed, snapshot->reverse_partitions, reverse_tombstone_positions[i]);
			}
		}
	}

	// Delta: edges committed after the epoch that this reader sees, bucketed by destination range
	struct DeltaEntry {
		uint32_t src;
		uint16_t local_dst;
		row_t row;
	};
	struct VisibleDeltaEdge {
		uint32_t src;
		uint32_t dst;
		row_t row;
	};
	auto lookup_or_add = [&](int64_t key) -> uint32_t {
		auto id = epoch.dictionary->Lookup(key);
		if (id != DConstants::INVALID_INDEX) {
			return NumericCast<uint32_t>(id);
		}
		auto entry = snapshot->extra_key_to_id.find(key);
		if (entry != snapshot->extra_key_to_id.end()) {
			return entry->second;
		}
		auto new_id = NumericCast<uint32_t>(epoch_vertex_count + snapshot->extra_keys.size());
		snapshot->extra_keys.push_back(key);
		snapshot->extra_key_to_id.emplace(key, new_id);
		return new_id;
	};
	vector<VisibleDeltaEdge> visible_edges;
	for (idx_t i = 0; i < delta_edges.size(); i++) {
		if (!delta_visible[i]) {
			continue;
		}
		auto &edge = delta_edges[i];
		if (edge.covered_epoch <= epoch.generation) {
			// Already an edge of this epoch (the entry stays in the log for readers of an older retained epoch);
			// adding it again would traverse it twice
			continue;
		}
		bool ids_valid = edge.id_generation == epoch.generation;
		auto src = ids_valid && edge.src_id < epoch_vertex_count ? edge.src_id : lookup_or_add(edge.src_key);
		auto dst = ids_valid && edge.dst_id < epoch_vertex_count ? edge.dst_id : lookup_or_add(edge.dst_key);
		visible_edges.push_back({src, dst, edge.row});
		if (undirected) {
			visible_edges.push_back({dst, src, edge.row});
		}
	}
	snapshot->vertex_count = epoch_vertex_count + snapshot->extra_keys.size();
	snapshot->edge_count += visible_edges.size();
	auto overlay_us = phase_us();

	// Every destination range up to the snapshot's vertex count must have a partition, because the kernel clears and
	// checks the frontier per partition range. Ranges beyond the epoch get empty cover partitions; the part of the
	// epoch's last range above the epoch's vertex count gets one too.
	auto total_ranges = GetPartitionedCSRRangeCount(snapshot->vertex_count, width);
	auto epoch_end = epoch_vertex_count + 2;
	auto snapshot_end = snapshot->vertex_count + 2;
	// Ranges beyond the epoch get empty cover partitions (same ranges on both sides, so one range -> list mapping)
	vector<idx_t> range_to_list(total_ranges, DConstants::INVALID_INDEX);
	auto add_covers = [&](unsafe_vector<shared_ptr<LocalCSR>> &partitions, bool record) {
		auto epoch_ranges = partitions.size();
		if (record) {
			for (idx_t partition_idx = 0; partition_idx < epoch_ranges; partition_idx++) {
				range_to_list[partition_idx] = partition_idx;
			}
		}
		if (snapshot_end <= epoch_end) {
			return;
		}
		auto last_range_end = epoch_ranges * width;
		if (epoch_end < std::min(last_range_end, snapshot_end)) {
			auto cover = make_shared_ptr<LocalCSR>(epoch_end, std::min(last_range_end, snapshot_end),
			                                       snapshot->vertex_count, false);
			cover->v_array_size = 0;
			cover->sparse_rows_initialized = true;
			cover->initialized_e = true;
			partitions.push_back(std::move(cover));
		}
		for (idx_t range = epoch_ranges; range < total_ranges; range++) {
			auto start_vertex = range * width;
			auto end_vertex = std::min<idx_t>(start_vertex + width, snapshot_end);
			auto cover = make_shared_ptr<LocalCSR>(start_vertex, end_vertex, snapshot->vertex_count, false);
			cover->v_array_size = 0;
			cover->sparse_rows_initialized = true;
			cover->initialized_e = true;
			if (record) {
				range_to_list[range] = partitions.size();
			}
			partitions.push_back(std::move(cover));
		}
	};
	add_covers(snapshot->partitions, true);
	if (stored_reverse) {
		add_covers(snapshot->reverse_partitions, false);
		snapshot->reverse_delta_partitions.resize(snapshot->reverse_partitions.size());
		snapshot->reverse_suppressed.resize(snapshot->reverse_partitions.size());
	}
	snapshot->delta_partitions.resize(snapshot->partitions.size());
	snapshot->suppressed.resize(snapshot->partitions.size());

	// Bucket the visible edges by destination range, then sort and pack every range in parallel: the rebuild after
	// a commit is O(D) and this is where its time goes once visibility is decided per change group. The reverse side
	// packs the same edges with the endpoints swapped and without row ids.
	auto pack_companions = [&](const vector<VisibleDeltaEdge> &edges, unsafe_vector<shared_ptr<LocalCSR>> &companions,
	                           bool keep_rows) {
		if (edges.empty()) {
			return;
		}
		auto thread_count = std::max<idx_t>(1, TaskScheduler::GetScheduler(context).NumberOfThreads());
		idx_t slice_count = std::min<idx_t>(thread_count, (edges.size() + EDGE_SLICE_SIZE - 1) / EDGE_SLICE_SIZE);
		slice_count = std::max<idx_t>(1, slice_count);
		auto slice_size = (edges.size() + slice_count - 1) / slice_count;
		vector<vector<idx_t>> slice_histograms(slice_count, vector<idx_t>(total_ranges, 0));
		ParallelFor(context, slice_count, thread_count, [&](idx_t begin, idx_t end, idx_t) {
			InterruptChecker interrupt(context);
			for (idx_t slice = begin; slice < end; slice++) {
				auto &histogram = slice_histograms[slice];
				auto first = slice * slice_size;
				auto last = std::min<idx_t>(edges.size(), first + slice_size);
				for (idx_t i = first; i < last; i++) {
					histogram[edges[i].dst / width]++;
					interrupt.Step();
				}
			}
		});
		// Offsets per range and per slice within the range (counting sort, stable within a slice)
		vector<idx_t> range_offsets(total_ranges + 1, 0);
		for (idx_t range = 0; range < total_ranges; range++) {
			idx_t count = 0;
			for (idx_t slice = 0; slice < slice_count; slice++) {
				auto slice_count_in_range = slice_histograms[slice][range];
				slice_histograms[slice][range] = range_offsets[range] + count;
				count += slice_count_in_range;
			}
			range_offsets[range + 1] = range_offsets[range] + count;
		}
		vector<DeltaEntry> bucketed(edges.size());
		ParallelFor(context, slice_count, thread_count, [&](idx_t begin, idx_t end, idx_t) {
			InterruptChecker interrupt(context);
			for (idx_t slice = begin; slice < end; slice++) {
				auto &cursor = slice_histograms[slice];
				auto first = slice * slice_size;
				auto last = std::min<idx_t>(edges.size(), first + slice_size);
				for (idx_t i = first; i < last; i++) {
					auto &edge = edges[i];
					auto range = edge.dst / width;
					bucketed[cursor[range]++] = {edge.src, NumericCast<uint16_t>(edge.dst - range * width), edge.row};
					interrupt.Step();
				}
			}
		});
		auto src_bits = CSRSourceBits(snapshot->vertex_count);
		ParallelFor(context, total_ranges, thread_count, [&](idx_t begin, idx_t end, idx_t) {
			vector<DeltaEntry> entries;
			vector<DeltaEntry> scratch;
			vector<idx_t> histogram;
			InterruptChecker interrupt(context);
			for (idx_t range = begin; range < end; range++) {
				auto first = range_offsets[range];
				auto last = range_offsets[range + 1];
				interrupt.Step(last - first + 1);
				if (first == last) {
					continue;
				}
				entries.assign(bucketed.begin() + NumericCast<int64_t>(first),
				               bucketed.begin() + NumericCast<int64_t>(last));
				CSRRadixSortBySource(entries, scratch, histogram, src_bits);
				auto start_vertex = range * width;
				auto end_vertex = std::min<idx_t>(start_vertex + width, snapshot_end);
				vector<row_t> delta_rows(keep_rows ? entries.size() : 0);
				auto delta_partition = CSREmitSparsePartition(
				    start_vertex, end_vertex, snapshot->vertex_count, entries,
				    [&](idx_t position, const DeltaEntry &entry) {
					    if (keep_rows) {
						    delta_rows[position] = entry.row;
					    }
				    },
				    GetPathFindingRowBucketRows(context));
				if (keep_rows) {
					delta_partition->owned_row_ids = std::move(delta_rows);
					delta_partition->row_ids = delta_partition->owned_row_ids.data();
				}
				companions[range_to_list[range]] = std::move(delta_partition);
			}
		});
	};
	pack_companions(visible_edges, snapshot->delta_partitions, true);
	if (stored_reverse) {
		vector<VisibleDeltaEdge> reverse_edges;
		reverse_edges.reserve(visible_edges.size());
		for (auto &edge : visible_edges) {
			reverse_edges.push_back({edge.dst, edge.src, edge.row});
		}
		pack_companions(reverse_edges, snapshot->reverse_delta_partitions, false);
	} else if (undirected) {
		// Both directions are in the forward side already: the reverse view is the same vectors
		snapshot->reverse_partitions = snapshot->partitions;
		snapshot->reverse_directory = snapshot->directory;
		snapshot->reverse_delta_partitions = snapshot->delta_partitions;
		snapshot->reverse_suppressed = snapshot->suppressed;
	}
	// The overlay is heap memory this read query built: the buffer pool accounts for it until the snapshot goes,
	// without failing the query when it does not fit (see MemoryReservation)
	idx_t overlay_bytes = snapshot->extra_keys.capacity() * sizeof(int64_t) + HashMapBytes(snapshot->extra_key_to_id);
	auto add_overlay = [&](const unsafe_vector<shared_ptr<LocalCSR>> &companions,
	                       const unsafe_vector<shared_ptr<vector<uint64_t>>> &suppressed) {
		for (auto &companion : companions) {
			overlay_bytes += companion ? PartitionBytes(*companion) : 0;
		}
		for (auto &bitmap : suppressed) {
			overlay_bytes += bitmap ? bitmap->capacity() * sizeof(uint64_t) : 0;
		}
	};
	add_overlay(snapshot->delta_partitions, snapshot->suppressed);
	if (stored_reverse) {
		add_overlay(snapshot->reverse_delta_partitions, snapshot->reverse_suppressed);
	}
	snapshot->overlay_memory.Set(IndexBufferManager(context), overlay_bytes);
	snapshot_count++;
	snapshot_last_resolve_us = resolve_us;
	snapshot_last_visibility_us = visibility_us;
	snapshot_last_copy_us = copy_us;
	snapshot_last_hash_us = hash_us;
	snapshot_last_overlay_us = overlay_us;
	snapshot_last_pack_us = phase_us();
	snapshot_last_us = static_cast<uint64_t>(
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - snapshot_start)
	        .count());
	snapshot_last_delta = delta_edges.size();
	snapshot_last_tombstones = tombstone_rows.size();
	if (shareable) {
		IndexLock l(*this);
		cached_snapshot = snapshot;
		cached_snapshot_generation = epoch.generation;
		cached_snapshot_group = newest_visible_group;
		cached_snapshot_visibility = visibility_hash;
		cached_snapshot_complete = every_change_seen;
		cached_snapshot_change_count = log_version;
		cached_snapshot_bound = transaction.view.visibility_bound;
	}
	return snapshot;
}

bool CSRIndex::FoldDue(DuckTransaction &transaction, double ratio) const {
	IndexLock l(*this);
	EnsureLoadedLocked(l);
	if (epochs.empty()) {
		return false; // the first epoch is built by Snapshot
	}
	// Folds install epochs in visibility order. An older transaction that folds after a newer one would install an
	// older epoch as the newest, and compaction would then drop the log entries only the newer epoch covered, hiding
	// committed edges from new transactions.
	auto &newest = epochs.back()->bound;
	auto mine = transaction.view.visibility_bound;
	if (VisibilityBound::Min(newest, mine) == mine) {
		return false;
	}
	if (ratio <= 0) {
		return true;
	}
	// An automatic fold is due when the log the newest epoch does not account for has grown past the ratio. The
	// raw log also keeps the entries the retained older epoch still needs, so a trigger on its size would stay over the
	// ratio until a second fold dropped that epoch (two folds per crossing).
	auto pending = PendingLogLocked();
	bool over_ratio =
	    static_cast<double>(pending) > ratio * static_cast<double>(std::max<idx_t>(1, epochs.back()->edge_count));
	if (!over_ratio) {
		return false;
	}
	// After an automatic fold that did not fit memory_limit, the next one waits for the log to double
	return pending >= fold_retry_pending;
}

void CSRIndex::PostponeAutomaticFold() const {
	IndexLock l(*this);
	fold_retry_pending = 2 * std::max<idx_t>(1, PendingLogLocked());
}

void CSRIndex::InstallFoldedEpoch(DuckTransaction &transaction, DataTable &table, shared_ptr<CSRIndexEpoch> epoch,
                                  uint64_t fold_us, uint64_t scan_us, bool merged, idx_t rebuilt, uint64_t snapshot_us,
                                  CSRIndexReadScope &scope) const {
	{
		// The ordering check again: the rebuild ran outside the index lock
		IndexLock l(*this);
		if (!epochs.empty() && VisibilityBound::Min(epochs.back()->bound, transaction.view.visibility_bound) ==
		                           transaction.view.visibility_bound) {
			return;
		}
	}
	fold_last_partitions = epoch->csr->forward_partitions.size();
	fold_last_rebuilt = rebuilt;
	fold_last_snapshot_us = snapshot_us;
	InstallEpochAndCompact(transaction, table, std::move(epoch), scope);
	{
		IndexLock l(*this);
		fold_retry_pending = 0;
	}
	fold_count++;
	if (merged) {
		fold_merge_count++;
	}
	fold_total_us += fold_us;
	fold_last_us = fold_us;
	fold_last_scan_us = scan_us;
}

shared_ptr<CSRIndexSnapshot> CSRIndex::FoldSnapshot(ClientContext &context, DuckTransaction &transaction,
                                                    DataTable &table, CSRIndexReadScope &scope) const {
	auto state = LogStateFor(transaction.view.visibility_bound);
	if (!state.epoch) {
		return nullptr;
	}
	{
		IndexLock l(*this);
		if (epochs.empty() || epochs.back() != state.epoch) {
			return nullptr;
		}
	}
	return BuildSnapshot(context, transaction, table, state.epoch, state.delta_count, state.tombstone_count, true,
	                     scope);
}

shared_ptr<CSRIndexEpoch> CSRIndex::MergeEpoch(ClientContext &context, const CSRIndexSnapshot &snapshot,
                                               VisibilityBound bound, idx_t &rebuilt) {
	auto &old_epoch = *snapshot.epoch;
	auto &buffer_manager = IndexBufferManager(context);
	auto width = old_epoch.partition_width;
	auto vertex_count = snapshot.vertex_count;
	auto rows_per_bucket = GetPathFindingRowBucketRows(context);
	auto thread_count = std::max<idx_t>(1, TaskScheduler::GetScheduler(context).NumberOfThreads());

	auto epoch = make_shared_ptr<CSRIndexEpoch>();
	epoch->bound = bound;
	epoch->vertex_count = vertex_count;
	epoch->partition_width = width;
	// The snapshot numbered its new vertices above the epoch, id = epoch vertex count + position; the dictionary
	// keeps exactly those ids, so every id in the old partitions and in the overlay stays valid. The key-ordered
	// arrays are buffers of the old dictionary and are shared, not copied.
	if (snapshot.extra_keys.empty()) {
		epoch->dictionary = old_epoch.dictionary;
	} else {
		auto &old_dictionary = *old_epoch.dictionary;
		auto dictionary = make_shared_ptr<CSRIndexDictionary>();
		dictionary->ordered_part = old_dictionary.ordered_part ? old_dictionary.ordered_part : old_epoch.dictionary;
		dictionary->dense = old_dictionary.dense;
		dictionary->identity = old_dictionary.identity;
		dictionary->min_key = old_dictionary.min_key;
		dictionary->count = old_dictionary.count;
		dictionary->extra_keys = old_dictionary.extra_keys;
		dictionary->extra_ids = old_dictionary.extra_ids;
		for (auto key : snapshot.extra_keys) {
			dictionary->extra_ids.emplace(key, NumericCast<uint32_t>(dictionary->Size()));
			dictionary->extra_keys.push_back(key);
		}
		dictionary->AccountExtraKeys(buffer_manager);
		epoch->dictionary = std::move(dictionary);
	}
	if (epoch->dictionary->Size() != vertex_count) {
		throw InternalException("CSR index merge fold: %llu keys for %llu vertices", epoch->dictionary->Size(),
		                        vertex_count);
	}

	// The snapshot lists the epoch's partitions first, one per destination range, and behind them the covers of the
	// ranges above the epoch; a cover that starts on a range boundary is that range's entry (the cover of the tail
	// of the epoch's last range starts inside the range). The reverse side has the same ranges and the same list.
	auto old_ranges = old_epoch.csr->forward_partitions.size();
	auto partition_count = GetPartitionedCSRRangeCount(vertex_count, width);
	vector<idx_t> range_to_list(partition_count, DConstants::INVALID_INDEX);
	for (idx_t range = 0; range < old_ranges && range < partition_count; range++) {
		range_to_list[range] = range;
	}
	for (idx_t list_idx = old_ranges; list_idx < snapshot.partitions.size(); list_idx++) {
		auto start_vertex = snapshot.partitions[list_idx]->start_vertex;
		if (start_vertex % width == 0 && start_vertex / width < partition_count) {
			range_to_list[start_vertex / width] = list_idx;
		}
	}

	struct MergeEdge {
		uint32_t src;
		uint16_t local_dst;
		row_t row;
	};
	bool stored_reverse = !old_epoch.csr->reverse_partitions.empty();
	auto csr = make_shared_ptr<PartitionedCSRIndex>();
	csr->vertex_count = vertex_count + 2;
	csr->capabilities = PartitionedCSRCapabilities::FORWARD;
	epoch->partition_row_ids.resize(partition_count);
	// One side of the index: the forward partitions with their row ids, or the reverse partitions without. A
	// partition of the old epoch that the overlay neither adds to nor suppresses in is shared; every other range is
	// merged by source from the old partition's unsuppressed rows and the overlay's rows.
	auto merge_side = [&](const unsafe_vector<shared_ptr<LocalCSR>> &old_partitions,
	                      const unsafe_vector<shared_ptr<LocalCSR>> &companions,
	                      const unsafe_vector<shared_ptr<vector<uint64_t>>> &suppressed_bitmaps,
	                      unsafe_vector<shared_ptr<LocalCSR>> &result, bool with_rows, idx_t &edge_total,
	                      idx_t &rebuilt_total) {
		result.resize(partition_count);
		std::atomic<idx_t> edge_count {0};
		std::atomic<idx_t> rebuilt_count {0};
		ParallelFor(context, partition_count, thread_count, [&](idx_t begin, idx_t end, idx_t) {
			vector<MergeEdge> edges;
			InterruptChecker interrupt(context);
			// The edges of the range being merged, at the largest range of this thread so far
			DuckPGQMemoryReservation merge_memory(context);
			for (idx_t range = begin; range < end; range++) {
				auto list_idx = range_to_list[range];
				auto start_vertex = range * width;
				auto end_vertex = std::min<idx_t>(start_vertex + width, vertex_count + 2);
				const LocalCSR *old_partition = range < old_partitions.size() ? old_partitions[range].get() : nullptr;
				const LocalCSR *companion = nullptr;
				const vector<uint64_t> *suppressed = nullptr;
				if (list_idx != DConstants::INVALID_INDEX) {
					if (list_idx < companions.size()) {
						companion = companions[list_idx].get();
					}
					if (list_idx < suppressed_bitmaps.size()) {
						suppressed = suppressed_bitmaps[list_idx].get();
					}
				}
				if (old_partition && !companion && !suppressed && old_partition->end_vertex == end_vertex) {
					// Nothing the folding transaction sees changed this range: the new epoch shares the partition
					result[range] = old_partitions[range];
					if (with_rows) {
						epoch->partition_row_ids[range] = old_epoch.partition_row_ids[range];
					}
					edge_count.fetch_add(old_partition->e.size(), std::memory_order_relaxed);
					continue;
				}
				// Merge by source. Where both have a row for a source, the two runs are merged by destination offset.
				edges.clear();
				auto range_edges =
				    (old_partition ? old_partition->e.size() : 0) + (companion ? companion->e.size() : 0);
				if (range_edges * sizeof(MergeEdge) > merge_memory.Size()) {
					merge_memory.Resize(range_edges * sizeof(MergeEdge));
				}
				edges.reserve(range_edges);
				interrupt.Step(edges.capacity() + 1);
				idx_t old_rows = old_partition ? old_partition->source_vertices.size() : 0;
				idx_t new_rows = companion ? companion->source_vertices.size() : 0;
				idx_t old_row = 0;
				idx_t new_row = 0;
				auto append_old = [&](idx_t row) {
					for (idx_t o = old_partition->row_offsets[row]; o < old_partition->row_offsets[row + 1]; o++) {
						if (suppressed && (((*suppressed)[o >> 6] >> (o & 63)) & 1)) {
							continue;
						}
						edges.push_back({old_partition->source_vertices[row], old_partition->e[o],
						                 with_rows ? old_partition->row_ids[o] : 0});
					}
				};
				auto append_new = [&](idx_t row) {
					for (idx_t o = companion->row_offsets[row]; o < companion->row_offsets[row + 1]; o++) {
						edges.push_back(
						    {companion->source_vertices[row], companion->e[o], with_rows ? companion->row_ids[o] : 0});
					}
				};
				while (old_row < old_rows || new_row < new_rows) {
					if (new_row == new_rows || (old_row < old_rows && old_partition->source_vertices[old_row] <
					                                                      companion->source_vertices[new_row])) {
						append_old(old_row++);
					} else if (old_row == old_rows ||
					           companion->source_vertices[new_row] < old_partition->source_vertices[old_row]) {
						append_new(new_row++);
					} else {
						auto first = edges.size();
						append_old(old_row++);
						auto middle = edges.size();
						append_new(new_row++);
						std::inplace_merge(
						    edges.begin() + NumericCast<int64_t>(first), edges.begin() + NumericCast<int64_t>(middle),
						    edges.end(),
						    [](const MergeEdge &a, const MergeEdge &b) { return a.local_dst < b.local_dst; });
					}
				}
				if (with_rows) {
					auto row_ids = make_shared_ptr<ManagedArray<row_t>>(&buffer_manager);
					row_ids->resize(edges.size());
					auto rows = row_ids->data();
					result[range] = CSREmitSparsePartition(
					    start_vertex, end_vertex, vertex_count, edges,
					    [&](idx_t position, const MergeEdge &edge) { rows[position] = edge.row; }, rows_per_bucket,
					    &buffer_manager);
					result[range]->row_ids = rows;
					epoch->partition_row_ids[range] = std::move(row_ids);
				} else {
					result[range] = CSREmitSparsePartition(
					    start_vertex, end_vertex, vertex_count, edges, [](idx_t, const MergeEdge &) {}, rows_per_bucket,
					    &buffer_manager);
				}
				edge_count.fetch_add(edges.size(), std::memory_order_relaxed);
				rebuilt_count.fetch_add(1, std::memory_order_relaxed);
			}
		});
		edge_total = edge_count.load();
		rebuilt_total = rebuilt_count.load();
	};
	idx_t forward_edges = 0;
	merge_side(old_epoch.csr->forward_partitions, snapshot.delta_partitions, snapshot.suppressed,
	           csr->forward_partitions, true, forward_edges, rebuilt);
	if (stored_reverse) {
		idx_t reverse_edges = 0;
		idx_t reverse_rebuilt = 0;
		csr->capabilities |= PartitionedCSRCapabilities::REVERSE;
		merge_side(old_epoch.csr->reverse_partitions, snapshot.reverse_delta_partitions, snapshot.reverse_suppressed,
		           csr->reverse_partitions, false, reverse_edges, reverse_rebuilt);
		if (reverse_edges != forward_edges) {
			throw InternalException("CSR index merge fold: %llu forward and %llu reverse edges", forward_edges,
			                        reverse_edges);
		}
	}
	csr->edge_count = forward_edges;
	epoch->edge_count = csr->edge_count;
	epoch->csr = std::move(csr);
	BuildEpochDirectories(context, *epoch, buffer_manager, thread_count);
	return epoch;
}

void CSRIndex::VerifyMergedEpoch(const CSRIndexEpoch &merged, const CSRIndexEpoch &scanned) {
	struct KeyedEdge {
		int64_t src;
		int64_t dst;
		row_t row;
		bool operator<(const KeyedEdge &other) const {
			return std::tie(src, dst, row) < std::tie(other.src, other.dst, other.row);
		}
		bool operator==(const KeyedEdge &other) const {
			return src == other.src && dst == other.dst && row == other.row;
		}
	};
	// The edges of one side by key: (row's vertex, offset's vertex, row id), the row id 0 on the reverse side
	auto edges_of = [](const CSRIndexEpoch &epoch, bool forward) {
		auto &partitions = forward ? epoch.csr->forward_partitions : epoch.csr->reverse_partitions;
		vector<KeyedEdge> edges;
		edges.reserve(epoch.edge_count);
		for (idx_t partition_idx = 0; partition_idx < partitions.size(); partition_idx++) {
			auto &partition = *partitions[partition_idx];
			if (partition.start_vertex != partition_idx * epoch.partition_width) {
				throw InternalException("CSR index merge fold: partition %llu starts at vertex %llu", partition_idx,
				                        partition.start_vertex);
			}
			for (idx_t row = 0; row < partition.source_vertices.size(); row++) {
				auto src = epoch.dictionary->KeyOf(partition.source_vertices[row]);
				for (idx_t o = partition.row_offsets[row]; o < partition.row_offsets[row + 1]; o++) {
					edges.push_back({src, epoch.dictionary->KeyOf(partition.start_vertex + partition.e[o]),
					                 forward ? (*epoch.partition_row_ids[partition_idx])[o] : 0});
				}
			}
		}
		std::sort(edges.begin(), edges.end());
		return edges;
	};
	if (merged.csr->reverse_partitions.empty() != scanned.csr->reverse_partitions.empty()) {
		throw InternalException("CSR index merge fold: only one of the epochs has a reverse side");
	}
	for (auto forward : {true, false}) {
		if (!forward && merged.csr->reverse_partitions.empty()) {
			break;
		}
		auto side = forward ? "forward" : "reverse";
		auto merged_edges = edges_of(merged, forward);
		auto scanned_edges = edges_of(scanned, forward);
		if (merged_edges.size() != scanned_edges.size() || merged.edge_count != scanned.edge_count) {
			throw InternalException("CSR index merge fold: %llu %s edges merged, %llu scanned from the table",
			                        merged_edges.size(), side, scanned_edges.size());
		}
		for (idx_t i = 0; i < merged_edges.size(); i++) {
			if (!(merged_edges[i] == scanned_edges[i])) {
				throw InternalException("CSR index merge fold: %s edge %llu is (%lld, %lld, row %lld) merged and "
				                        "(%lld, %lld, row %lld) scanned from the table",
				                        side, i, merged_edges[i].src, merged_edges[i].dst, merged_edges[i].row,
				                        scanned_edges[i].src, scanned_edges[i].dst, scanned_edges[i].row);
			}
		}
	}
}

bool CSRIndex::RunFold(ClientContext &context, const shared_ptr<IndexEntry> &entry, DuckTableEntry &table,
                       double ratio) {
	auto &transaction = DuckTransaction::Get(context, table.catalog);
	auto &storage = table.GetStorage();
	if (transaction.ChangesMade()) {
		if (ratio > 0) {
			return false; // a reader with its own changes gets a private epoch from Snapshot
		}
		throw InvalidInputException("A CSR index cannot be folded by a transaction with uncommitted changes");
	}
	// The table rebuild, seconds on a large table, runs without the entry's read handle. DuckDB's StorageLock lets a
	// writer that is waiting for the exclusive lock (the next commit's Append) block every later shared lock until the
	// handle is released, so a fold under the handle would stall the writer and every other reader for its whole
	// duration. The fold mutex is shared so that it outlives a dropped index; the index object itself is only touched
	// under a handle, and the install is skipped when the entry was rebound meanwhile.
	shared_ptr<mutex> fold_mutex;
	unique_lock<mutex> fold_guard;
	vector<column_t> columns;
	bool undirected = false;
	bool reverse = false;
	const CSRIndex *identity = nullptr;
	{
		auto handle = entry->GetReadHandle<CSRIndex>();
		auto &index = *handle.operator->();
		if (!index.FoldDue(transaction, ratio)) {
			return false;
		}
		fold_mutex = index.fold_lock;
		fold_guard = unique_lock<mutex>(*fold_mutex, std::defer_lock);
		identity = &index;
		if (ratio > 0) {
			// An automatic fold that finds another fold running does not wait: this reader's epoch and log are
			// valid as they are, and the running fold installs the newer epoch
			if (!fold_guard.try_lock()) {
				return false;
			}
		}
	}
	if (ratio <= 0) {
		// An explicit fold waits for a running fold. It waits without the entry's lock: a fold takes that lock
		// again while it holds the fold mutex, behind any commit that is waiting for it
		fold_guard.lock();
	}
	{
		auto handle = entry->GetReadHandle<CSRIndex>();
		auto &index = *handle.operator->();
		if (&index != identity) {
			return false;
		}
		if (!index.FoldDue(transaction, ratio)) {
			return false; // the fold that just finished did the work
		}
		columns = index.column_ids;
		undirected = index.undirected;
		reverse = index.reverse;
	}
	auto fold_start = std::chrono::steady_clock::now();
	uint64_t scan_us = 0;
	shared_ptr<CSRIndexEpoch> epoch;
	bool merged = false;
	idx_t rebuilt = 0;
	uint64_t snapshot_us = 0;
	try {
		if (GetCSRIndexMergeFold(context)) {
			// Merge fold: the snapshot is taken under the read handle, as a query takes its own; the merge runs without
			// it, on the snapshot's shared partitions
			shared_ptr<CSRIndexSnapshot> snapshot;
			{
				CSRIndexReadScope scope(entry);
				if (&scope.Index() != identity) {
					return false;
				}
				snapshot = scope.Index().FoldSnapshot(context, transaction, storage, scope);
			}
			snapshot_us = static_cast<uint64_t>(
			    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - fold_start)
			        .count());
			// A merge keeps the vertex ids. Vertices that arrived since the last scan are numbered above the
			// key-ordered ones, out of key order; once they are more than the configured fraction, the fold scans the
			// table, which numbers every vertex in key order again.
			bool renumber = false;
			if (snapshot) {
				auto &dictionary = *snapshot->epoch->dictionary;
				auto out_of_order = dictionary.extra_keys.size() + snapshot->extra_keys.size();
				auto renumber_ratio = GetCSRIndexRenumberRatio(context);
				renumber = renumber_ratio > 0 &&
				           static_cast<double>(out_of_order) >
				               renumber_ratio * static_cast<double>(std::max<idx_t>(1, dictionary.count));
			}
			if (snapshot && !renumber) {
				epoch = MergeEpoch(context, *snapshot, transaction.view.visibility_bound, rebuilt);
				merged = true;
			} else if (renumber) {
				identity->fold_renumber_count++;
			}
		}
		if (!epoch) {
			epoch = BuildEpochFromTable(context, transaction, storage, columns, undirected, reverse, &scan_us);
			rebuilt = epoch->csr->forward_partitions.size();
		}
	} catch (const OutOfMemoryException &) {
		// The new epoch does not fit memory_limit next to the retained one (the buffer manager evicted what it
		// could). The explicit fold reports that. An automatic fold is skipped: this reader traverses the current
		// epoch with its overlay, and the index waits for the log to double before the next automatic attempt, so
		// that not every query pays for a table scan whose epoch cannot be allocated.
		if (ratio <= 0) {
			throw;
		}
		auto handle = entry->GetReadHandle<CSRIndex>();
		auto &index = *handle.operator->();
		if (&index == identity) {
			index.PostponeAutomaticFold();
		}
		return false;
	}
	auto fold_us = static_cast<uint64_t>(
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - fold_start).count());
	if (merged && GetCSRIndexMergeFoldVerify(context)) {
		auto scanned = BuildEpochFromTable(context, transaction, storage, columns, undirected, reverse);
		VerifyMergedEpoch(*epoch, *scanned);
	}
	CSRIndexReadScope scope(entry);
	if (&scope.Index() != identity) {
		return false; // rebound while the table was scanned: the epoch belongs to an index that no longer exists
	}
	scope.Index().InstallFoldedEpoch(transaction, storage, std::move(epoch), fold_us, scan_us, merged, rebuilt,
	                                 merged ? snapshot_us : 0, scope);
	return true;
}

string CSRIndex::FoldStats() const {
	return StringUtil::Format("folds=%llu;last_fold_ms=%.1f;last_fold_scan_ms=%.1f;fold_ms=%.1f;merge_folds=%llu;"
	                          "last_fold_rebuilt=%llu;last_fold_partitions=%llu;last_fold_snapshot_ms=%.1f;"
	                          "renumber_folds=%llu",
	                          fold_count.load(), static_cast<double>(fold_last_us.load()) / 1000.0,
	                          static_cast<double>(fold_last_scan_us.load()) / 1000.0,
	                          static_cast<double>(fold_total_us.load()) / 1000.0, fold_merge_count.load(),
	                          fold_last_rebuilt.load(), fold_last_partitions.load(),
	                          static_cast<double>(fold_last_snapshot_us.load()) / 1000.0, fold_renumber_count.load());
}

string CSRIndex::SnapshotStats() const {
	auto ms = [](const std::atomic<uint64_t> &us) {
		return static_cast<double>(us.load()) / 1000.0;
	};
	return StringUtil::Format("snapshots=%llu;cache_hits=%llu;last_snapshot_ms=%.1f;resolve_ms=%.1f;copy_ms=%.1f;"
	                          "visibility_ms=%.1f;hash_ms=%.1f;overlay_ms=%.1f;pack_ms=%.1f;delta=%llu;tombstones=%llu;"
	                          "hit_ms=%.1f;hit_copy_ms=%.1f;hit_visibility_ms=%.1f;hit_hash_ms=%.1f;fast_hits=%llu",
	                          snapshot_count.load(), snapshot_cache_hits.load(), ms(snapshot_last_us),
	                          ms(snapshot_last_resolve_us), ms(snapshot_last_copy_us), ms(snapshot_last_visibility_us),
	                          ms(snapshot_last_hash_us), ms(snapshot_last_overlay_us), ms(snapshot_last_pack_us),
	                          snapshot_last_delta.load(), snapshot_last_tombstones.load(), ms(snapshot_hit_us),
	                          ms(snapshot_hit_copy_us), ms(snapshot_hit_visibility_us), ms(snapshot_hit_hash_us),
	                          snapshot_fast_hits.load());
}

shared_ptr<CSRIndexSnapshot> CSRIndex::Snapshot(ClientContext &context, DuckTransaction &transaction, DataTable &table,
                                                CSRIndexReadScope &scope) const {
	// A scan of the table for an epoch: without the entry's lock (CSRIndexReadScope)
	auto scan_epoch = [&]() {
		auto columns = column_ids;
		auto scan_undirected = undirected;
		auto scan_reverse = reverse;
		scope.Release();
		auto epoch = BuildEpochFromTable(context, transaction, table, columns, scan_undirected, scan_reverse);
		scope.Reacquire();
		return epoch;
	};
	if (transaction.ChangesMade()) {
		// The reader's own uncommitted writes are visible to it alone: build a private epoch from its view of the
		// table (which includes them) and leave the shared epochs, which must only contain committed rows, untouched
		return BuildSnapshot(context, transaction, table, scan_epoch(), 0, 0, false, scope);
	}
	auto bound = transaction.view.visibility_bound;
	auto state = LogStateFor(bound);
	if (!state.have_epochs) {
		// No epoch yet (index created before a restart, or never read): build one at this reader's snapshot
		// Wait for the fold mutex without the entry's lock (see RunFold)
		auto fold_mutex = fold_lock;
		scope.Release();
		lock_guard<mutex> fold_guard(*fold_mutex);
		scope.Reacquire();
		bool still_empty;
		{
			IndexLock l(*this);
			still_empty = epochs.empty();
		}
		if (still_empty) {
			InstallEpochAndCompact(transaction, table, scan_epoch(), scope);
		}
		state = LogStateFor(bound);
	}
	// Automatic folds run in Resolve (RunFold), before the snapshot is taken and outside the entry's read handle
	if (!state.epoch) {
		// Every retained epoch is newer than this reader's snapshot (two folds since it started): the reader builds a
		// private epoch from its own view of the table, as a transaction with uncommitted changes does
		return BuildSnapshot(context, transaction, table, scan_epoch(), 0, 0, false, scope);
	}
	auto snapshot =
	    BuildSnapshot(context, transaction, table, state.epoch, state.delta_count, state.tombstone_count, true, scope);
	while (!snapshot) {
		// The epoch was retired between its choice and the copy of the log: choose again
		state = LogStateFor(bound);
		if (!state.epoch) {
			return BuildSnapshot(context, transaction, table, scan_epoch(), 0, 0, false, scope);
		}
		snapshot = BuildSnapshot(context, transaction, table, state.epoch, state.delta_count, state.tombstone_count,
		                         true, scope);
	}
	return snapshot;
}

CSRIndex::LogState CSRIndex::LogStateFor(VisibilityBound bound) const {
	return WithLoadedState([&](IndexLock &) {
		LogState state;
		state.epoch = EpochForLocked(bound);
		state.have_epochs = !epochs.empty();
		state.delta_count = delta.size();
		state.tombstone_count = tombstones.size();
		state.pending_count = PendingLogLocked();
		return state;
	});
}

idx_t CSRIndex::InMemoryBytes() const {
	return WithLoadedState([&](IndexLock &l) { return GetInMemorySize(l); });
}

idx_t CSRIndex::EpochEdgeCount() const {
	return WithLoadedState([&](IndexLock &) { return epochs.empty() ? 0 : epochs.back()->edge_count; });
}

idx_t CSRIndex::DeltaSize() const {
	return WithLoadedState([&](IndexLock &) { return delta.size(); });
}

idx_t CSRIndex::TombstoneCount() const {
	return WithLoadedState([&](IndexLock &) { return tombstones.size(); });
}

idx_t CSRIndex::EpochCount() const {
	return WithLoadedState([&](IndexLock &) { return epochs.size(); });
}

//----------------------------------------------------------------------------------------------------------------------
// CSRIndexSnapshot
//----------------------------------------------------------------------------------------------------------------------
idx_t CSRIndexSnapshot::Lookup(int64_t key) const {
	auto id = epoch->dictionary->Lookup(key);
	if (id != DConstants::INVALID_INDEX) {
		return id;
	}
	auto entry = extra_key_to_id.find(key);
	return entry == extra_key_to_id.end() ? DConstants::INVALID_INDEX : entry->second;
}

int64_t CSRIndexSnapshot::KeyOf(idx_t id) const {
	if (id < epoch->vertex_count) {
		return epoch->dictionary->KeyOf(id);
	}
	return extra_keys[id - epoch->vertex_count];
}

int64_t CSRIndexSnapshot::KeyOf(idx_t id, CSRIndexDictionary::KeyCursor &cursor) const {
	if (id < epoch->vertex_count) {
		return cursor.KeyOf(id);
	}
	return extra_keys[id - epoch->vertex_count];
}

//----------------------------------------------------------------------------------------------------------------------
// Lookup helpers for the planner and the operator
//----------------------------------------------------------------------------------------------------------------------
optional_ptr<DuckTableEntry> CSRIndex::FindTable(ClientContext &context, const QualifiedName &name) {
	auto entry = Catalog::GetEntry<TableCatalogEntry>(context, name, OnEntryNotFound::RETURN_NULL);
	if (!entry || !entry->IsDuckTable()) {
		return nullptr;
	}
	return &entry->Cast<DuckTableEntry>();
}

optional_ptr<DuckTableEntry> CSRIndex::FindTable(ClientContext &context, const string &table_name) {
	return FindTable(context, QualifiedName::Parse(table_name));
}

optional_ptr<DuckTableEntry> CSRIndex::FindTable(ClientContext &context, const PropertyGraphTable &table) {
	return FindTable(context, QualifiedName(table.catalog_name, table.schema_name, table.table_name));
}

shared_ptr<IndexEntry> CSRIndex::FindIndexEntry(ClientContext &context, DuckTableEntry &table,
                                                const string &index_name) {
	auto &storage = table.GetStorage();
	storage.BindIndexes(context);
	auto entry = storage.GetDataTableInfo()->GetIndexes().FindEntry(Identifier(index_name));
	if (!entry || entry->GetIndexType() != TYPE_NAME || entry->GetBindState() != IndexBindState::BOUND) {
		return nullptr;
	}
	return entry;
}

string CSRIndex::FindForEdgeTable(ClientContext &context, const PropertyGraphTable &edge_table, bool undirected) {
	if (edge_table.source_fk.size() != 1 || edge_table.destination_fk.size() != 1) {
		return string();
	}
	auto table = FindTable(context, edge_table);
	if (!table) {
		return string();
	}
	auto src_name = edge_table.source_fk[0];
	auto dst_name = edge_table.destination_fk[0];
	auto src_logical = table->GetColumnIndex(src_name, true);
	auto dst_logical = table->GetColumnIndex(dst_name, true);
	if (!src_logical.IsValid() || !dst_logical.IsValid()) {
		return string();
	}
	auto src_physical = table->GetColumns().LogicalToPhysical(src_logical).index;
	auto dst_physical = table->GetColumns().LogicalToPhysical(dst_logical).index;

	auto &storage = table->GetStorage();
	storage.BindIndexes(context);
	for (auto entry : storage.GetDataTableInfo()->GetIndexes().IndexEntries()) {
		if (entry->GetIndexType() != TYPE_NAME || entry->GetBindState() != IndexBindState::BOUND) {
			continue;
		}
		auto handle = entry->GetReadHandle<CSRIndex>();
		auto &index_columns = handle->GetColumnIds();
		if (index_columns.size() == 2 && index_columns[0] == src_physical && index_columns[1] == dst_physical &&
		    handle->IsUndirected() == undirected) {
			return handle->GetIndexName().GetIdentifierName();
		}
	}
	return string();
}

shared_ptr<CSRIndexSnapshot> CSRIndex::Resolve(ClientContext &context, const string &catalog, const string &schema,
                                               const string &table_name, const string &index_name) {
	auto table = FindTable(context, QualifiedName(Identifier(catalog), Identifier(schema), Identifier(table_name)));
	if (!table) {
		return nullptr;
	}
	auto index_entry = FindIndexEntry(context, *table, index_name);
	if (!index_entry) {
		return nullptr;
	}
	// Current readers fold when the pending change log has grown past the configured fraction of the epoch
	auto ratio = GetCSRIndexFoldRatio(context);
	if (ratio > 0) {
		RunFold(context, index_entry, *table, ratio);
	}
	CSRIndexReadScope scope(index_entry);
	auto &transaction = DuckTransaction::Get(context, table->catalog);
	return scope.Index().Snapshot(context, transaction, table->GetStorage(), scope);
}

namespace {

constexpr const char *CSR_INDEX_KEY_PREFIX = "csr-index|";
constexpr char CSR_INDEX_KEY_SEPARATOR = '|';
constexpr char CSR_INDEX_KEY_ESCAPE = '\\';
//! Parts of a cache key behind the prefix: catalog, schema, table, index
constexpr idx_t CSR_INDEX_KEY_PARTS = 4;

//! A name as a part of the cache key: a separator or an escape character in the name is escaped, so that the key
//! splits back into its names whatever they contain
string EscapeCacheKeyPart(const string &name) {
	string part;
	for (auto character : name) {
		if (character == CSR_INDEX_KEY_SEPARATOR || character == CSR_INDEX_KEY_ESCAPE) {
			part += CSR_INDEX_KEY_ESCAPE;
		}
		part += character;
	}
	return part;
}

//! The names of a cache key, without the prefix
vector<string> SplitCacheKey(const string &cache_key) {
	vector<string> parts(1);
	for (idx_t i = strlen(CSR_INDEX_KEY_PREFIX); i < cache_key.size(); i++) {
		auto character = cache_key[i];
		if (character == CSR_INDEX_KEY_SEPARATOR) {
			parts.emplace_back();
			continue;
		}
		if (character == CSR_INDEX_KEY_ESCAPE && i + 1 < cache_key.size()) {
			character = cache_key[++i];
		}
		parts.back() += character;
	}
	return parts;
}

} // namespace

string CSRIndex::CacheKey(const PropertyGraphTable &edge_table, const string &index_name) {
	string key = CSR_INDEX_KEY_PREFIX;
	key += EscapeCacheKeyPart(edge_table.catalog_name.GetIdentifierName());
	key += CSR_INDEX_KEY_SEPARATOR;
	key += EscapeCacheKeyPart(edge_table.schema_name.GetIdentifierName());
	key += CSR_INDEX_KEY_SEPARATOR;
	key += EscapeCacheKeyPart(edge_table.table_name.GetIdentifierName());
	key += CSR_INDEX_KEY_SEPARATOR;
	key += EscapeCacheKeyPart(index_name);
	return key;
}

bool CSRIndex::IsCacheKey(const string &cache_key) {
	return StringUtil::StartsWith(cache_key, CSR_INDEX_KEY_PREFIX);
}

shared_ptr<CSRIndexSnapshot> CSRIndex::ResolveCacheKey(ClientContext &context, const string &cache_key) {
	if (!IsCacheKey(cache_key)) {
		return nullptr;
	}
	auto parts = SplitCacheKey(cache_key);
	if (parts.size() != CSR_INDEX_KEY_PARTS) {
		// The key is an argument of the operator's marker function, which SQL can call with any string
		throw InvalidInputException("'%s' does not name a CSR index: expected %scatalog|schema|table|index", cache_key,
		                            CSR_INDEX_KEY_PREFIX);
	}
	return Resolve(context, parts[0], parts[1], parts[2], parts[3]);
}

//----------------------------------------------------------------------------------------------------------------------
// BoundIndex interface
//----------------------------------------------------------------------------------------------------------------------
namespace {

template <class T>
void ReadIntegerKeys(Vector &input, idx_t count, vector<int64_t> &keys, vector<uint8_t> &valid) {
	auto values = input.Values<T>();
	for (idx_t row = 0; row < count; row++) {
		auto entry = values[row];
		valid[row] = entry.IsValid();
		keys[row] = valid[row] ? static_cast<int64_t>(entry.GetValue()) : 0;
	}
}

//! Reads an integer key column as BIGINT without a ClientContext (the index hooks have none)
void ReadKeys(Vector &input, idx_t count, vector<int64_t> &keys, vector<uint8_t> &valid) {
	keys.resize(count);
	valid.resize(count);
	switch (input.GetType().InternalType()) {
	case PhysicalType::INT8:
		return ReadIntegerKeys<int8_t>(input, count, keys, valid);
	case PhysicalType::INT16:
		return ReadIntegerKeys<int16_t>(input, count, keys, valid);
	case PhysicalType::INT32:
		return ReadIntegerKeys<int32_t>(input, count, keys, valid);
	case PhysicalType::INT64:
		return ReadIntegerKeys<int64_t>(input, count, keys, valid);
	case PhysicalType::UINT8:
		return ReadIntegerKeys<uint8_t>(input, count, keys, valid);
	case PhysicalType::UINT16:
		return ReadIntegerKeys<uint16_t>(input, count, keys, valid);
	case PhysicalType::UINT32:
		return ReadIntegerKeys<uint32_t>(input, count, keys, valid);
	default:
		throw NotImplementedException("CSR index keys of type %s are not supported", input.GetType().ToString());
	}
}

} // namespace

row_t CSRIndex::NewestEpochMaxRowLocked() const {
	if (epochs.empty()) {
		return -1;
	}
	auto &epoch = *epochs.back();
	if (max_row_known && max_row_generation == epoch.generation) {
		return max_row;
	}
	auto &partition_row_ids = epoch.partition_row_ids;
	auto &scheduler = TaskScheduler::GetScheduler(db.GetDatabase());
	auto thread_count = std::max<idx_t>(1, scheduler.NumberOfThreads());
	vector<row_t> thread_max(thread_count, -1);
	ParallelFor(scheduler, partition_row_ids.size(), thread_count, [&](idx_t begin, idx_t end, idx_t thread_idx) {
		row_t largest = -1;
		for (idx_t partition_idx = begin; partition_idx < end; partition_idx++) {
			if (!partition_row_ids[partition_idx]) {
				continue;
			}
			auto &rows = *partition_row_ids[partition_idx];
			for (idx_t offset = 0; offset < rows.size(); offset++) {
				largest = std::max<row_t>(largest, rows[offset]);
			}
		}
		thread_max[thread_idx] = std::max(thread_max[thread_idx], largest);
	});
	max_row = -1;
	for (auto value : thread_max) {
		max_row = std::max(max_row, value);
	}
	max_row_generation = epoch.generation;
	max_row_known = true;
	return max_row;
}

bool CSRIndex::EpochHoldsEdge(const CSRIndexEpoch &epoch, idx_t src, idx_t dst, row_t row) {
	auto width = epoch.partition_width;
	if (width == 0) {
		return false;
	}
	auto partition_idx = dst / width;
	if (partition_idx >= epoch.csr->forward_partitions.size() || partition_idx >= epoch.partition_row_ids.size() ||
	    !epoch.partition_row_ids[partition_idx]) {
		return false;
	}
	auto &forward = *epoch.csr->forward_partitions[partition_idx];
	auto row_idx = forward.FindSparseRow(src);
	if (row_idx == std::numeric_limits<idx_t>::max() || row_idx + 1 >= forward.row_offsets.size()) {
		return false;
	}
	auto &rows = *epoch.partition_row_ids[partition_idx];
	for (idx_t o = forward.row_offsets[row_idx]; o < forward.row_offsets[row_idx + 1]; o++) {
		if (rows[o] == row) {
			return true;
		}
	}
	return false;
}

void CSRIndex::CancelTombstonesLocked(row_t row) const {
	if (tombstone_rows_size != tombstones.size() || tombstone_rows_compactions != log_compactions) {
		tombstone_rows.clear();
		for (idx_t i = 0; i < tombstones.size(); i++) {
			if (tombstones[i].group != CSRIndexTombstone::DEAD_GROUP) {
				tombstone_rows[tombstones[i].row].push_back(i);
			}
		}
		tombstone_rows_size = tombstones.size();
		tombstone_rows_compactions = log_compactions;
	}
	auto found = tombstone_rows.find(row);
	if (found == tombstone_rows.end()) {
		return;
	}
	for (auto position : found->second) {
		tombstones[position].group = CSRIndexTombstone::DEAD_GROUP;
	}
	tombstone_rows.erase(found);
}

ErrorData CSRIndex::Append(IndexLock &l, DataChunk &chunk, Vector &row_ids) {
	l.AssertHeld(*this);
	EnsureLoadedLocked(l);
	change_count++;
	NoteChangeLocked();
	// Evaluate the key expressions on the incoming rows, like the ART does
	DataChunk key_chunk;
	key_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
	ExecuteExpressions(chunk, key_chunk);
	auto count = key_chunk.size();
	vector<int64_t> src_keys;
	vector<int64_t> dst_keys;
	vector<uint8_t> src_valid;
	vector<uint8_t> dst_valid;
	ReadKeys(key_chunk.data[0], count, src_keys, src_valid);
	ReadKeys(key_chunk.data[1], count, dst_keys, dst_valid);
	auto row_values = row_ids.Values<row_t>();
	// One call appends the rows of one commit chunk of one transaction: one change group
	auto group = next_change_group++;
	// Resolve the keys once here rather than in every reader's snapshot; unknown keys stay unresolved
	auto dictionary = epochs.empty() ? nullptr : epochs.back()->dictionary.get();
	auto id_generation = epochs.empty() ? NumericLimits<uint32_t>::Maximum() : epochs.back()->generation;
	auto resolve = [&](int64_t key) -> uint32_t {
		if (!dictionary) {
			return NumericLimits<uint32_t>::Maximum();
		}
		auto id = dictionary->Lookup(key);
		return id == DConstants::INVALID_INDEX ? NumericLimits<uint32_t>::Maximum() : NumericCast<uint32_t>(id);
	};
	// A row the newest epoch holds is not a new edge: DuckDB reverts a delete of a commit that failed late by
	// appending the row again (IndexRemovalType::REVERT_MAIN_INDEX). Row ids of committed rows are not reused, so
	// such an append can only be that revert. Logged as an edge, the row would be in the overlay twice, a merge fold
	// would write both into the next epoch, and a later delete of the row would remove one of them. Rows above the
	// epoch's largest row id are new without a look-up.
	auto newest_epoch = epochs.empty() ? nullptr : epochs.back().get();
	auto epoch_max_row = NewestEpochMaxRowLocked();
	for (idx_t row = 0; row < count; row++) {
		if (!src_valid[row] || !dst_valid[row]) {
			continue;
		}
		auto row_id = row_values[row].GetValue();
		auto previous = delta_row_index.find(row_id);
		bool logged = previous != delta_row_index.end();
		// An entry that an epoch accounts for is in the epoch, or the fold that built the epoch saw its row deleted
		// and left it out; a dead entry is in no epoch
		bool accounted_for = logged && delta[previous->second].covered_epoch != NumericLimits<uint32_t>::Maximum() &&
		                     delta[previous->second].group != CSRIndexDeltaEdge::DEAD_GROUP;
		if ((accounted_for || !logged) && newest_epoch && row_id <= epoch_max_row) {
			auto src_id = resolve(src_keys[row]);
			auto dst_id = resolve(dst_keys[row]);
			if (src_id != NumericLimits<uint32_t>::Maximum() && dst_id != NumericLimits<uint32_t>::Maximum() &&
			    EpochHoldsEdge(*newest_epoch, src_id, dst_id, row_id)) {
				// A row of the epoch: the revert of its delete
				if (logged) {
					delta[previous->second].deleted_group = 0;
				}
				CancelTombstonesLocked(row_id);
				continue;
			}
		}
		auto row_group = group;
		if (logged) {
			// The row has an entry that no epoch holds. Either its row id is reused: the previous append was reverted
			// (a commit that failed after the index logged it), the revert reached the index as a delete, and a fold
			// may have accounted for the entry since by leaving the row out. Or this is the revert of a delete of a
			// row that is still only in the log. The old entry must never become visible, which in the first case it
			// would once this row commits and its row id fetches again: mark it dead. The rows of a reverted delete
			// can come from several commits, so each gets a change group of its own and readers decide it by itself.
			delta[previous->second].group = CSRIndexDeltaEdge::DEAD_GROUP;
			row_group = next_change_group++;
		}
		delta_row_index[row_id] = delta.size();
		delta.push_back(CSRIndexDeltaEdge::Appended(src_keys[row], dst_keys[row], row_id, row_group,
		                                            resolve(src_keys[row]), resolve(dst_keys[row]), id_generation));
	}
	AccountChangeLogLocked();
	return ErrorData();
}

void CSRIndex::ResolveDeltaIdsLocked() const {
	if (epochs.empty()) {
		return;
	}
	auto &dictionary = *epochs.back()->dictionary;
	auto generation = epochs.back()->generation;
	for (auto &entry : delta) {
		auto src = dictionary.Lookup(entry.src_key);
		auto dst = dictionary.Lookup(entry.dst_key);
		entry.src_id =
		    src == DConstants::INVALID_INDEX ? NumericLimits<uint32_t>::Maximum() : NumericCast<uint32_t>(src);
		entry.dst_id =
		    dst == DConstants::INVALID_INDEX ? NumericLimits<uint32_t>::Maximum() : NumericCast<uint32_t>(dst);
		entry.id_generation = generation;
	}
}

ErrorData CSRIndex::Insert(IndexLock &l, DataChunk &chunk, Vector &row_ids) {
	return Append(l, chunk, row_ids);
}

idx_t CSRIndex::TryDelete(IndexLock &l, DataChunk &entries, Vector &row_identifiers,
                          optional_ptr<SelectionVector> deleted_sel, optional_ptr<SelectionVector>) {
	l.AssertHeld(*this);
	EnsureLoadedLocked(l);
	change_count++;
	NoteChangeLocked();
	auto count = entries.size();
	auto row_values = row_identifiers.Values<row_t>();
	// The deleted rows' keys, so that a tombstone's epoch position is a lookup rather than a scan
	DataChunk key_chunk;
	key_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
	ExecuteExpressions(entries, key_chunk);
	vector<int64_t> src_keys;
	vector<int64_t> dst_keys;
	vector<uint8_t> src_valid;
	vector<uint8_t> dst_valid;
	ReadKeys(key_chunk.data[0], key_chunk.size(), src_keys, src_valid);
	ReadKeys(key_chunk.data[1], key_chunk.size(), dst_keys, dst_valid);
	bool keys_available = key_chunk.size() == count;
	auto group = next_change_group++;
	for (idx_t row = 0; row < count; row++) {
		auto row_id = row_values[row].GetValue();
		auto delta_entry = delta_row_index.find(row_id);
		bool epoch_row = true;
		if (delta_entry != delta_row_index.end()) {
			// A delta row: readers drop it once they see this deleting commit. When a fold has already pulled the row
			// into a retained epoch, readers on that epoch need a tombstone as well (the entry only stays in the log
			// for the older epoch); the tombstone resolves to no position in epochs without the row
			auto &entry = delta[delta_entry->second];
			entry.deleted_group = group;
			epoch_row = entry.covered_epoch != NumericLimits<uint32_t>::Maximum();
		}
		if (epoch_row) {
			// An epoch row (or one the index never saw); its position is resolved lazily by the readers
			bool has_keys = keys_available && src_valid[row] && dst_valid[row];
			tombstones.push_back({row_id, NumericLimits<uint32_t>::Maximum(), group, has_keys,
			                      has_keys ? src_keys[row] : 0, has_keys ? dst_keys[row] : 0});
		}
		if (deleted_sel) {
			deleted_sel->set_index(row, row);
		}
	}
	AccountChangeLogLocked();
	return count;
}

void CSRIndex::ResetStorage(IndexLock &l) {
	l.AssertHeld(*this);
	ClearStateLocked();
}

void CSRIndex::RebuildDeltaRowIndexLocked() const {
	delta_row_index.clear();
	delta_row_index.reserve(delta.size());
	for (idx_t i = 0; i < delta.size(); i++) {
		delta_row_index[delta[i].row] = i;
	}
}

bool CSRIndex::MergeIndexes(IndexLock &, BoundIndex &) {
	return false;
}

void CSRIndex::Vacuum(IndexLock &) {
}

idx_t CSRIndex::GetInMemorySize(IndexLock &l) const {
	l.AssertHeld(*this);
	if (storage_pending) {
		// Not deserialized yet: the serialized size is the estimate, and DuckDB's accounting must not force the load
		auto byte_count = pending_storage.options.find(STORAGE_OPTION_BYTES);
		return byte_count == pending_storage.options.end() ? 0 : byte_count->second.GetValue<uint64_t>();
	}
	// What is in use, by element counts. The buffer pool accounts for what is allocated: the same arrays for an epoch
	// (each rounded up to 4 KiB by the buffer manager), the capacity of the change log's vectors
	idx_t bytes = delta.size() * sizeof(CSRIndexDeltaEdge) + tombstones.size() * sizeof(CSRIndexTombstone);
	// A merge fold shares the unchanged partitions, their row ids and the dictionary between the retained epochs
	std::unordered_set<const void *> counted;
	bytes += HashMapBytes(delta_row_index);
	for (auto &epoch : epochs) {
		// The directories of the partitions by vertex belong to the epoch (not shared between epochs)
		bytes += epoch->directory_memory.Bytes();
		bytes += (epoch->tombstone_positions.size() + epoch->reverse_tombstone_positions.size() +
		          epoch->mirror_tombstone_positions.size()) *
		         sizeof(idx_t);
		auto &ordered = epoch->dictionary->Ordered();
		if (counted.insert(&ordered).second) {
			bytes += ordered.bitmap.size() * sizeof(uint64_t) + ordered.word_rank.size() * sizeof(uint32_t) +
			         ordered.sorted_keys.size() * sizeof(int64_t);
		}
		if (counted.insert(epoch->dictionary.get()).second) {
			bytes += epoch->dictionary->extra_keys.size() * (2 * sizeof(int64_t) + sizeof(uint32_t));
		}
		for (auto &partition : epoch->csr->forward_partitions) {
			if (counted.insert(partition.get()).second) {
				bytes += PartitionBytes(*partition);
			}
		}
		for (auto &partition : epoch->csr->reverse_partitions) {
			if (counted.insert(partition.get()).second) {
				bytes += PartitionBytes(*partition);
			}
		}
		for (auto &row_ids : epoch->partition_row_ids) {
			if (counted.insert(row_ids.get()).second) {
				bytes += row_ids->size() * sizeof(row_t);
			}
		}
	}
	return bytes;
}

void CSRIndex::Verify(IndexLock &) {
}

string CSRIndex::ToString(IndexLock &l, bool) {
	l.AssertHeld(*this);
	EnsureLoadedLocked(l);
	if (epochs.empty()) {
		return StringUtil::Format("CSR index (no epoch, %llu delta edges, %llu tombstones)", delta.size(),
		                          tombstones.size());
	}
	auto &epoch = *epochs.back();
	return StringUtil::Format(
	    "CSR index: %llu vertices, %llu edges, %llu partitions%s, %llu epochs, %llu delta edges, %llu tombstones",
	    epoch.vertex_count, epoch.edge_count, epoch.csr->forward_partitions.size(), undirected ? ", undirected" : "",
	    epochs.size(), delta.size(), tombstones.size());
}

void CSRIndex::VerifyAllocations(IndexLock &) {
}

string CSRIndex::GetConstraintViolationMessage(VerifyExistenceType, idx_t, DataChunk &) const {
	throw InternalException("A CSR index does not enforce constraints");
}

//----------------------------------------------------------------------------------------------------------------------
// Persistence
//----------------------------------------------------------------------------------------------------------------------
namespace {

struct ByteWriter {
	vector<uint8_t> bytes;

	template <class T>
	void Write(const T &value) {
		auto offset = bytes.size();
		bytes.resize(offset + sizeof(T));
		memcpy(bytes.data() + offset, &value, sizeof(T));
	}
	//! A length-prefixed array of T from a vector or a ManagedArray
	template <class T, class ARRAY>
	void WriteVector(const ARRAY &values) {
		static_assert(std::is_same<typename ARRAY::value_type, T>::value, "the array holds another element type");
		Write<uint64_t>(values.size());
		auto offset = bytes.size();
		bytes.resize(offset + values.size() * sizeof(T));
		if (!values.empty()) {
			memcpy(bytes.data() + offset, values.data(), values.size() * sizeof(T));
		}
	}
};

//! Reads the serialized state from a byte range; several readers may read disjoint parts of one range in parallel
struct ByteReader {
	const uint8_t *bytes;
	idx_t size;
	idx_t position = 0;

	ByteReader(const uint8_t *bytes_p, idx_t size_p) : bytes(bytes_p), size(size_p) {
	}
	template <class T>
	T Read() {
		if (position + sizeof(T) > size) {
			throw SerializationException("Truncated CSR index storage");
		}
		T value;
		memcpy(&value, bytes + position, sizeof(T));
		position += sizeof(T);
		return value;
	}
	//! Advances over a length-prefixed vector of T without reading it
	template <class T>
	void SkipVector() {
		auto count = Read<uint64_t>();
		if (position + count * sizeof(T) > size) {
			throw SerializationException("Truncated CSR index storage");
		}
		position += count * sizeof(T);
	}
	//! A length-prefixed array of T into a vector or a ManagedArray. assign() copies once;
	//! resize() followed by memcpy would write the memory twice
	template <class T, class ARRAY>
	void ReadVector(ARRAY &values) {
		static_assert(std::is_same<typename ARRAY::value_type, T>::value, "the array holds another element type");
		auto count = Read<uint64_t>();
		if (position + count * sizeof(T) > size) {
			throw SerializationException("Truncated CSR index storage");
		}
		auto data = reinterpret_cast<const T *>(bytes + position);
		values.assign(data, data + count);
		position += count * sizeof(T);
	}
};

//! One partition of the stream: start and end vertex, sparse rows, their edge offsets, the edges, and (forward side
//! only) the row ids aligned with the edges. The three functions below must agree on this layout.
void WritePartition(ByteWriter &writer, const LocalCSR &partition, const ManagedArray<row_t> *row_ids) {
	writer.Write<uint64_t>(partition.start_vertex);
	writer.Write<uint64_t>(partition.end_vertex);
	writer.WriteVector<uint32_t>(partition.source_vertices);
	writer.WriteVector<uint32_t>(partition.row_offsets);
	writer.WriteVector<uint16_t>(partition.e);
	if (row_ids) {
		writer.WriteVector<row_t>(*row_ids);
	}
}

//! Advances over a partition written by WritePartition
void SkipPartition(ByteReader &reader, bool with_row_ids) {
	reader.Read<uint64_t>();
	reader.Read<uint64_t>();
	reader.SkipVector<uint32_t>();
	reader.SkipVector<uint32_t>();
	reader.SkipVector<uint16_t>();
	if (with_row_ids) {
		reader.SkipVector<row_t>();
	}
}

//! Reads a partition written by WritePartition as a finalized LocalCSR (sparse rows and bucket index, no vertex
//! array) whose arrays are buffers of `buffer_manager`; the row ids go to `*row_ids`, which the partition then
//! points at
shared_ptr<LocalCSR> ReadPartition(ByteReader &reader, idx_t vertex_count, ManagedArray<row_t> *row_ids,
                                   int32_t rows_per_bucket, BufferManager &buffer_manager) {
	auto start_vertex = reader.Read<uint64_t>();
	auto end_vertex = reader.Read<uint64_t>();
	auto partition = make_shared_ptr<LocalCSR>(start_vertex, end_vertex, vertex_count, false, &buffer_manager);
	reader.ReadVector<uint32_t>(partition->source_vertices);
	reader.ReadVector<uint32_t>(partition->row_offsets);
	reader.ReadVector<uint16_t>(partition->e);
	if (row_ids) {
		reader.ReadVector<row_t>(*row_ids);
		partition->row_ids = row_ids->data();
	}
	partition->expected_sparse_row_count = partition->source_vertices.size();
	partition->v_array_size = 0;
	partition->initialized_e = true;
	partition->sparse_rows_initialized = true;
	partition->BuildRowBuckets(vertex_count, rows_per_bucket);
	return partition;
}

//! Reads `count` partitions: a skip pass over `reader` locates every partition's bytes, then the partitions are
//! deserialized in parallel, each by its own reader over the same bytes. Forward partitions pass `row_ids`, which
//! receives one row-id array per partition; the reverse side passes nullptr. Every array is a buffer of
//! `buffer_manager`; an allocation that does not fit memory_limit throws out of the parallel loop.
void ReadPartitions(TaskScheduler &scheduler, ByteReader &reader, idx_t count, idx_t vertex_count, idx_t thread_count,
                    unsafe_vector<shared_ptr<LocalCSR>> &partitions, vector<ManagedArray<row_t>> *row_ids,
                    int32_t rows_per_bucket, BufferManager &buffer_manager) {
	vector<idx_t> offsets(count);
	for (idx_t partition_idx = 0; partition_idx < count; partition_idx++) {
		offsets[partition_idx] = reader.position;
		SkipPartition(reader, row_ids != nullptr);
	}
	partitions.resize(count);
	if (row_ids) {
		row_ids->clear();
		row_ids->reserve(count);
		for (idx_t partition_idx = 0; partition_idx < count; partition_idx++) {
			row_ids->emplace_back(&buffer_manager);
		}
	}
	ParallelFor(scheduler, count, thread_count, [&](idx_t begin, idx_t end, idx_t) {
		for (idx_t partition_idx = begin; partition_idx < end; partition_idx++) {
			ByteReader partition_reader(reader.bytes, reader.size);
			partition_reader.position = offsets[partition_idx];
			partitions[partition_idx] =
			    ReadPartition(partition_reader, vertex_count, row_ids ? &(*row_ids)[partition_idx] : nullptr,
			                  rows_per_bucket, buffer_manager);
		}
	});
}

} // namespace

vector<uint8_t> CSRIndex::SerializeState() const {
	IndexLock l(*this);
	EnsureLoadedLocked(l);
	ByteWriter writer;
	if (epochs.empty()) {
		return writer.bytes;
	}
	auto &epoch = *epochs.back();
	writer.Write<uint32_t>(STORAGE_FORMAT_VERSION);
	writer.Write<uint8_t>(undirected ? 1 : 0);
	writer.Write<uint64_t>(epoch.vertex_count);
	writer.Write<uint64_t>(epoch.edge_count);
	writer.Write<uint64_t>(epoch.partition_width);

	auto &dictionary = *epoch.dictionary;
	writer.Write<uint8_t>(dictionary.dense ? 1 : 0);
	writer.Write<uint8_t>(dictionary.identity ? 1 : 0);
	writer.Write<int64_t>(dictionary.min_key);
	writer.Write<uint64_t>(dictionary.count);
	writer.WriteVector<uint64_t>(dictionary.Ordered().bitmap);
	writer.WriteVector<uint32_t>(dictionary.Ordered().word_rank);
	writer.WriteVector<int64_t>(dictionary.Ordered().sorted_keys);
	// Version 3: the keys a merge fold carried above the key-ordered ones, id = count + position
	writer.WriteVector<int64_t>(dictionary.extra_keys);

	auto &partitions = epoch.csr->forward_partitions;
	writer.Write<uint64_t>(partitions.size());
	for (idx_t partition_idx = 0; partition_idx < partitions.size(); partition_idx++) {
		WritePartition(writer, *partitions[partition_idx], epoch.partition_row_ids[partition_idx].get());
	}
	// Version 2: the reverse side (edges by source range, no row ids), present when the index stores one
	auto &reverse_partitions = epoch.csr->reverse_partitions;
	writer.Write<uint8_t>(reverse_partitions.empty() ? 0 : 1);
	if (!reverse_partitions.empty()) {
		writer.Write<uint64_t>(reverse_partitions.size());
		for (auto &partition : reverse_partitions) {
			WritePartition(writer, *partition, nullptr);
		}
	}

	// Only the change-log entries the persisted epoch does not account for; the stamps restart from zero on load
	vector<CSRIndexDeltaEdge> pending_delta;
	for (auto &edge : delta) {
		if (edge.covered_epoch > epoch.generation && edge.group != CSRIndexDeltaEdge::DEAD_GROUP) {
			pending_delta.push_back(edge);
		}
	}
	writer.Write<uint64_t>(pending_delta.size());
	for (auto &edge : pending_delta) {
		writer.Write<int64_t>(edge.src_key);
		writer.Write<int64_t>(edge.dst_key);
		writer.Write<int64_t>(edge.row);
	}
	vector<row_t> pending_tombstones;
	for (auto &tombstone : tombstones) {
		if (tombstone.excluded_epoch > epoch.generation && tombstone.group != CSRIndexTombstone::DEAD_GROUP) {
			pending_tombstones.push_back(tombstone.row);
		}
	}
	writer.WriteVector<row_t>(pending_tombstones);
	return writer.bytes;
}

IndexStorageInfo CSRIndex::WriteSegments(const vector<uint8_t> &bytes, optional_ptr<QueryContext> checkpoint_context) {
	IndexStorageInfo info(name);
	if (bytes.empty()) {
		return info;
	}
	auto &block_manager = table_io_manager.GetIndexBlockManager();
	// One segment per block (see SEGMENT_HEADER_RESERVE); the loader takes the size from the allocator info
	auto segment_size = block_manager.GetBlockSize() - SEGMENT_HEADER_RESERVE;
	// The checkpoint's allocator replaces the previous on-disk state (ReleaseStoredBlocksLocked ran before); the WAL's
	// transient buffers live in their own allocator so that a WAL serialization never drops the on-disk blocks
	auto &allocator = checkpoint_context ? storage_allocator : wal_allocator;
	allocator = make_uniq<FixedSizeAllocator>(segment_size, block_manager, MemoryTag::EXTENSION);
	auto &storage_allocator = allocator;
	// A checkpoint writes its buffers to disk as it fills them. A buffer is pinned until it is written, and the epoch
	// is pinned in the same pool: holding every buffer until the end needed the index twice within memory_limit, and
	// DuckDB treats a checkpoint that runs out of memory as fatal. The WAL takes pointers to all buffers at once, so
	// a commit that logs the index (CREATE INDEX) does need the serialized copy next to the epoch.
	unique_ptr<PartialBlockManager> partial_block_manager;
	if (checkpoint_context) {
		partial_block_manager =
		    make_uniq<PartialBlockManager>(*checkpoint_context, block_manager, PartialBlockType::FULL_CHECKPOINT);
	}
	vector<Value> segments;
	idx_t unwritten_segments = 0;
	for (idx_t offset = 0; offset < bytes.size(); offset += segment_size) {
		auto length = std::min<idx_t>(segment_size, bytes.size() - offset);
		auto pointer = storage_allocator->New();
		memcpy(storage_allocator->Get(pointer, true), bytes.data() + offset, length);
		segments.push_back(Value::UBIGINT(PackSegment(pointer)));
		if (partial_block_manager && ++unwritten_segments == CHECKPOINT_FLUSH_SEGMENTS) {
			storage_allocator->SerializeBuffers(*partial_block_manager);
			unwritten_segments = 0;
		}
	}
	if (partial_block_manager) {
		storage_allocator->SerializeBuffers(*partial_block_manager);
		partial_block_manager->FlushPartialBlocks();
	} else {
		info.buffers.push_back(storage_allocator->InitSerializationToWAL());
	}
	info.allocator_infos.push_back(storage_allocator->GetInfo());
	info.options[STORAGE_OPTION_FORMAT] = Value::UBIGINT(STORAGE_FORMAT_VERSION);
	info.options[STORAGE_OPTION_BYTES] = Value::UBIGINT(bytes.size());
	info.options[STORAGE_OPTION_SEGMENTS] = Value::LIST(LogicalType::UBIGINT, std::move(segments));
	return info;
}

void CSRIndex::DeferLoad(const IndexStorageInfo &info) {
	if (!info.IsValid() || info.allocator_infos.empty()) {
		return;
	}
	auto format = info.options.find(STORAGE_OPTION_FORMAT);
	auto byte_count = info.options.find(STORAGE_OPTION_BYTES);
	auto segment_list = info.options.find(STORAGE_OPTION_SEGMENTS);
	if (format == info.options.end() || byte_count == info.options.end() || segment_list == info.options.end()) {
		return;
	}
	if (format->second.GetValue<uint64_t>() != STORAGE_FORMAT_VERSION) {
		// Unknown layout: start empty and rebuild from the table on first use
		return;
	}
	// IndexStorageInfo is not copyable; the fields are (the WAL's transient block handles are shared)
	auto copy = CopyStorageInfo(info);
	// The same info is what SerializeToDisk hands back while nothing changes; WAL-replayed state (transient buffers)
	// is not on disk and must be written at the next checkpoint
	stored_info = CopyStorageInfo(info);
	stored_info_on_disk = !info.allocator_infos[0].transient_block_handles;
	if (stored_info_on_disk) {
		persisted_change_count = change_count;
	}
	pending_storage = std::move(copy);
	storage_pending = true;
}

IndexStorageInfo CSRIndex::CopyStorageInfo(const IndexStorageInfo &info) {
	IndexStorageInfo copy(info.name);
	copy.root = info.root;
	copy.options = info.options;
	copy.allocator_infos = info.allocator_infos;
	copy.buffers = info.buffers;
	copy.root_block_ptr = info.root_block_ptr;
	return copy;
}

void CSRIndex::ReleaseStoredBlocksLocked() const {
	if (storage_allocator) {
		// Written by this process: the allocator's buffers mark their blocks as modified when destroyed
		storage_allocator.reset();
	} else if (stored_info_on_disk && !stored_info.allocator_infos.empty()) {
		// Loaded from disk without an allocator (see LoadFromStorageLocked): release the blocks ourselves
		auto &block_manager = table_io_manager.GetIndexBlockManager();
		for (auto &block_pointer : stored_info.allocator_infos[0].block_pointers) {
			block_manager.MarkBlockAsModified(block_pointer.block_id);
		}
	}
	stored_info = IndexStorageInfo();
	stored_info_on_disk = false;
}

CSRIndex::~CSRIndex() {
	// A dropped index frees its blocks at the next checkpoint, like the ART's allocator does
	ReleaseStoredBlocksLocked();
}

void CSRIndex::EnsureLoadedLocked(IndexLock &l) const {
	if (!storage_pending) {
		return;
	}
	storage_pending = false;
	auto info = std::move(pending_storage);
	pending_storage = IndexStorageInfo();
	try {
		LoadFromStorageLocked(l, info);
	} catch (const OutOfMemoryException &) {
		// The epoch does not fit memory_limit. On-disk state stays pending, so the next use loads it again (after
		// the limit was raised). The transient buffers of a WAL replay were consumed by the failed load: that index
		// stays empty and its first reader builds the epoch from the table.
		bool on_disk = !info.allocator_infos.empty() && !info.allocator_infos[0].transient_block_handles;
		if (on_disk) {
			pending_storage = std::move(info);
			storage_pending = true;
		}
		throw;
	}
}

void CSRIndex::LoadFromStorageLocked(IndexLock &l, const IndexStorageInfo &info) const {
	l.AssertHeld(*this);
	auto byte_count = info.options.find(STORAGE_OPTION_BYTES);
	auto segment_list = info.options.find(STORAGE_OPTION_SEGMENTS);
	auto &block_manager = table_io_manager.GetIndexBlockManager();
	auto &allocator_info = info.allocator_infos[0];
	auto total_bytes = byte_count->second.GetValue<uint64_t>();
	// Uninitialized staging buffer: every byte is written by the segment copy below
	auto bytes_buffer = make_unsafe_uniq_array_uninitialized<uint8_t>(total_bytes);
	auto bytes = bytes_buffer.get();
	vector<uint64_t> packed_segments;
	for (auto &segment : ListValue::GetChildren(segment_list->second)) {
		packed_segments.push_back(segment.GetValue<uint64_t>());
	}
	auto &scheduler = TaskScheduler::GetScheduler(db.GetDatabase());
	auto thread_count = std::max<idx_t>(1, scheduler.NumberOfThreads());
	auto segment_size = allocator_info.segment_size;
	unordered_map<idx_t, idx_t> buffer_positions;
	for (idx_t i = 0; i < allocator_info.buffer_ids.size(); i++) {
		buffer_positions[allocator_info.buffer_ids[i]] = i;
	}
	auto position_of = [&](uint64_t packed) {
		auto position = buffer_positions.find(SegmentBufferId(packed));
		if (position == buffer_positions.end()) {
			throw SerializationException("CSR index storage refers to an unknown buffer");
		}
		return position->second;
	};
	auto segment_range = [&](idx_t segment_idx, idx_t &offset, idx_t &length) {
		offset = segment_idx * segment_size;
		if (offset >= total_bytes) {
			throw SerializationException("CSR index storage has more segments than bytes");
		}
		length = std::min<idx_t>(segment_size, total_bytes - offset);
	};
	if (allocator_info.transient_block_handles) {
		// WAL replay hands over transient buffers (not on disk): read them through a FixedSizeAllocator, whose Init
		// moves the handles out of the shared vector; the buffers are released with it
		FixedSizeAllocator transient(segment_size, block_manager, MemoryTag::EXTENSION);
		transient.Init(allocator_info);
		ParallelFor(scheduler, packed_segments.size(), thread_count, [&](idx_t begin, idx_t end, idx_t) {
			for (idx_t segment_idx = begin; segment_idx < end; segment_idx++) {
				idx_t offset, length;
				segment_range(segment_idx, offset, length);
				memcpy(bytes + offset, transient.Get(UnpackSegment(packed_segments[segment_idx]), false), length);
			}
		});
	} else {
		// On-disk state: each block is pinned, copied and unpinned (bounded memory, in parallel). No FixedSizeBuffer
		// is created for it: a FixedSizeBuffer marks its block as modified when destroyed, which frees the block at
		// the next checkpoint, and this index keeps the blocks: SerializeToDisk hands the same storage info back
		// while nothing changed, instead of rewriting the whole index at every checkpoint
		auto data_offset = FixedSizeSegmentDataOffset(block_manager.GetBlockSize(), segment_size);
		auto &buffer_manager = block_manager.buffer_manager;
		ParallelFor(scheduler, packed_segments.size(), thread_count, [&](idx_t begin, idx_t end, idx_t) {
			for (idx_t segment_idx = begin; segment_idx < end; segment_idx++) {
				auto packed = packed_segments[segment_idx];
				auto i = position_of(packed);
				idx_t offset, length;
				segment_range(segment_idx, offset, length);
				auto &block_pointer = allocator_info.block_pointers[i];
				auto in_buffer = data_offset + UnpackSegment(packed).GetOffset() * segment_size;
				if (in_buffer + length > allocator_info.allocation_sizes[i]) {
					throw SerializationException("CSR index segment exceeds its buffer");
				}
				auto handle = block_manager.RegisterBlock(block_pointer.block_id);
				auto pin = buffer_manager.Pin(handle);
				memcpy(bytes + offset, pin.Ptr() + block_pointer.offset + in_buffer, length);
			}
		});
	}

	ByteReader reader(bytes, total_bytes);
	// DeferLoad only accepts the current version in the options; the stream must agree
	auto stored_version = reader.Read<uint32_t>();
	if (stored_version != STORAGE_FORMAT_VERSION) {
		throw SerializationException("CSR index storage format mismatch");
	}
	auto stored_undirected = reader.Read<uint8_t>() != 0;
	if (stored_undirected != undirected) {
		throw SerializationException("CSR index direction does not match its stored state");
	}
	// The epoch's arrays are buffers of the database's buffer manager, as BuildEpoch allocates them. When one does not
	// fit memory_limit the load throws: the epoch read so far returns its buffers and the index state is untouched
	// (it is assigned at the end)
	auto &epoch_buffers = BufferManager::GetBufferManager(db);
	auto epoch = make_shared_ptr<CSRIndexEpoch>();
	epoch->vertex_count = reader.Read<uint64_t>();
	epoch->edge_count = reader.Read<uint64_t>();
	epoch->partition_width = reader.Read<uint64_t>();

	auto dictionary = make_shared_ptr<CSRIndexDictionary>(&epoch_buffers);
	dictionary->dense = reader.Read<uint8_t>() != 0;
	dictionary->identity = reader.Read<uint8_t>() != 0;
	dictionary->min_key = reader.Read<int64_t>();
	dictionary->count = reader.Read<uint64_t>();
	reader.ReadVector<uint64_t>(dictionary->bitmap);
	reader.ReadVector<uint32_t>(dictionary->word_rank);
	reader.ReadVector<int64_t>(dictionary->sorted_keys);
	reader.ReadVector<int64_t>(dictionary->extra_keys);
	for (idx_t i = 0; i < dictionary->extra_keys.size(); i++) {
		dictionary->extra_ids.emplace(dictionary->extra_keys[i], NumericCast<uint32_t>(dictionary->count + i));
	}
	dictionary->AccountExtraKeys(epoch_buffers);
	epoch->dictionary = std::move(dictionary);

	auto csr = make_shared_ptr<PartitionedCSRIndex>();
	csr->vertex_count = epoch->vertex_count + 2;
	csr->edge_count = epoch->edge_count;
	csr->capabilities = PartitionedCSRCapabilities::FORWARD;
	auto partition_count = reader.Read<uint64_t>();
	int32_t rows_per_bucket = LocalCSR::DEFAULT_ROWS_PER_BUCKET;
	vector<ManagedArray<row_t>> loaded_row_ids;
	ReadPartitions(scheduler, reader, partition_count, epoch->vertex_count, thread_count, csr->forward_partitions,
	               &loaded_row_ids, rows_per_bucket, epoch_buffers);
	// Moving an array keeps its buffer, which the partitions point at
	for (auto &row_ids : loaded_row_ids) {
		epoch->partition_row_ids.push_back(make_shared_ptr<ManagedArray<row_t>>(std::move(row_ids)));
	}
	// The reverse side (edges by source range, no row ids), present when the index stored one
	bool stored_reverse = reader.Read<uint8_t>() != 0;
	if (stored_reverse) {
		auto reverse_count = reader.Read<uint64_t>();
		ReadPartitions(scheduler, reader, reverse_count, epoch->vertex_count, thread_count, csr->reverse_partitions,
		               nullptr, rows_per_bucket, epoch_buffers);
		csr->capabilities |= PartitionedCSRCapabilities::REVERSE;
	}
	epoch->csr = std::move(csr);

	// After a restart every persisted row is committed, so the epoch serves every transaction (default bound)
	auto delta_count = reader.Read<uint64_t>();
	vector<CSRIndexDeltaEdge> loaded_delta;
	for (idx_t i = 0; i < delta_count; i++) {
		auto src = reader.Read<int64_t>();
		auto dst = reader.Read<int64_t>();
		auto row = reader.Read<int64_t>();
		loaded_delta.push_back(CSRIndexDeltaEdge::Loaded(src, dst, row));
	}
	vector<row_t> loaded_tombstones;
	reader.ReadVector<row_t>(loaded_tombstones);
	// The staging buffer is returned to the system here; the blocks' pages went back to jemalloc, which keeps them
	// dirty for its decay period (resident memory the size of the index, for seconds to minutes) unless purged
	bytes_buffer.reset();
	Allocator::FlushAll();

	if (reverse && !stored_reverse) {
		// Stored before the index had a reverse side: the first reader rebuilds the epoch from the table
		ClearStateLocked();
		return;
	}
	BuildEpochDirectories(scheduler, *epoch, epoch_buffers, thread_count);
	epoch->generation = next_generation++;
	epochs.clear();
	epochs.push_back(std::move(epoch));
	// Loaded entries carry no change group (0): readers decide their visibility per row until the next fold
	delta = std::move(loaded_delta);
	RebuildDeltaRowIndexLocked();
	newest_covered_delta = 0;
	newest_excluded_tombstones = 0;
	tombstones.clear();
	for (auto row : loaded_tombstones) {
		tombstones.push_back({row, NumericLimits<uint32_t>::Maximum(), 0});
	}
	cached_snapshot.reset();
	PruneGroupBoundsLocked();
	AccountChangeLogLocked();
}

IndexStorageInfo CSRIndex::SerializeToDisk(QueryContext context, const case_insensitive_map_t<Value> &) {
	// DuckDB serializes every bound index at every checkpoint. While nothing changed since the on-disk state was
	// written or loaded, hand that state back: its blocks are untouched and stay referenced by the new metadata,
	// and a checkpoint does not load and rewrite the index
	uint64_t serialized_changes;
	{
		IndexLock l(*this);
		// The WAL's copy of the serialized state goes here. A commit that logs the index (CREATE INDEX whose commit
		// does not checkpoint, so an index under the WAL's checkpoint threshold) writes it to the WAL from transient
		// buffers that stay pinned while their allocator lives: a second copy of the index in the buffer pool, held
		// until the next such commit or the drop. The checkpoint supersedes the WAL.
		wal_allocator.reset();
		if (stored_info_on_disk && persisted_change_count == change_count) {
			return CopyStorageInfo(stored_info);
		}
		serialized_changes = change_count;
	}
	auto bytes = SerializeState();
	IndexLock l(*this);
	ReleaseStoredBlocksLocked();
	auto info = WriteSegments(bytes, &context);
	stored_info = CopyStorageInfo(info);
	stored_info_on_disk = !info.allocator_infos.empty();
	persisted_change_count = serialized_changes;
	return info;
}

IndexStorageInfo CSRIndex::SerializeToWAL(const case_insensitive_map_t<Value> &) {
	return WriteSegments(SerializeState(), nullptr);
}

//----------------------------------------------------------------------------------------------------------------------
// Registration
//----------------------------------------------------------------------------------------------------------------------
void CorePGQIndex::Register(ExtensionLoader &loader) {
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.GetIndexTypes().RegisterIndexType(CSRIndex::GetCSRIndexType());
}

} // namespace duckdb
