//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/index/csr_index.hpp
//
// A snapshot-consistent adjacency (CSR) index on an edge table, registered as a
// DuckDB extension index type: CREATE INDEX name ON edges USING CSR (src, dst)
// [WITH (undirected = true)].
//
//===----------------------------------------------------------------------===//

#pragma once

#include <atomic>
#include <mutex>

#include "duckpgq/common.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/parallel_for.hpp"

#include "duckdb/common/constants.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/execution/index/fixed_size_allocator.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/storage/table/index_entry.hpp"

#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace duckdb {

class DataTable;
class DuckTransaction;
class DuckTableEntry;
class IndexEntry;
struct PropertyGraphTable;

//! Vertex keys are mapped to dense ids in key order; the dictionary of an epoch is frozen with it.
//!
//! Compact key spaces (the common case: generated ids, row-number-like keys) use a presence bitmap over
//! [min_key, max_key] with per-word rank counts, so a lookup is a popcount and construction needs no sort. Sparse
//! key spaces fall back to a sorted key array with binary search.
struct CSRIndexDictionary {
	//! With a buffer manager (the dictionary of an index epoch) the arrays are buffers of that manager
	explicit CSRIndexDictionary(optional_ptr<BufferManager> buffer_manager = nullptr)
	    : bitmap(buffer_manager), word_rank(buffer_manager), sorted_keys(buffer_manager) {
	}

	bool dense = false;
	//! Dense and every key in [min_key, min_key + count) is present: id = key - min_key, no bitmap needed
	bool identity = false;
	int64_t min_key = 0;
	//! Dense: bit (key - min_key) is set when the key is a vertex; word_rank[w] = number of set bits before word w
	ManagedArray<uint64_t> bitmap;
	ManagedArray<uint32_t> word_rank;
	//! Sparse: all keys in ascending order, id = position
	ManagedArray<int64_t> sorted_keys;
	//! Keys numbered in key order: ids [0, count)
	idx_t count = 0;
	//! Keys a merge fold carried over from the snapshot it materialised: the vertices that were numbered above the
	//! previous epoch keep those ids, id = count + position, out of key order, until a full fold renumbers
	vector<int64_t> extra_keys;
	std::unordered_map<int64_t, uint32_t> extra_ids;
	//! The bytes of the two in the buffer pool (heap memory: a hash map cannot live in a buffer), set once they are
	//! filled (AccountExtraKeys)
	MemoryReservation extra_memory;
	void AccountExtraKeys(BufferManager &buffers);
	//! Set in a dictionary that a merge fold extended: the key-ordered part (the arrays above) is the one of the
	//! epoch it was merged from, shared and not copied; this dictionary then holds the scalars and the extra keys
	shared_ptr<CSRIndexDictionary> ordered_part;
	const CSRIndexDictionary &Ordered() const {
		return ordered_part ? *ordered_part : *this;
	}

	//! Returns the dense id of a key, or DConstants::INVALID_INDEX when the key is not a vertex of the epoch.
	idx_t Lookup(int64_t key) const;
	//! Lookup among the keys in key order only
	idx_t LookupOrdered(int64_t key) const;
	//! The key of a dense id
	int64_t KeyOf(idx_t id) const;
	idx_t Size() const {
		return count + extra_keys.size();
	}

	//! Keys of ascending ids: walks the dense dictionary's bitmap forward from the last id and re-seeks only when the
	//! ids jump by a word or more, where KeyOf does a binary search over the word ranks and a bit scan per id (the
	//! reach scatter emits a dense result in vertex order)
	struct KeyCursor {
		explicit KeyCursor(const CSRIndexDictionary &dictionary_p)
		    : outer(dictionary_p), dictionary(dictionary_p.Ordered()) {
		}
		int64_t KeyOf(idx_t id);

	private:
		void Seek(idx_t id);
		//! The dictionary asked, and its key-ordered part, whose bitmap the cursor walks
		const CSRIndexDictionary &outer;
		const CSRIndexDictionary &dictionary;
		//! The lowest set bit of `word` (bits of bitmap[word_idx] not yet passed) is the bit of id `next_id`
		idx_t next_id = 0;
		idx_t word_idx = 0;
		uint64_t word = 0;
		bool positioned = false;
	};
};

//! Edges collected by one build thread, keys already cast to BIGINT. The three arrays are counted against
//! memory_limit: Reserve() makes room for a chunk of edges and reserves the capacity it adds with the buffer manager
//! before it is allocated; the reservation goes with the list.
struct CSRIndexEdgeList {
	vector<int64_t> src_keys;
	vector<int64_t> dst_keys;
	vector<row_t> row_ids;
	int64_t min_key = NumericLimits<int64_t>::Maximum();
	int64_t max_key = NumericLimits<int64_t>::Minimum();
	DuckPGQMemoryReservation memory;
	bool memory_bound = false;

	static constexpr idx_t BYTES_PER_EDGE = 2 * sizeof(int64_t) + sizeof(row_t);

	idx_t Size() const {
		return row_ids.size();
	}
	//! Room for `additional` more edges
	void Reserve(ClientContext &context, idx_t additional);
};

//! One immutable adjacency snapshot: the edges visible at `bound`, packed into the partitioned CSR layout the
//! path-finding operator traverses. Readers share epochs through shared_ptr; an epoch is never modified.
//!
//! Memory: the dictionary, the partitions and the row ids are buffers of DuckDB's buffer manager, pinned for the
//! epoch's lifetime (ManagedArray); the tombstone position lists are heap vectors accounted by `position_memory`.
//! Both are returned when the last reference to the epoch goes, which for a retained epoch is the later of the fold
//! that drops it and the end of the last query that reads it.
struct VertexPartitionDirectory;

struct CSRIndexEpoch {
	//! Rows committed before this bound are in the epoch
	VisibilityBound bound;
	//! Position in the index's sequence of epochs; later generations contain every row of earlier ones unless deleted
	uint32_t generation = 0;
	idx_t vertex_count = 0;
	idx_t edge_count = 0;
	//! Destination partition width used for the CSR layout
	idx_t partition_width = 0;
	shared_ptr<CSRIndexDictionary> dictionary;
	//! Forward partitions (both directions when the index is undirected)
	shared_ptr<PartitionedCSRIndex> csr;
	//! Edge-table row id per edge position, per partition, aligned with the partition's edge array. Shared, like
	//! the partitions: an epoch built by a merge fold holds the unchanged partitions of its predecessor
	vector<shared_ptr<ManagedArray<row_t>>> partition_row_ids;
	//! Epoch position (partition << 32 | offset) of each tombstoned row, DConstants::INVALID_INDEX when the row is
	//! not an edge of this epoch; filled lazily by readers, protected by the index lock
	vector<idx_t> tombstone_positions;
	//! The same rows' positions in the reverse partitions (indexes with a stored reverse side), aligned
	vector<idx_t> reverse_tombstone_positions;
	//! Undirected indexes: the position of the mirrored edge (dst -> src, same row id) in the forward partitions,
	//! aligned; INVALID_INDEX when absent. Without it a deleted undirected edge stays traversable in one direction
	vector<idx_t> mirror_tombstone_positions;
	//! The three position lists' bytes in the buffer pool; updated under the index lock when they change
	MemoryReservation position_memory;
	//! The partitions that hold edges of each vertex, for the forward partitions and for the stored reverse ones
	//! (VertexPartitionDirectory): the access path by source over partitions that are laid out by destination.
	//! Part of the epoch: built when the epoch is (CREATE INDEX, a fold, the load of a stored index), in memory only
	//! (the stored format has none), its bytes accounted in the buffer pool. Null when the partitions cannot be
	//! listed.
	shared_ptr<VertexPartitionDirectory> forward_directory;
	shared_ptr<VertexPartitionDirectory> reverse_directory;
	MemoryReservation directory_memory;
};

//! Builds the epoch's directories once its partitions are complete
void BuildEpochDirectories(ParallelScheduler where, CSRIndexEpoch &epoch, BufferManager &buffers, idx_t threads);

//! An edge committed after the epoch was built (keys, since the vertex may be new) and its row id
struct CSRIndexDeltaEdge {
	int64_t src_key = 0;
	int64_t dst_key = 0;
	row_t row = 0;
	//! Generation of the first epoch that contains this row (UINT32_MAX while no retained epoch does); epochs are
	//! built from a superset of their predecessors' committed rows, so every later epoch contains it as well
	uint32_t covered_epoch = NumericLimits<uint32_t>::Maximum();
	//! Change group: one Append call = one commit chunk of one transaction, so every row of a group has the same
	//! visibility and a reader checks one row per group. 0 means "decide per row" (entries loaded from storage). A
	//! row that Append logs a second time (the revert of a failed delete, or a reused row id) is a group of its own:
	//! the rows of one reverted delete can come from several commits.
	uint32_t group = 0;
	//! Change group of the TryDelete call that deleted this delta row, 0 while it is not deleted
	uint32_t deleted_group = 0;
	//! `group` of an entry whose append was reverted and whose row id was reused: never visible, dropped by the
	//! next compaction, never persisted
	static constexpr uint32_t DEAD_GROUP = NumericLimits<uint32_t>::Maximum();
	//! Dense ids of the keys in the dictionary of epoch `id_generation` (UINT32_MAX when unknown to it), resolved
	//! at append time and again at every fold. A fold rebuilds the dictionary in key order, so ids are only valid
	//! for the epoch they were resolved against.
	uint32_t src_id = NumericLimits<uint32_t>::Maximum();
	uint32_t dst_id = NumericLimits<uint32_t>::Maximum();
	uint32_t id_generation = NumericLimits<uint32_t>::Maximum();

	//! An edge logged by Append: not in any epoch yet, in change group `group`, with its ids resolved (or not) against
	//! the dictionary of epoch `id_generation`
	static CSRIndexDeltaEdge Appended(int64_t src_key, int64_t dst_key, row_t row, uint32_t group, uint32_t src_id,
	                                  uint32_t dst_id, uint32_t id_generation) {
		CSRIndexDeltaEdge edge;
		edge.src_key = src_key;
		edge.dst_key = dst_key;
		edge.row = row;
		edge.group = group;
		edge.src_id = src_id;
		edge.dst_id = dst_id;
		edge.id_generation = id_generation;
		return edge;
	}
	//! An edge read from storage: committed before the restart, so no change group (readers decide per row), not
	//! deleted, in no retained epoch; ids are resolved by the next fold
	static CSRIndexDeltaEdge Loaded(int64_t src_key, int64_t dst_key, row_t row) {
		CSRIndexDeltaEdge edge;
		edge.src_key = src_key;
		edge.dst_key = dst_key;
		edge.row = row;
		return edge;
	}
};

//! A deleted row that may still be an edge of a retained epoch
struct CSRIndexTombstone {
	row_t row;
	//! Generation of the first epoch built without this row (UINT32_MAX while every retained epoch has it)
	uint32_t excluded_epoch = NumericLimits<uint32_t>::Maximum();
	//! Change group of the TryDelete call, see CSRIndexDeltaEdge::group; 0 means "decide per row"
	uint32_t group = 0;
	//! `group` of a tombstone whose delete was reverted (a commit that failed after the index logged the delete):
	//! never applied, dropped by the next compaction, never persisted
	static constexpr uint32_t DEAD_GROUP = NumericLimits<uint32_t>::Maximum();
	//! The deleted edge's keys when the delete carried them: its epoch position is then found in the source's row of
	//! the destination's partition, without a scan of all of the epoch's row ids. Entries loaded from storage have no
	//! keys and keep the scan.
	bool has_keys = false;
	int64_t src_key = 0;
	int64_t dst_key = 0;
};

//! What one reader traverses: the shared epoch plus an overlay for the changes visible to its transaction.
//! Epoch partitions are shared and immutable; the overlay is private to the snapshot.
struct CSRIndexSnapshot {
	shared_ptr<CSRIndexEpoch> epoch;
	//! Epoch vertices plus the vertices that only delta edges reference
	idx_t vertex_count = 0;
	idx_t edge_count = 0;
	idx_t partition_width = 0;
	//! The index holds both directions of every edge, so a search may run from the destination side
	bool undirected = false;
	//! One entry per destination range: the epoch partition (an empty one beyond the epoch's ranges)
	unsafe_vector<shared_ptr<LocalCSR>> partitions;
	//! Aligned with partitions: delta edges of that destination range, or null
	unsafe_vector<shared_ptr<LocalCSR>> delta_partitions;
	//! Aligned with partitions: bit set for epoch edge positions this reader must not traverse, or null
	unsafe_vector<shared_ptr<vector<uint64_t>>> suppressed;
	//! The reverse direction (edges by source range), with its own companions and suppression, when the index
	//! stores one (`reverse = true`); an undirected index aliases the forward vectors; empty otherwise
	unsafe_vector<shared_ptr<LocalCSR>> reverse_partitions;
	unsafe_vector<shared_ptr<LocalCSR>> reverse_delta_partitions;
	unsafe_vector<shared_ptr<vector<uint64_t>>> reverse_suppressed;
	//! The epoch's directories for `partitions` and `reverse_partitions` (the same one when the index is undirected)
	shared_ptr<VertexPartitionDirectory> directory;
	shared_ptr<VertexPartitionDirectory> reverse_directory;
	//! Keys of vertices that only appear in delta edges, id = vertex_count_of_epoch + position
	vector<int64_t> extra_keys;
	std::unordered_map<int64_t, uint32_t> extra_key_to_id;
	//! The overlay's bytes in the buffer pool (delta partitions, suppression bitmaps, extra keys): heap memory built
	//! by a read query, accounted without failing it
	MemoryReservation overlay_memory;

	idx_t Lookup(int64_t key) const;
	int64_t KeyOf(idx_t id) const;
	//! KeyOf for ascending ids (CSRIndexDictionary::KeyCursor over the epoch's dictionary)
	int64_t KeyOf(idx_t id, CSRIndexDictionary::KeyCursor &cursor) const;
};

class CSRIndex;

//! A reader's hold on the index: the entry's lock, shared, which keeps the index object in place and commits out.
//! The reader gives the lock up (Release) before it asks the table about row versions or scans it, and takes it
//! again (Reacquire) before it touches the index object. DuckDB's transaction cleanup takes the entry's lock
//! exclusively while it holds a lock of its own that a writer's commit waits for, and that commit holds the table
//! lock a row-version check needs: a reader that waited for the table under the entry's lock closed that cycle (18
//! Nov: the concurrent driver with 16 readers stopped in it, also on the build of the frozen evaluation).
struct CSRIndexReadScope {
	explicit CSRIndexReadScope(shared_ptr<IndexEntry> entry_p);
	const CSRIndex &Index() const {
		return *identity;
	}
	void Release();
	//! Throws when the entry no longer holds the index this scope started on
	void Reacquire();

	shared_ptr<IndexEntry> entry;
	unique_ptr<IndexReadHandle<CSRIndex>> handle;
	const CSRIndex *identity = nullptr;
};

//! The CSR index: one immutable epoch (the edges visible at the bound of the transaction that built it), an
//! append-only delta of edges committed after that bound, and append-only tombstones for epoch edges deleted after
//! it. No commit ids are stored: a reader decides visibility of the delta and the tombstones through the table's
//! row version information, once per query (see docs/CSR_INDEX_DESIGN.md).
//!
//! Memory: everything the index holds in use is in DuckDB's buffer pool under MemoryTag::EXTENSION, so it counts
//! against memory_limit and shows in duckdb_memory(); none of it is evictable. An epoch's arrays are pinned buffers
//! (an epoch that does not fit fails its build with an out-of-memory error); the change log and a snapshot's overlay
//! are heap memory the pool accounts for without failing the commit or the read query (docs/CSR_INDEX_DESIGN.md,
//! section 10).
class CSRIndex : public BoundIndex {
public:
	static constexpr const char *TYPE_NAME = "CSR";
	static constexpr const char *UNDIRECTED_OPTION = "undirected";
	//! `WITH (reverse = true)`: the epoch also stores every edge by its source range, without row ids, so a search
	//! can run from the destination side (many sources to one destination) on a directed graph
	static constexpr const char *REVERSE_OPTION = "reverse";

	CSRIndex(const Identifier &name, IndexConstraintType constraint_type, const vector<column_t> &column_ids,
	         TableIOManager &table_io_manager, const vector<unique_ptr<Expression>> &unbound_expressions,
	         AttachedDatabase &db, const case_insensitive_map_t<Value> &options);

	//! Registration with DuckDB's index type set
	static IndexType GetCSRIndexType();
	static unique_ptr<BoundIndex> Create(CreateIndexInput &input);
	~CSRIndex() override;

	bool IsUndirected() const {
		return undirected;
	}
	bool IsReverse() const {
		return reverse;
	}

	//! Returns what a reader with this transaction may traverse, building the epoch from `table` when the index has
	//! none yet. A reader outlived by two folds gets a private epoch built from its own view of the table.
	//! `scope` holds the entry's lock; it is released around the reads of the table
	shared_ptr<CSRIndexSnapshot> Snapshot(ClientContext &context, DuckTransaction &transaction, DataTable &table,
	                                      CSRIndexReadScope &scope) const;

	//! Installs an epoch built by the CREATE INDEX pipeline
	void InstallEpoch(shared_ptr<CSRIndexEpoch> epoch);

	//! Builds an epoch from the edge lists of the build threads, in parallel
	static shared_ptr<CSRIndexEpoch> BuildEpoch(ClientContext &context, vector<CSRIndexEdgeList> &lists,
	                                            bool undirected, bool reverse, VisibilityBound bound);

	//! Finds a bound CSR index on the edge table of a property graph whose key columns are the edge's source and
	//! destination foreign keys and whose direction matches. Returns the index name, or an empty string.
	static string FindForEdgeTable(ClientContext &context, const PropertyGraphTable &edge_table, bool undirected);

	//! Looks up the index by name on its table and returns the snapshot for the current transaction
	static shared_ptr<CSRIndexSnapshot> Resolve(ClientContext &context, const string &catalog, const string &schema,
	                                            const string &table_name, const string &index_name);

	//! The marker cache key that tells the operator to read this index instead of building a CSR
	static string CacheKey(const PropertyGraphTable &edge_table, const string &index_name);
	static bool IsCacheKey(const string &cache_key);
	static shared_ptr<CSRIndexSnapshot> ResolveCacheKey(ClientContext &context, const string &cache_key);

	//! Sizes of the change log, for tests and the fold policy
	idx_t DeltaSize() const;
	idx_t TombstoneCount() const;
	idx_t EpochCount() const;
	//! Bytes in use by the retained epochs and the change log, by element counts (the fixed-costs table: bytes per
	//! edge). The buffer pool holds what is allocated, which is slightly more (see GetInMemorySize).
	idx_t InMemoryBytes() const;
	//! Edges of the newest retained epoch
	idx_t EpochEdgeCount() const;
	//! 'folds=..;last_fold_ms=..;fold_ms=..': the folds this index ran since it was bound, for the update experiments
	string FoldStats() const;
	//! 'snapshots=..;cache_hits=..;last_snapshot_ms=..;resolve_ms=..;copy_ms=..;visibility_ms=..;hash_ms=..;
	//! overlay_ms=..;pack_ms=..;delta=..;tombstones=..;hit_ms=..;hit_copy_ms=..;hit_visibility_ms=..;hit_hash_ms=..':
	//! the snapshots built and served from the cache since the index was bound, and where the last built one spent
	//! its time: positions of the deleted epoch rows, the copy of the log under the index lock, the row-version
	//! checks, the hash of the decisions (the cache key), the suppression bitmaps and the visible inserted edges, and
	//! packing those edges per destination range. The hit_ fields are the copy, checks and hash of the last snapshot
	//! that was then served from the cache
	string SnapshotStats() const;

	//! Folds the index behind `entry`: a new epoch at the transaction's bound, and the change-log entries no retained
	//! epoch needs are dropped. `ratio` > 0 is the automatic fold from Resolve: it runs only when the pending log is
	//! above ratio x epoch edges and no other fold is running. `ratio` 0 is the explicit fold (duckpgq_csr_index_fold):
	//! it waits for a running fold and requires a transaction without uncommitted changes. The table rebuild runs
	//! without the entry's read handle (see the definition). Returns whether an epoch was installed.
	static bool RunFold(ClientContext &context, const shared_ptr<IndexEntry> &entry, DuckTableEntry &table,
	                    double ratio);

	//! The DuckDB table a name refers to, or nullptr (not found, or not a DuckDB table): by a possibly qualified name
	//! string ('[catalog.][schema.]table'), by its parsed parts, or by the table of a property graph
	static optional_ptr<DuckTableEntry> FindTable(ClientContext &context, const string &table_name);
	static optional_ptr<DuckTableEntry> FindTable(ClientContext &context, const QualifiedName &name);
	static optional_ptr<DuckTableEntry> FindTable(ClientContext &context, const PropertyGraphTable &table);
	//! The bound CSR index named `index_name` on `table`, after binding the table's indexes; nullptr when the table
	//! has no index of that name or it is not a bound CSR index. Callers decide whether that is an error.
	static shared_ptr<IndexEntry> FindIndexEntry(ClientContext &context, DuckTableEntry &table,
	                                             const string &index_name);

public:
	// BoundIndex interface
	ErrorData Append(IndexLock &l, DataChunk &chunk, Vector &row_ids) override;
	ErrorData Insert(IndexLock &l, DataChunk &chunk, Vector &row_ids) override;
	idx_t TryDelete(IndexLock &state, DataChunk &entries, Vector &row_identifiers,
	                optional_ptr<SelectionVector> deleted_sel, optional_ptr<SelectionVector> non_deleted_sel) override;
	void ResetStorage(IndexLock &index_lock) override;
	bool MergeIndexes(IndexLock &state, BoundIndex &other_index) override;
	void Vacuum(IndexLock &l) override;
	idx_t GetInMemorySize(IndexLock &state) const override;
	void Verify(IndexLock &l) override;
	string ToString(IndexLock &l, bool display_ascii) override;
	void VerifyAllocations(IndexLock &l) override;
	string GetConstraintViolationMessage(VerifyExistenceType verify_type, idx_t failed_index,
	                                     DataChunk &input) const override;
	IndexStorageInfo SerializeToDisk(QueryContext context, const case_insensitive_map_t<Value> &options) override;
	IndexStorageInfo SerializeToWAL(const case_insensitive_map_t<Value> &options) override;

private:
	shared_ptr<CSRIndexEpoch> RebuildFromTable(ClientContext &context, DuckTransaction &transaction,
	                                           DataTable &table) const;
	//! The epoch of every row the transaction sees, without touching the index object (RunFold calls it with no
	//! handle on the index entry). The table is scanned in parallel, a row group at a time per thread, as the
	//! index-build pipeline of CREATE INDEX scans it; scan_us receives the scan's duration when given
	static shared_ptr<CSRIndexEpoch> BuildEpochFromTable(ClientContext &context, DuckTransaction &transaction,
	                                                     DataTable &table, const vector<column_t> &column_ids,
	                                                     bool undirected, bool reverse, uint64_t *scan_us = nullptr);
	//! Merge fold (duckpgq_csr_index_merge_fold): the epoch that holds what `snapshot` shows, built without the table.
	//! A partition of the snapshot's epoch that the overlay neither suppresses in nor adds to is shared; every other
	//! destination range is rebuilt by merging the old partition's unsuppressed edges with the overlay's edges of the
	//! range, both sorted by source. The ids of the snapshot stay: the dictionary is the old one plus the snapshot's
	//! extra keys, and the partition width is the old one. Touches no index state. `rebuilt` receives the number of
	//! forward partitions that were not shared. A stored reverse side is merged the same way, without row ids.
	static shared_ptr<CSRIndexEpoch> MergeEpoch(ClientContext &context, const CSRIndexSnapshot &snapshot,
	                                            VisibilityBound bound, idx_t &rebuilt);
	//! Whether RunFold should build an epoch for this transaction (ordering and, for ratio > 0, the pending log)
	bool FoldDue(DuckTransaction &transaction, double ratio) const;
	//! Called when an automatic fold's epoch did not fit memory_limit: the next automatic fold waits until the
	//! pending log is twice what it is now
	void PostponeAutomaticFold() const;
	//! Installs an epoch RunFold built, unless a newer one arrived meanwhile; records the fold time
	void InstallFoldedEpoch(DuckTransaction &transaction, DataTable &table, shared_ptr<CSRIndexEpoch> epoch,
	                        uint64_t fold_us, uint64_t scan_us, bool merged, idx_t rebuilt, uint64_t snapshot_us,
	                        CSRIndexReadScope &scope) const;
	//! The folding transaction's snapshot over the newest epoch, which a merge fold materialises; null when the
	//! newest epoch does not serve the transaction (the fold then scans the table)
	shared_ptr<CSRIndexSnapshot> FoldSnapshot(ClientContext &context, DuckTransaction &transaction, DataTable &table,
	                                          CSRIndexReadScope &scope) const;
	//! Throws unless both epochs hold the same edges (source key, destination key, row id) per direction; the check
	//! of duckpgq_csr_index_merge_fold_verify
	static void VerifyMergedEpoch(const CSRIndexEpoch &merged, const CSRIndexEpoch &scanned);
	//! Stamps the change-log entries that the epoch built by `transaction` accounts for: delta rows it contains and
	//! tombstoned rows it excludes. Uses the live transaction, so it does not depend on how long DuckDB keeps row
	//! versions. Then installs the epoch and drops the entries no retained epoch needs any more.
	void InstallEpochAndCompact(DuckTransaction &transaction, DataTable &table, shared_ptr<CSRIndexEpoch> epoch,
	                            CSRIndexReadScope &scope) const;
	//! Drops change-log entries that every retained epoch already accounts for; the index lock must be held
	void CompactChangeLogLocked() const;
	//! Drops every epoch, the change log with its row index and cached snapshot, and a checkpointed state not loaded
	//! yet (ResetStorage, CREATE INDEX on a fresh index, a stored state the index cannot use); the lock must be held
	void ClearStateLocked() const;
	//! Runs `fn(lock)` with the index lock held and the checkpointed state loaded: the counters the stats functions
	//! read and the per-query copy of the log lengths
	template <class FN>
	auto WithLoadedState(FN &&fn) const -> decltype(fn(std::declval<IndexLock &>())) {
		IndexLock l(*this);
		EnsureLoadedLocked(l);
		return fn(l);
	}
	//! What a reader copies under the lock before building its snapshot: the epoch it may traverse and the lengths
	//! of the change log it considers (entries appended later belong to commits it cannot see)
	struct LogState {
		shared_ptr<CSRIndexEpoch> epoch;
		bool have_epochs = false;
		idx_t delta_count = 0;
		idx_t tombstone_count = 0;
		//! Entries the newest epoch does not account for (what the automatic fold trigger measures)
		idx_t pending_count = 0;
	};
	LogState LogStateFor(VisibilityBound bound) const;
	//! Whether `transaction` sees the commit of every delete in the log, and with it the insert of the deleted row,
	//! which that commit saw. DuckDB calls TryDelete for a commit after it has assigned the commit's id, in the step
	//! that ends by publishing the id as the database's last commit. The step holds the lock that the start and the
	//! commit of every transaction take, so the last commit does not change while it runs, and a commit that fails
	//! reverts its changes within it. (Append may be called before the step, while the commit writes its rows to
	//! the write-ahead log.) So when the last commit is another one than at the newest call of Append or TryDelete,
	//! the commit of every logged delete has ended: the newest call is its own and its step is over, or that of a
	//! later commit, whose calls start after it. A transaction that sees the last commit then sees every delete in
	//! the log that succeeded. False when that cannot be told: the newest change may still be committing, or the
	//! transaction started before the last commit. The caller holds the index lock.
	bool SeesEveryLoggedDeleteLocked(DuckTransaction &transaction) const;
	//! The database's last commit at the newest call of Append or TryDelete, and whether either was called
	mutable transaction_t commit_before_newest_change = 0;
	mutable bool change_logged = false;
	//! Records the above; called by Append and TryDelete
	void NoteChangeLocked() const;
	//! Log entries not accounted for by the newest epoch: the raw log also keeps entries only the retained older
	//! epoch needs, so a trigger on the raw size would fold twice per crossing
	idx_t PendingLogLocked() const;
	//! Resolves the epoch positions of tombstoned rows [known_count, tombstone_count), plus the mirrored position of an
	//! undirected edge and the reverse-side position when the index stores one. A tombstone that carries its keys is
	//! looked up: the destination's partition, the source's sparse row, the row id among that row's edges. Keyless
	//! entries (loaded from storage) are found by one scan over the epoch's row ids.
	void ResolveTombstonePositions(ClientContext &context, CSRIndexEpoch &epoch, idx_t tombstone_count) const;
	//! The newest retained epoch a reader at `bound` may traverse, or nullptr; the index lock must be held
	shared_ptr<CSRIndexEpoch> EpochForLocked(VisibilityBound bound) const;
	//! Builds the reader's snapshot: the epoch plus the overlay of the change log visible to `transaction`. With
	//! `shareable` the snapshot may be served from and stored in the one-entry cache keyed by (epoch generation,
	//! newest visible change group), which identifies the visible set for every reader without own changes.
	shared_ptr<CSRIndexSnapshot> BuildSnapshot(ClientContext &context, DuckTransaction &transaction, DataTable &table,
	                                           const shared_ptr<CSRIndexEpoch> &epoch, idx_t delta_count,
	                                           idx_t tombstone_count, bool shareable, CSRIndexReadScope &scope) const;
	//! Rebuilds delta_row_index from delta; the index lock must be held
	void RebuildDeltaRowIndexLocked() const;
	//! The largest row id of the newest epoch (-1 without one), computed once per epoch; the index lock must be held
	row_t NewestEpochMaxRowLocked() const;
	//! Whether the epoch has the edge src -> dst (dense ids of its dictionary) with this row id
	static bool EpochHoldsEdge(const CSRIndexEpoch &epoch, idx_t src, idx_t dst, row_t row);
	//! Marks the tombstones of this row dead: its delete was reverted; the index lock must be held
	void CancelTombstonesLocked(row_t row) const;
	//! Bytes of the change log on the heap: the capacity of `delta` and `tombstones` and the nodes and buckets of
	//! `delta_row_index`; the index lock must be held
	idx_t ChangeLogBytesLocked() const;
	//! Brings `change_log_memory` in line with ChangeLogBytesLocked after the log grew or was compacted
	void AccountChangeLogLocked() const;
	//! Brings an epoch's `position_memory` in line with its tombstone position lists; the index lock must be held
	void AccountPositionsLocked(CSRIndexEpoch &epoch) const;
	//! Resolves the dense ids of every delta entry against the newest epoch's dictionary; the index lock must be held
	void ResolveDeltaIdsLocked() const;

	//! Persistence: the newest epoch and the part of the change log it does not account for are written as one byte
	//! stream into fixed-size segments; the segment list and sizes travel in the storage info's options.
	//! Version 2 adds the reverse side after the forward partitions. Version 3 adds the dictionary's extra keys (the
	//! keys a merge fold carried above the key-ordered ones) after its sorted keys. Only this version loads: DeferLoad
	//! ignores a stored state of any other version, so the index starts empty and rebuilds its epoch from the table
	//! on first use
	static constexpr idx_t STORAGE_FORMAT_VERSION = 3;
	vector<uint8_t> SerializeState() const;
	IndexStorageInfo WriteSegments(const vector<uint8_t> &bytes, optional_ptr<QueryContext> checkpoint_context);
	//! Remembers where the checkpointed state lives. The index is deserialized on first use (EnsureLoadedLocked):
	//! DuckDB binds every index of a table together, so an eager load would read every CSR index of the table (and
	//! hold it in memory) for a query that reads one of them
	void DeferLoad(const IndexStorageInfo &info);
	void EnsureLoadedLocked(IndexLock &l) const;
	void LoadFromStorageLocked(IndexLock &l, const IndexStorageInfo &info) const;

private:
	bool undirected = false;
	bool reverse = false;
	//! Retained epochs, oldest first; the newest serves current readers, older ones serve transactions that started
	//! before a fold. Readers take the index lock only to copy an epoch pointer and the change-log lengths.
	static constexpr idx_t MAX_RETAINED_EPOCHS = 2;
	mutable vector<shared_ptr<CSRIndexEpoch>> epochs;
	mutable uint32_t next_generation = 0;
	mutable vector<CSRIndexDeltaEdge> delta;
	mutable vector<CSRIndexTombstone> tombstones;
	//! Entries of `delta` / `tombstones` the newest epoch accounts for (recomputed by each fold; appends add
	//! unaccounted entries, so the pending log is the sizes minus these)
	mutable idx_t newest_covered_delta = 0;
	mutable idx_t newest_excluded_tombstones = 0;
	//! NewestEpochMaxRowLocked: the generation the value was computed for
	mutable bool max_row_known = false;
	mutable uint32_t max_row_generation = 0;
	mutable row_t max_row = -1;
	//! CancelTombstonesLocked: the live tombstones by row, built when a delete is reverted and valid while the
	//! tombstone list has this size and compaction count
	mutable unordered_map<row_t, vector<idx_t>> tombstone_rows;
	mutable idx_t tombstone_rows_size = DConstants::INVALID_INDEX;
	mutable uint64_t tombstone_rows_compactions = 0;
	//! Pending log size below which no automatic fold runs: 0, or set by PostponeAutomaticFold until a fold installs
	mutable idx_t fold_retry_pending = 0;
	//! Next change group id handed to an Append or TryDelete call (commits are serialized, so ids follow commit order)
	mutable uint32_t next_change_group = 1;
	//! What earlier readers learned about a change group's commit, as visibility bounds (commits are ordered and a
	//! reader sees the commits before its bound): every reader whose bound is at least `seen_from` sees the group,
	//! no reader whose bound is at most `unseen_until` does. A reader between the two asks the table and records
	//! its answer. A group no reader has decided has the initial values; the group of a failed commit never gets a
	//! `seen_from`.
	struct GroupBounds {
		VisibilityBound seen_from;
		VisibilityBound unseen_until;
		bool seen = false;
		bool unseen = false;
	};
	//! a is not later than b
	static bool BoundAtMost(VisibilityBound a, VisibilityBound b) {
		return VisibilityBound::Min(a, b) == a;
	}
	//! Bounds of the groups from `group_bounds_base` on, indexed by group id minus the base; shorter than the
	//! group sequence while the newest groups are undecided. Compaction drops the groups that left the log.
	mutable vector<GroupBounds> group_bounds;
	mutable uint32_t group_bounds_base = 1;
	//! Drop the remembered bounds of groups that no log entry refers to any more
	void PruneGroupBoundsLocked() const;
	//! Position in `delta` of every delta row, so TryDelete can stamp the row's deleted_group without a scan
	mutable unordered_map<row_t, idx_t> delta_row_index;
	//! The change log's bytes in the buffer pool (`delta`, `tombstones`, `delta_row_index`): heap memory that grows
	//! with every commit, accounted without failing the commit
	mutable MemoryReservation change_log_memory;
	//! The last shared snapshot built, served to readers that see the same change groups of the same epoch
	mutable shared_ptr<CSRIndexSnapshot> cached_snapshot;
	mutable uint32_t cached_snapshot_generation = 0;
	mutable uint32_t cached_snapshot_group = 0;
	//! Hash of the per-entry visibility decisions of the cached snapshot's reader
	mutable uint64_t cached_snapshot_visibility = 0;
	//! The fast path of the cache. `cached_snapshot_complete`: the reader that
	//! built the cached snapshot had the whole log in front of it, as it was at `cached_snapshot_change_count`, and
	//! saw every change in it as committed (every insert visible or dead, every delete applied). A reader whose bound
	//! is not before `cached_snapshot_bound` sees those commits too, and while the log has not changed there is
	//! nothing else to see, so it is served the cached snapshot without the copy of the log and the row-version
	//! checks.
	mutable bool cached_snapshot_complete = false;
	mutable uint64_t cached_snapshot_change_count = 0;
	mutable VisibilityBound cached_snapshot_bound;
	mutable std::atomic<uint64_t> snapshot_fast_hits {0};
	//! One fold at a time; shared so that RunFold can hold it while no handle on the entry keeps the index alive
	mutable shared_ptr<mutex> fold_lock = make_shared_ptr<mutex>();
	//! Segments written by this process's last checkpoint, kept until a rewrite or the drop releases their blocks
	//! (a FixedSizeBuffer marks its block as modified when destroyed); the WAL's transient buffers live apart and
	//! are released by the next checkpoint (they are pinned: a second copy of a logged index in memory)
	mutable unique_ptr<FixedSizeAllocator> storage_allocator;
	mutable unique_ptr<FixedSizeAllocator> wal_allocator;
	//! The on-disk state (written by this process or loaded at bind) and whether the in-memory state still matches
	//! it: SerializeToDisk hands `stored_info` back while persisted_change_count == change_count. The loader reads
	//! these blocks without marking them, so they stay referenced until ReleaseStoredBlocksLocked
	mutable IndexStorageInfo stored_info;
	mutable bool stored_info_on_disk = false;
	mutable uint64_t change_count = 1;
	//! Counts the compactions of the change log (and resets of the state): a reader that resolves tombstone positions
	//! in two steps compares it to see that the tombstone list is still the one it started on
	mutable uint64_t log_compactions = 0;
	mutable uint64_t persisted_change_count = 0;
	static IndexStorageInfo CopyStorageInfo(const IndexStorageInfo &info);
	void ReleaseStoredBlocksLocked() const;
	//! Checkpointed state not deserialized yet (see DeferLoad)
	mutable IndexStorageInfo pending_storage;
	mutable bool storage_pending = false;
	//! From this many pending tombstones on, their epoch positions are resolved on all threads
	static constexpr idx_t PARALLEL_TOMBSTONE_THRESHOLD = 4096;
	//! Folds that scanned the table because too many vertices were numbered out of key order
	mutable std::atomic<uint64_t> fold_renumber_count {0};
	//! Snapshot timing (see SnapshotStats)
	mutable std::atomic<uint64_t> snapshot_count {0};
	mutable std::atomic<uint64_t> snapshot_cache_hits {0};
	mutable std::atomic<uint64_t> snapshot_last_us {0};
	mutable std::atomic<uint64_t> snapshot_last_resolve_us {0};
	mutable std::atomic<uint64_t> snapshot_last_visibility_us {0};
	mutable std::atomic<uint64_t> snapshot_last_copy_us {0};
	mutable std::atomic<uint64_t> snapshot_last_hash_us {0};
	//! The same phases of the last snapshot that was served from the cache: what a query pays to find out that
	//! the cached snapshot is its own
	mutable std::atomic<uint64_t> snapshot_hit_us {0};
	mutable std::atomic<uint64_t> snapshot_hit_copy_us {0};
	mutable std::atomic<uint64_t> snapshot_hit_visibility_us {0};
	mutable std::atomic<uint64_t> snapshot_hit_hash_us {0};
	mutable std::atomic<uint64_t> snapshot_last_overlay_us {0};
	mutable std::atomic<uint64_t> snapshot_last_pack_us {0};
	mutable std::atomic<uint64_t> snapshot_last_delta {0};
	mutable std::atomic<uint64_t> snapshot_last_tombstones {0};
	//! Fold timing (see FoldStats)
	mutable std::atomic<uint64_t> fold_count {0};
	mutable std::atomic<uint64_t> fold_total_us {0};
	mutable std::atomic<uint64_t> fold_last_us {0};
	//! Table scan (edge collection) part of the last fold
	mutable std::atomic<uint64_t> fold_last_scan_us {0};
	//! Merge folds among fold_count, and the partitions the last fold rebuilt out of how many (a full fold: all)
	mutable std::atomic<uint64_t> fold_merge_count {0};
	mutable std::atomic<uint64_t> fold_last_rebuilt {0};
	mutable std::atomic<uint64_t> fold_last_partitions {0};
	//! The part of the last merge fold spent on the folding transaction's snapshot (0 for a fold that scanned)
	mutable std::atomic<uint64_t> fold_last_snapshot_us {0};
};

//! Registration entry point called from the core module
struct CorePGQIndex {
	static void Register(ExtensionLoader &loader);
};

} // namespace duckdb
