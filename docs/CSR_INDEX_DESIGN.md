# The CSR index

DuckPGQ registers an index type, `CSR`, with DuckDB's extension index API (`CSRIndex`,
`src/core/index/csr_index.cpp`, `src/include/duckpgq/core/index/csr_index.hpp`). An index of this type on an edge
table keeps the adjacency structure that the path-finding operator traverses, so that a path query reads it instead
of building a CSR from the edge table. DuckDB maintains it as it maintains any index: commits reach it through the
index hooks, a checkpoint persists it, `DROP INDEX` and `DROP TABLE` remove it.

A query that reads the index traverses exactly the edges its transaction sees, also while other connections insert
and delete, inside an explicit transaction and after a rollback. The index stores no commit id of a row or of a
change for this. It asks the edge table about row versions, once per query.

## 1. SQL surface

```sql
CREATE INDEX knows_csr ON knows USING CSR (src, dst);                           -- directed
CREATE INDEX knows_csr ON knows USING CSR (src, dst) WITH (undirected = true);  -- both directions of every edge
CREATE INDEX knows_csr ON knows USING CSR (src, dst) WITH (reverse = true);     -- directed, also stored by source
```

The two key columns are the source and the destination key of the edge. `CSRBuildBind` rejects anything but two
plain columns (no expressions) of an integer type that fits a `BIGINT` (`UBIGINT`, `HUGEINT` and `UHUGEINT` are
refused), and the constructor rejects a `UNIQUE` index. A row with a NULL key has no endpoint and is left out. An
index holds at most 2^32 - 1 distinct vertices.

- `undirected`: every edge is stored in both directions. Such an index serves the undirected pattern `-[e]-`; a
  directed index serves `-[e]->`. Neither serves the other.
- `reverse`: the epoch also stores every edge by its source range, without row ids, so that a search can start from
  the destination side on a directed graph (many sources to one destination, or a search from both ends of a pair).
  The option is ignored on an undirected index, whose partitions already hold both directions.

Two settings are public (`src/core/option/duckpgq_option.cpp`):

| Setting | Default | Meaning |
|---|---|---|
| `duckpgq_csr_index_requires_foreign_key` | `true` | section 7 |
| `duckpgq_csr_index_fold_ratio` | `0.001` | section 5; `0` switches automatic folds off |

The other parameters of the index (`csr_index_merge_fold`, `csr_index_renumber_ratio`,
`csr_index_merge_fold_verify`) are internal: fixed at their defaults and overridden only by tests through
`duckpgq_path_finding_debug`.

## 2. What the index holds

```
CSRIndex (BoundIndex)
├── epochs        at most MAX_RETAINED_EPOCHS (2), oldest first
│   └── CSRIndexEpoch   immutable; the edges visible at `bound`, the visibility bound of the transaction that built it
│       ├── dictionary          vertex key -> dense id
│       ├── csr                 forward partitions, and reverse partitions with `reverse = true`
│       ├── partition_row_ids   edge-table row id per edge position of a forward partition
│       ├── forward_directory, reverse_directory   the partitions that hold edges of each vertex
│       └── tombstone positions the epoch positions of deleted rows, filled lazily by readers
├── delta         CSRIndexDeltaEdge: an edge committed after an epoch was built (keys, row id, change group)
├── tombstones    CSRIndexTombstone: a deleted row that may be an edge of a retained epoch (row id, change group)
└── cached_snapshot   the last shared snapshot built
```

**Vertices are keys, edges are row ids.** A vertex is a key value that occurs in an edge; the index never reads the
vertex table. An edge is identified by its row id in the edge table, which is what `edges(p)` returns.

**Dictionary** (`CSRIndexDictionary`). Keys are numbered densely in key order. When the key range is compact
relative to the number of edges the dictionary is a presence bitmap with a rank count per word, so a lookup is a
popcount and the build needs no sort; when every key of the range is a vertex it is the identity `key - min_key`
and stores nothing. Sparse key spaces use a sorted key array with binary search. A dictionary is frozen with its
epoch. A merge fold (section 5) appends new keys above the ordered ones, out of key order, and shares the ordered
part with the epoch it merged from.

**Epoch** (`CSRIndexEpoch`, built by `CSRIndex::BuildEpoch`). The layout is the partitioned CSR of the operator:
vertices are cut into destination ranges of `partition_width` ids (65535 by default, the widest a 16-bit local
destination allows), and a partition holds the edges into its range sorted by source, as sparse rows with a bucket
index over the source ids. The build maps every edge to dense ids and buckets it by destination partition in one
parallel pass, then sorts and packs each partition; no per-vertex array exists during the build. The reverse side
is built the same way from `(dst, src)` and carries no row ids. A directory per side lists, for each vertex, the
partitions that hold edges of it; it is built with every epoch, kept in memory only, and not part of the stored
format. An epoch is never modified, and readers share it through `shared_ptr`.

**Parallel steps.** The index starts no threads. Every parallel step (the scan of the edge table, the dictionary,
the bucketing and packing of an epoch, the directories, the overlay of a snapshot, the resolution of tombstones, a
merge fold, the load from storage) is a `ParallelFor` (`parallel_for.hpp`): its chunks are tasks of DuckDB's task
scheduler, at most `TaskScheduler::NumberOfThreads()` of them, and the calling thread works on them and waits. So
`SET threads` bounds the threads an index step uses, the step shares the worker threads with the queries that run
at the same time, and with `SET threads = 1` it runs inline. A step inside a query schedules its chunks with the
`ClientContext`, so that an interrupted query starts no further chunk; a step without a query (the largest row id
of an epoch, computed during a commit, and the load from storage) takes the scheduler of the database. Those two
run while the index lock is held: their chunks read the epoch or the stored bytes and take no lock of the index,
and the waiting thread runs chunks of its own step only, so worker threads that wait for the index lock cannot
block it. An exception thrown in a chunk leaves `ParallelFor` as it was thrown (an out-of-memory error, an
interrupt), and chunks that had not started are skipped.

**Change log.** `Append` and `TryDelete` are called by DuckDB with the index lock held, when a transaction commits.
One call carries the rows of one commit chunk of one transaction and is one *change group*: all of its rows have
the same visibility.

- `Append` pushes one delta entry per row, with the keys, the row id, the group, and the dense ids of the keys in
  the newest epoch's dictionary where it knows them. `delta_row_index` maps a row id to its delta entry.
- `TryDelete` stamps a delta entry of the row with the deleting group. A row that is, or may be, an edge of a
  retained epoch gets a tombstone with the row id, the group and the edge's keys; its position in an epoch is
  resolved by the first reader that needs it (`ResolveTombstonePositions`: by lookup of the source's row in the
  destination's partition when the tombstone has keys, by a scan of the epoch's row ids otherwise).

Nothing in the log says whether or when the commit succeeded. A commit that fails after the index logged it is
reverted by DuckDB through the opposite hook, and the row ids of a reverted insert are given to the next insert. So
`Append` can be called for a row id the index knows:

- The newest epoch holds the row: the revert of a delete. `Append` cancels the tombstones and logs nothing.
- The row has a log entry that no epoch holds: the revert of a delete of a row that is only in the log, or a reused
  row id, whose entry is the reverted insert (a fold may have accounted for that entry since, by leaving the row
  out). The old entry is marked dead (`DEAD_GROUP`), never visible and dropped by the next compaction, and the row is
  logged again in a change group of its own: one reverted delete can carry rows of several commits, which do not
  have the same visibility.

Each delta entry records the generation of the first epoch that contains its row (`covered_epoch`), each tombstone
the first epoch built without it (`excluded_epoch`). Readers of an epoch skip the entries that epoch accounts for.

## 3. How a reader gets its snapshot

A `CSRIndexSnapshot` is what one query traverses: an epoch plus an overlay private to the snapshot.
`CSRIndex::Resolve` runs an automatic fold if one is due (section 5) and calls `CSRIndex::Snapshot`, which decides
in this order:

1. **The transaction has uncommitted changes** (`DuckTransaction::ChangesMade`). Its own writes are visible to it
   alone and are not in the index. It gets a *private epoch*: `BuildEpochFromTable` scans the edge table as the
   transaction sees it, and the snapshot is that epoch with an empty overlay. Nothing of it is installed or cached.
2. **The index has no epoch** (it was created before a restart and its stored state is missing or of another
   format version). The reader builds the epoch from the table at its own bound and installs it, under the fold
   mutex.
3. **Every retained epoch is newer than the reader** (two folds since its transaction started). It gets a private
   epoch as in case 1. A reader never falls back to the per-query CSR build.
4. **Otherwise** the reader takes the newest epoch whose bound is not after its own and `BuildSnapshot` adds the
   overlay.

`BuildSnapshot` copies the log entries present at that moment under the index lock; an entry appended later belongs
to a commit the reader cannot see. It then decides visibility with `DataTable::CanFetch`, once per change group
rather than per row:

- An insert group is visible when one of its undeleted rows can be fetched.
- A delete applies when the reader sees the insert and the deleting group's commit: given a visible insert, the row
  cannot be fetched exactly when the reader sees the delete.
- Entries loaded from storage have no group and are decided per row, as are the rows of a group that is deleted
  entirely. A row of such a group that the reader cannot fetch leaves open whether the reader sees the delete or
  does not see the insert.

What a reader learns about a group is remembered as a pair of visibility bounds (`GroupBounds`): every reader whose
bound is at least `seen_from` sees the group, none whose bound is at most `unseen_until` does, so only a reader
between the two asks the table.

The overlay consists of

- a **suppression bitmap** per partition over edge positions, for the tombstones that apply (on an undirected index
  also the mirrored edge, with `reverse = true` also the position on the reverse side);
- **delta partitions**, the visible delta edges that the epoch does not contain, packed per destination range in the
  same layout as an epoch partition and aligned with it, each with its own row ids. The operator explores a delta
  partition right after the epoch partition of the same range;
- **extra keys**: a vertex that only delta edges reference gets an id above the epoch's vertex count, and ranges
  above the epoch's get empty partitions so that every range up to the snapshot's vertex count exists. The epoch's
  last partition ends at the epoch's vertex count, inside its range; the rest of that range gets an empty partition
  of its own, while the edges into it are in the delta partition of the range, next to the epoch's last partition.
  That delta partition therefore reaches further than the partition it belongs to. A kernel that splits the
  destination range of a partition between tasks (the lanes, when a batch has more workers than partitions) gives
  the last task the delta partition up to its own end.

The epoch's partitions are not copied or changed. Building the overlay costs work proportional to the log, not to
the graph.

**Snapshot cache.** The index keeps the last shared snapshot. A reader is served it when it has the same epoch, the
same newest visible group and the same per-entry decisions (compared by a hash). When the reader that built it saw
every change in the whole log as committed, a later reader whose bound is not before that reader's is served the
snapshot without copying the log or asking the table, for as long as the log is unchanged (the *fast path*). A
reader has not seen every change as committed when the log holds a row of an entirely deleted group that its epoch
does not account for, so the fast path is off from the delete of such a group until the next fold that accounts for
its rows (section 5). Private snapshots are not cached.

**Locks.** A reader holds the index entry's read handle (`CSRIndexReadScope`) while it touches the index object and
gives it up around every read of the table (row-version checks and scans), because DuckDB's transaction cleanup and
a writer's commit can otherwise wait on each other through that lock. `Reacquire` raises an `InvalidInputException`
when the index was dropped or replaced in between.

## 4. Why the snapshot is the reader's view

Let an epoch be built at bound `b_e` and a reader have bound `b >= b_e`. The epoch holds the rows visible at `b_e`.
Every row committed later reached `Append` and is in the delta; the reader takes those it can fetch. Every epoch row
deleted later reached `TryDelete` and has a tombstone; the reader suppresses those whose delete it sees. An entry
appended after the reader copied the log lengths belongs to a commit the reader cannot see. This rests on DuckDB
calling the hooks for every commit and on `CanFetch` being the visibility test of the table. It does not hold for a
reader older than the epoch, which is why such a reader gets a private epoch.

## 5. Folding

A fold installs a new epoch and drops the log entries no retained epoch needs (`CSRIndex::RunFold`). It keeps the
log that every reader has to apply short.

**Trigger.** `Resolve` attempts an automatic fold before it takes the snapshot, when the *pending* log, the entries
the newest epoch does not account for, exceeds `duckpgq_csr_index_fold_ratio` times the edges of the newest epoch.
`duckpgq_csr_index_fold(table, index)` folds explicitly. There is no other trigger: `Vacuum` does nothing and a
checkpoint does not fold.

**Conditions** (`FoldDue`). The folding transaction must have no uncommitted changes (the automatic fold is skipped,
the explicit one raises an `InvalidInputException`) and its bound must be after the newest epoch's, so that epochs
are installed in visibility order. One fold runs at a time: an automatic fold that finds another one running does
not wait, an explicit fold does.

**Building the epoch.** By default a *merge fold*: the folding transaction takes its own snapshot over the newest
epoch and `MergeEpoch` materialises it. A partition that the overlay neither suppresses in nor adds to is shared
with the old epoch; every other range is merged from the old partition's unsuppressed edges and the overlay's edges.
Vertex ids stay, and new keys are appended to the dictionary out of key order. Once those keys exceed a fraction of
the ordered ones (0.1), or when the newest epoch does not serve the folding transaction, the fold scans the edge
table instead (`BuildEpochFromTable`, a parallel scan), which numbers every vertex in key order again. The epoch is
built without the entry's read handle, so commits and other readers are not held up by it.

**Installing** (`InstallEpochAndCompact`). The folding transaction, which is still live, decides for each log entry
whether the new epoch accounts for it: a delta row it can fetch is in the epoch, a tombstoned row it cannot fetch is
not. The entries are stamped with the new generation. Visibility is not evaluated at the bound of an older epoch,
so the result does not depend on how long DuckDB keeps row versions. A delta row that is in the new epoch but was
deleted by a commit the folding transaction did not see gets a tombstone, so that the delete reaches readers of the
new epoch. The decisions are made without the index lock, so a delete can fail and be reverted between them and
the install: the entry of its row is dead by then and the row has a new one (section 2), and the epoch, which holds
the row, accounts for that one. Then the ids stored in the delta are resolved against the new dictionary and the
snapshot cache is emptied.

A deleted delta row that the folding transaction cannot fetch is accounted for when the transaction sees its
insert, which an undeleted row of the same change group tells. A group whose rows are all deleted has no such row.
Its rows are accounted for when the folding transaction sees the commit of every delete in the log
(`SeesEveryLoggedDeleteLocked`): then it is the delete that hides the row from it and from every later reader. For
this the index remembers one value, the database's last commit id at the newest call of `Append` or `TryDelete`.
DuckDB calls `TryDelete` for a commit, and the hooks that revert a failed commit, after it has assigned the
commit's id and before it publishes the id as the last commit, in one step under the lock that the start and the
commit of every transaction take. So when the last commit has changed since the newest hook call, the commit of
every logged delete has ended, and a transaction that sees the last commit sees all of them. A fold by a
transaction that started before the last commit, or while the newest change is still committing, leaves such a
row in the log for the next fold; until then readers decide it per row and none takes the fast path.

**Retention.** The index keeps `MAX_RETAINED_EPOCHS = 2` epochs: the newest, and the previous one for transactions
that started before the fold. A third fold drops the oldest. Compaction removes a log entry once the oldest retained
epoch accounts for it, so after one fold the log is unchanged and after the next the entries of the first are gone.
A dropped epoch's memory is returned when the last query that reads it ends.

**Memory limit.** When the new epoch does not fit `memory_limit` the explicit fold fails with DuckDB's out-of-memory
error. An automatic fold is skipped, the reader traverses the current epoch with its overlay, and the next automatic
attempt waits until the pending log has doubled.

## 6. Persistence

- **Checkpoint** (`SerializeToDisk`). The newest epoch (dictionary, forward partitions with row ids, reverse
  partitions) and the log entries it does not account for are written as one byte stream into one-block segments of
  a `FixedSizeAllocator`; the segment list, the byte count and the format version travel in the options of the
  `IndexStorageInfo`. Older epochs are not stored: after a restart no transaction predates the checkpoint. While
  nothing changed since the stored state was written or loaded, the same storage info is handed back and no block is
  rewritten; otherwise the whole index is written again.
- **WAL** (`SerializeToWAL`). A `CREATE INDEX` whose commit does not checkpoint logs the same stream. Commits after
  the last checkpoint are replayed through `Append` and `TryDelete`.
- **Restart.** `CSRIndex::Create` only remembers where the stored state is (`DeferLoad`); the index is deserialized
  on its first use (`EnsureLoadedLocked`), because DuckDB binds all indexes of a table together and an eager load
  would read every CSR index of the table for a query that uses one. The loaded epoch serves every transaction. Its
  log entries have no change group and are decided per row until the next fold.
- **Format version.** Only `STORAGE_FORMAT_VERSION` loads. A stored state of another version, or one written
  without a reverse side for an index that now has `reverse = true`, is ignored: the index starts empty and its
  first reader builds the epoch from the table.
- **Drop.** The destructor releases the stored blocks, which DuckDB frees at the next checkpoint.

## 7. The foreign-key requirement

The index holds every row of the edge table, also one whose source or destination has no row in the vertex table.
The CSR that a query builds joins the edges with the vertex table and drops such a row, so the two routes would
give different answers on such data. With `duckpgq_csr_index_requires_foreign_key` (default `true`):

- `CREATE INDEX ... USING CSR` fails with a `BinderException` unless each key column of the edge table has a
  single-column `FOREIGN KEY`. The statement names no vertex table, so this check cannot say which table the keys
  must reference.
- A path query takes the index only when foreign keys hold both ends of the edge table as the property graph
  defines them: source keys to the key of the source vertex table, destination keys to that of the destination
  vertex table (`EdgeEndsHeldByForeignKeys`, `src/include/duckpgq/core/utils/foreign_key.hpp`). Otherwise the query
  builds its CSR.

With the keys DuckDB refuses an edge without its vertex row and the delete of a vertex row that edges reference, so
every edge in the index has both vertices. With the setting off the index is created and used without the keys, and
an edge whose vertex row is missing is then a hop on the index route only.

## 8. How the operator uses an index

The index is read only by the path-finding operator, that is with `duckpgq_path_finding_operator` on.

- **Choice** (`PlanPathFindingOperator`, `src/core/functions/table/match_path_finding_operator.cpp`). For the
  quantified edge the operator takes, `CSRIndex::FindForEdgeTable` looks for a bound CSR index on the edge table
  whose two columns are the edge's source and destination key columns and whose direction is that of the pattern.
  The edge must have single-column keys on both ends, and the foreign-key check of section 7 applies. Without an
  index the operator builds a CSR for the query.
- **Marker.** The translation passes the index as a cache key, `csr-index|<catalog>|<schema>|<table>|<index>`
  (`CSRIndex::CacheKey`), in a marker function without an endpoint input. The optimizer rule plans it as a
  `LogicalPathFindingOperator` on the route `CSR_INDEX`, whose only child is the pair input.
- **Snapshot.** The global sink state of the physical operator calls `CSRIndex::ResolveCacheKey`, so the snapshot is
  taken once per query, at the start of execution.
- **Pairs are keys.** The translation projects the vertex key columns, cast to `BIGINT`, instead of row ids, and the
  operator maps them to dense ids through the snapshot (`TranslatePairKeysInPlace`). A key the snapshot does not
  know makes the pair NULL, which the search treats as unreachable.
- **Traversal.** The operator traverses the epoch's partitions in place, skips suppressed positions and explores the
  delta partition of each range (`TryLoadPartitionedCSR`). A search may run from the destination side when the
  snapshot has a reverse side, stored or, on an undirected index, the forward side itself; path and reach queries
  always search forward.
- **Results.** Vertices of a path or a reach result are keys (`CSRIndexSnapshot::KeyOf`). Edges of a path are
  edge-table row ids, taken from the row ids of the forward partitions; an edge inserted by the reader's own
  transaction appears with its transaction-local row id.

`duckpgq_path_finding_strategy()` reports `csr=index` or `csr=built` for the last path query.

## 9. Inspection functions

Scalar functions in `src/core/functions/scalar/csr_index_functions.cpp`, each taking the table name (optionally
qualified) and the index name as `VARCHAR`. A table or index that does not exist raises a `CatalogException`.

| Function | Returns |
|---|---|
| `duckpgq_csr_index_stats(table, index)` | `epochs=..;delta=..;tombstones=..`: retained epochs and the size of the log |
| `duckpgq_csr_index_size(table, index)` | `edges=..;bytes=..`: edges of the newest epoch, bytes in use by the retained epochs and the log |
| `duckpgq_csr_index_fold(table, index)` | runs an explicit fold; `true` |
| `duckpgq_csr_index_fold_stats(table, index)` | folds since the index was bound, their durations, how many were merge folds, the partitions the last one rebuilt |
| `duckpgq_csr_index_snapshot_stats(table, index)` | snapshots built and served from the cache, and where the last one spent its time |

The counters of the last two are per process and start at zero when the index is bound.

## 10. Memory

What the index holds is in DuckDB's buffer pool under `MemoryTag::EXTENSION`: it counts against `memory_limit` and
shows in `duckdb_memory()`. None of it is evictable or spilled to disk.

| Structure | How | When it does not fit |
|---|---|---|
| epoch: dictionary arrays, partitions of both sides, row ids | one pinned buffer per array (`ManagedArray`) | the build fails with an out-of-memory error |
| epoch: directories, tombstone position lists, the keys a merge fold appended | heap, accounted (`MemoryReservation`) | accounted regardless |
| epoch build: edge lists, buckets, sort and merge arrays, dictionary bitmap | heap, reserved first (`DuckPGQMemoryReservation`) | the build fails with an out-of-memory error |
| change log: `delta`, `tombstones`, `delta_row_index`, the group bounds | heap, accounted | accounted regardless |
| snapshot overlay: delta partitions, suppression bitmaps, extra keys | heap, accounted | accounted regardless |

- The buffers belong to the database's buffer manager, not to the one of a `ClientContext`, because an epoch
  outlives the query that builds it.
- An epoch build is strict. `CREATE INDEX`, the explicit fold, the load after a restart, the build on first use and
  a reader's private epoch fail when the epoch does not fit after the buffer manager evicted what it could, and the
  partly built epoch returns its buffers. A failed load keeps the stored state pending, so the next use tries
  again. The automatic fold is skipped instead (section 5).
- "Accounted" means that `MemoryReservation` first reserves the growth, which evicts other blocks, and when that
  fails adds it to the pool's counter anyway. Growth that cannot fit next to what DuckPGQ has reserved is added
  without evicting anything (`DuckPGQReservedMemory::Account`). A commit or a read query is therefore never failed for the change log
  or the overlay; the pool can exceed the limit by them, and the fold ratio bounds them.
- A merge fold shares unchanged partitions, their row ids and the ordered part of the dictionary between the two
  retained epochs, so they are held once.
- A checkpoint writes the serialized state in runs of 16 blocks, so that its pinned buffers do not hold a second
  copy of the index next to the epoch. An index that is logged to the WAL is written from pinned buffers, a copy of
  the serialized index that stays in the pool until the next checkpoint.
- `SET memory_limit` below the pinned epochs fails.
- The transient memory of an epoch build is reserved with the buffer manager before it is allocated
  (`DuckPGQMemoryReservation`): the edge lists of the scan as they double, the buckets, the sort arrays of a
  partition (per thread, the size of its largest partition), the bitmap or the key buckets of the dictionary build,
  and the merge arrays of a merge fold. A build that does not fit fails with an out-of-memory error and returns
  what it reserved. The keys a merge fold appends to a dictionary (`extra_keys`, `extra_ids`) are accounted like
  the directories.
- Not in the pool: the staging buffer of a load, the byte stream a checkpoint serializes from, the temporaries
  with which one partition is emitted (a few arrays of the partition's vertex count per thread), and the capacity
  a growing `vector` holds beyond its size.
- `duckpgq_csr_index_size` reports what is in use, by element counts, each shared array once. The pool holds what is
  allocated, which is slightly more: each buffer is rounded up by the buffer manager, and the vectors of the change
  log are counted at their capacity.

## 11. Limits

- Keys are single integer columns that fit a `BIGINT`. An edge table with composite keys or keys of another type
  cannot have a CSR index, and its path queries build their CSR.
- The index has no weights. The cheapest-path searches do not use it.
- The operator uses an index only for an edge table whose two ends are the same vertex table.
- A vertex without edges is not in the index.
- A checkpoint after any change rewrites the whole index; there is no incremental persistence.
- A reader whose transaction has uncommitted changes, to any table of the database, and a reader that two folds
  have passed, scan the edge table and build a whole epoch for the query.
- Two epochs are retained. After a fold that scanned the table the index holds the graph twice until the next fold
  or until the last reader of the old epoch ends; a merge fold shares the partitions that did not change.
- The reverse side has no row ids, so a path is always reconstructed from a forward search.
