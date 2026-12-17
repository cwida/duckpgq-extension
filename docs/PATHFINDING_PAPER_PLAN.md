# Path-finding operator + MVCC-consistent CSR index: paper plan

Status date: 19 October 2026, end of day 1. Branch: `pathfindingoperator-forward-port` (merged with main at
`ea98090f`; head `55429a47`; 91/91 SQL test files pass locally). CI last ran on `7c5db25a` (Linux and macOS build,
Windows MSVC fails on `__builtin_ctz`); nothing after that has been built on Linux yet.

## 1. Target and thesis

**Target venue: PVLDB Vol. 20 / VLDB 2027, 1 February 2027 round (decided 20 Oct; abstract 25 January).** The SIGMOD notes below stay as the fallback if the February round slips.
- PVLDB Vol. 20 / VLDB 2027: rolling deadlines, abstract on the 25th of the month before, paper on the 1st of
  every month until **1 March 2027**; notification by the 15th of the following month; one revision round with
  up to 2.5 months; 12 pages + references; single-blind (names on the paper); code/data in a public archival
  repository required. Realistic rounds: **1 January**, **1 February**, **1 March 2027**. Recommended: aim for
  1 February, treat 1 January as the internal "complete draft with final numbers" milestone, keep 1 March as
  fallback.
- SIGMOD 2028 research track, Round 1 (assumed abstract ~10 January, paper ~17 January 2027; confirm when the
  CFP appears). SIGMOD 2027 Round 4 closed on 17 October 2026. Double-blind, no revision round.

**Thesis.** A loadable extension can give a relational engine graph-native path finding, including an
adjacency (CSR) index that stays transactionally consistent, without forking the engine.

**Contributions.**
1. A batched multi-source BFS path-finding operator that builds a partitioned CSR inside the query
   pipeline from a relational pair input, with statistics-driven orientation and source grouping.
2. An MVCC-consistent CSR index implemented through DuckDB's extension index API: immutable epochs plus an
   append-only delta and tombstones that carry only row ids; a reader resolves them once per query through the
   table's own row versions (`CanFetch`), so it traverses exactly the edges visible at its snapshot. No commit
   timestamps are stored; fold compaction uses epoch generations stamped by the live folding transaction.
3. A cost model for choosing between build-per-query, index traversal, and relational joins, and the
   engine hooks a DBMS must expose for (1) and (2) to live in an extension.
4. Evaluation on LDBC SNB, Graphalytics and graph500 against Kuzu and Neo4j, read-only and under updates,
   including end-to-end SQL/PGQ queries.

## 2. Current state (19 Oct, end of day)

Operator (opt-in via `experimental_path_finding_operator`): sink/source `PhysicalPathFinding`, radix-partitioned
CSR built per query with the sort-and-emit scheme (`csr_build.hpp`, ~0.03-0.06 s for 8M edges), 512-lane MS-BFS
with buffer-managed working sets reused per worker group (grouped scheduling is the default), forward/reverse
orientation, source grouping, pair dedupe. Returns path **lengths** only. Decisions per query are exposed by
`duckpgq_path_finding_strategy()`. Pipeline completion gates on every batch; the worker barrier is abortable.

Planner: the optimizer rule replaces every `iterativelengthoperator` marker in the plan (comma joins, subqueries,
set operations); reverse search falls back to forward when no reverse CSR exists; edges with NULL keys are
tolerated; `path_length(p)` may appear more than once.

Index (`src/core/index/`): `CREATE INDEX ... USING CSR (src, dst) [WITH (undirected = true)]`. Dictionary of
vertex keys (bitmap/identity when compact, sorted otherwise); immutable epochs in the operator's partitioned
layout with the edge row id per position; append-only delta (keys + row id) and tombstones (row ids); per-reader
snapshot = epoch + overlay decided by `CanFetch`; companion delta partitions and suppression bitmaps in the kernel;
private snapshots for writing transactions; fold with two retained epochs and generation-stamped compaction
(`duckpgq_csr_index_fold`, `duckpgq_csr_index_fold_ratio`, `duckpgq_csr_index_stats`); checkpoint + WAL
persistence and reload on bind. MATCH uses a matching index automatically (pairs become keys). Build: 0.10 s for
8M edges; bind from disk 0.03 s; overlay cost unmeasurable up to 50% delta.

Removed 20 Oct (W14): the prototype `__duckpgq_csr_*` tables, triggers, eager build and the per-connection
partitioned CSR cache. Still in the tree: ~7K lines of benchmark and plotting `scripts/` (W21 decides what ships).

Benchmark harness `scripts/pathfinding_benchmark.py`: systems duckpgq/kuzu/neo4j; LDBC SNB SF1-SF100, Graphalytics
S/M/L, graph500-22..26; patterns point_to_point, sssp, all_pairs, graphalytics_bfs. Results so far live on EC2
only. Cold-start comparison scripts for Kuzu/Ladybug in `docs/experiments/cold_start/`. No paper draft in repo.

Key measurements so far are in `docs/CSR_INDEX_DESIGN.md` (sections 5.1, 5.5, 5.6, 8).

## 3. Gaps

### A. Measurement validity and robustness (block any final number)
| # | Gap | Evidence | Fix |
|---|-----|----------|-----|
| A1 (fixed W1) | Per-batch `event.InsertEvent` detaches all but the first batch from pipeline completion; a query can finish before later batches end, under-reporting time and risking torn results | `physical_path_finding_operator.cpp:791,842`; `duckdb/src/parallel/event.cpp:70` moves `parents` | One completion event; `AddDependency` on each batch event |
| A2 (fixed W2) | Blocking `Barrier` hangs on task error, interrupt, `max_execution_time`, `external_threads>1`, concurrent path queries | `duckpgq_barrier.cpp:55-77`, all task files | Abortable barrier with error/interrupt checks, or event-per-phase scheduling |
| A3 (fixed W3, regular kernel) | BFS state for every batch allocated up front, unaccounted (~200 B/vertex/batch; 600 B bidirectional) | `SchedulePathFindingBatches`, `bfs_state.cpp:42-56` | Done for regular MS-BFS: `BFSWorkingSet` from the buffer manager, one per worker group (grouped execution is now the default). Remaining: source-grouped states, CSR arrays |
| A4 (fixed W4) | Strategy choice must be recorded per run (HLL estimates are deterministic for the same pair multiset, so the choice itself is reproducible) | `PathFindingPairStats` | Log orientation/grouping/dedupe decisions per query (profiler or benchmark CSV) |
| A5 (fixed for the default kernel) | Benchmark CSV timing hooks sample clocks in hot paths even when disabled | `duckpgq_barrier.cpp:58-75`, push/pull, bidirectional | Barrier timing removed (W2); default kernel gated. Push/pull and bidirectional variants still sample unconditionally (experimental, not used in sweeps) |

### B. Operator functionality
| # | Gap | Fix |
|---|-----|-----|
| B1 (W7 step 1 done) | No path reconstruction (`shortestpathoperator` throws; task file commented out) | Parent tracking in the per-source kernel; index route done, build route open |
| B2 (fixed W5/W6) | Optimizer rule misses markers (comma join, nested subquery, 3x UNION) -> runtime NotImplemented | Rewrite all markers, drop early `return false`, pre-optimize only |
| B3 (fixed W5/W6) | Reverse orientation chosen when no reverse CSR exists -> NotImplemented at default settings | Fall back to forward; update test asserting the error |
| B4 (fixed W5/W6) | Edge rows with NULL keys / dangling FKs fail every operator query (count mismatch) | Count edges through the same join that produces endpoints |
| B5 (alias fixed; left edges open) | `path_length(p)` twice -> NULL for first; `<-[e]-` unsupported | REPLACE every alias; add left edges (swap src/dst) |
| B6 (fixed W5/W6) | Pair ids outside `[0, V)` index BFS arrays unchecked (OOB write) | Bounds check -> NULL |
| B7 (fixed W14: cache removed) | Stale in-memory cache after count-preserving UPDATE/DELETE+INSERT | Superseded by the index (C) |

### C. Index (replace prototype persistence)
Current prototype must not be the paper's index: four tables created without opt-in, triggers hard-code
catalog name and `duckpgq_mark_csr_invalid` (DML breaks after file rename/ATTACH alias or without the
extension), RENAME blocked, DROP PROPERTY GRAPH impossible once a trigger is missing, "Conflict on
update" for concurrent writers, stale after DROP TABLE+CREATE and EXPORT/IMPORT, eager build runs outside
the caller's transaction.

Needed: a `CREATE INDEX ... USING CSR` extension index type (`IndexType` + `BoundIndex`), built on
DuckDB's commit-time `Append`/`Delete`, checkpoint `SerializeToDisk`, WAL replay via table replay, and the
2.0 checkpoint delta hooks (`SupportsDeltaIndexes`, `MergeCheckpointDelta`). DuckDB indexes are not
snapshot-consistent (ART relies on `DataTable::Fetch` version checks per row id); the CSR must version
itself:
- C1 (done) Design: epoch CSR (immutable, packed) + append-only delta (keys + row id) + tombstones (row ids);
  reader picks the newest retained epoch with bound <= its own and resolves delta/tombstones through `CanFetch`;
  fold builds a new epoch and compacts by epoch generation. Dictionary keyed on the edge table (no dependence on
  vertex rowids). See `docs/CSR_INDEX_DESIGN.md`.
- C2 (done, needs review) Correctness argument in the design doc section 6, plus the generation-stamping
  argument in 5.5 (no visibility evaluated at past bounds).
- C3 (partly) Operator reads the index snapshot whenever a matching index exists; the cost-based choice (C4)
  is open.
- C4 Cost model: pair count, distinct src/dst, V, E, delta size, update rate -> build / index / joins.
- C5 Remove prototype: `InitializePartitionedCSRPersistence`, registry tables, triggers,
  `duckpgq_mark_csr_invalid`, eager build; keep `csr_*.test` ideas as index tests.

### D. Evaluation
| # | Gap | Action |
|---|-----|--------|
| D1 | Neo4j Community caps GDS concurrency at 4 | Enterprise trial, or state the cap in the first figure and report 4-thread parity runs |
| D2 | Only read-only workloads | LDBC SNB insert streams (ldbc-data-gen) as update workload; mixed read/write sweeps; delta-size vs traversal cost; vacuum cost |
| D3 | Kernels only | End-to-end SQL/PGQ: LDBC Interactive 13, 14; BI 19, 20 (filters + joins + path op) |
| D4 | Baselines beatable by construction (recursive CTE strawman) | Keep as context; add rebuild-per-query vs index comparison; optional Teseo/Sortledton or GraphBLAS upper bound |
| D5 | Microbenchmarks are one-off runs with dates in filenames | Systematic sweeps: orientation ratio, source grouping, dedupe, grouped batches, CSR build variants, threads 1..32 |
| D6 | Variance/repeats | 3+ repeats, medians with error bars, cold vs warm separated, chosen strategy logged (A4) |
| D7 | Results only on EC2 | Archive raw CSVs in a results repo; tag the commit per sweep; pin DuckDB SHA, Kuzu, Neo4j 2026.06.0, instance type |

### E. Writing and artifact
- No draft. Need outline (section 8), related work pass (Then et al. MS-BFS; Grail; GRainDB; Umbra graph
  work; Kuzu; Neo4j GDS; LiveGraph/Teseo/Sortledton/Aspen for versioned graphs; DuckPGQ CIDR 2023;
  Ren MSc thesis as prototype origin).
- Artifact repo with scripts, result CSVs, and a run README (VLDB requires a public archival repository;
  SIGMOD would need it anonymised).

## 4. Work items

Effort in person-days (pd). P1 = must for Round 1, P2 = strongly desired, P3 = if time.

| ID | Item | Area | Effort | Prio | Depends on | Status |
|----|------|------|--------|------|-----------|--------|
| W1 | Fix event dependencies (A1) | op | 1 | P1 | — | done 19 Oct, `1729367a` |
| W2 | Abortable barrier + interrupt/error checks (A2) | op | 3 | P1 | — | done 19 Oct, `28a3ee99`; co-scheduling assumption removed 22 Oct: kernels are event chains, no barriers (`864991a1`, `33fd5588`) |
| W3 | Per-running-batch BFS allocation, allocator accounting (A3) | op | 3 | P1 | W1 | done 19 Oct, `e08b95f5`; regular MS-BFS only: source-grouped mode still allocates ~11 B/vertex per distinct source up front, bidirectional/push-pull keep their own arrays, CSR memory itself is still unaccounted |
| W4 | Deterministic strategy choice + logging (A4), gate timing hooks (A5) | op | 1 | P1 | — | done 19 Oct, `879ae6c0`: `duckpgq_path_finding_strategy()` returns mode/pairs/distinct_src/distinct_dst/orientation/scheduling/groups/csr of the last operator; default kernel samples clocks only when benchmark is on (push-pull/bidirectional variants still sample unconditionally) |
| W5 | Optimizer rule: all markers, forward fallback, alias fix, NULL-key edge count (B2–B5) | planner | 3 | P1 | — | done 19 Oct, `e7c36dad`; left edges `<-[e]-` still unsupported (pre-existing, both paths) |
| W6 | Bounds checks on pair ids (B6) | op | 0.5 | P1 | — | done 19 Oct, `578baf3c` |
| W7 | Path reconstruction (B1). Step 1 done 20 Oct (`af26e5ad`): element_id/vertices/edges via the operator over a CSR index; parent vertex + parent edge per vertex in the source-grouped kernel, paths as [key, edge row id, key, ...], delta edges carry their row ids, MATCH derives path_length/vertices/edges from one shortestpathoperator call. 8M edges: 20 sources x 200 destinations with paths 0.24 s vs 0.22 s lengths; 158k paths from one source 0.43 s. Step 2 open: paths on the build-per-query route (endpoint struct with edge row id, row ids through the radix build); MS-BFS kernel stays length-only | op | 5 | P1 | W1–W3 | done: step 2 on 22 Oct (`48a7563a`): MATCH passes the edge row id as the struct field `id`, the radix build keeps row ids per edge position, paths on the build route report vertices as row ids (keys with an index). SF10, 16 threads: 1 source x 1024 destinations 30 ms paths vs 23 ms lengths; 16 sources x all persons 0.34 vs 0.25 s; 1024 random pairs 1.34 s vs 0.075 s (one search per source in path mode) |
| W8 | Index design doc + correctness argument (C1, C2) | index | 4 | P1 | — | draft 19 Oct, `docs/CSR_INDEX_DESIGN.md`; awaiting review (decisions marked **D**) |
| W9 | `IndexType` skeleton: create/bulk build/serialize/load, read-only snapshot (C1) | index | 6 | P1 | W8 | done 19 Oct (`9af62e18`, `16aca50e`, build `337c2ff5`/`6d38d2c9`/`310fb731`; persistence landed in W11) |
| W10 | Commit-time append delta + tombstones, epoch selection by start time | index | 6 | P1 | W9 | done 19 Oct, see git log (overlay via `CanFetch`; companion delta partitions; lazy tombstone positions; readers older than the epoch still error instead of falling back) |
| W11 | Vacuum/epoch fold; checkpoint delta integration; crash-recovery test | index | 5 | P1 | W10 | done 19 Oct: fold (generation-stamped compaction, 2 retained epochs, `duckpgq_csr_index_fold/stats`, ratio setting) and persistence (checkpoint, WAL, restart tests). Not done: checkpoint delta hooks (writes during serialization go to the main index), incremental fold, row-id compression |
| W12 | Operator reads index snapshot; optimizer chooses index vs build (C3) | op+index | 4 | P1 | W9, W5 | partly done 19 Oct: index used whenever a matching bound index exists (pairs become keys, dense-id translation per batch); cost-based choice open |
| W13 | Cost model + calibration (C4) | planner | 3 | P2 | W12, sweeps | open |
| W14 | Remove prototype persistence/eager/triggers (C5) and the per-connection partitioned CSR cache. Done 20 Oct (`a45795db`): -529/+198 lines, 10 prototype tests, 3 benchmark scripts and `docs/CSR_PERSISTENCE.md` removed; without an index every query builds its CSR (`partitioned_csr_build` phase), the cache-only marker form is index-only | index | 2 | P1 | W12 | done |
| W15 | Index tests (snapshot isolation, concurrent writers, rollback, checkpoint, restart, drop) | index | 3 | P1 | W10–W11 | partly done: `csr_index_snapshot.test`, `csr_index_change_groups.test` (21 Oct: commit groups, restart, fold with id shift), `path_finding_concurrent_queries.test_slow` (22 Oct); concurrent writer + readers exercised by the update-concurrent driver (no mismatches at SF10); restart under load and drop while in use open |
| W16 | Update workload: LDBC insert streams into harness; mixed sweeps (D2) | eval | 4 | P1 | W12 | done 21-22 Oct (`update-run`, `update-concurrent`, `update-kuzu`); results SF10/SF100 in the progress log; mixed-sweep matrix for the paper still to run on the frozen commit |
| W17 | End-to-end LDBC IC13/14, BI19/20 in harness for all systems (D3); BI 19/20 double as the predicate-driven multi-source queries of W27 | eval | 4 | P1 | W5 | harness done 22 Oct (`ldbc-queries`, `ldbc-queries-table`): IC13, BI19, BI20 on DuckPGQ build/index, Kuzu, Memgraph, FalkorDB, Neo4j and Neo4j GDS over the symmetric closure of knows (LDBC knows is undirected, the generator stores one direction); BI19/BI20 as hop-count variants (the operator is unweighted; the LDBC versions weight edges by interactions or study years), IC14 omitted (all shortest paths with interaction weights; the operator returns one path). Five deterministic parameter sets per query; SF1 all systems agree. SF10 run pending |
| W18 | Neo4j Enterprise trial or parity protocol (D1) | eval | 1 | P1 | — | decided 26 Oct: publish the Neo4j 5.26 Enterprise numbers measured under the evaluation licence (parallel runtime; GDS 2.13 unlicensed at 4 threads), stated in the setup paragraph; no trial request |
| W19 | Systematic ablation + scaling sweeps on frozen commit (D5, D6). Decided 20 Oct: the first sweep is DuckDB-only. Harness modes added 20 Oct: `index_build`, `index_operator`, composites `index` and `index_comparison` (build-per-query operator vs index) in `scripts/pathfinding_benchmark.py`; smoke-tested on the SNB 0.003 sample | eval | 4 (+machine time) | P1 | W1–W6 | first DuckDB-only sweep done 21 Oct (SF1-SF300, 5 repeats; `~/sweep/collected*.md`); 26 Oct: switch inventory and harness `ablation` subcommand (`docs/ABLATION_SWITCHES.md`), four switches added (snapshot cache, target early termination, sparse frontier divisor, few-sources limit), lane width a build-time define; smoke at SF10 passed, full SF10 and SF100 runs queued; rerun on the frozen commit as `run_all.sh ablation`. Needed for the paper's 'Evolution of the operator' table (26 Oct): the CIDR 2023 UDF route (harness mode `scalar`, the `iterativelength` UDF over a UDF-built CSR) on the same three queries (one pair, 1024 random pairs, one source to all) at SF10 and SF100, 32 threads, next to the switch runs |
| W19 | Systematic microbenchmark + scaling sweeps on frozen commit (D5, D6). Decided 20 Oct: the first sweep is DuckDB-only. Harness modes added 20 Oct: `index_build`, `index_operator`, composites `index` and `index_comparison` (build-per-query operator vs index) in `scripts/pathfinding_benchmark.py`; smoke-tested on the SNB 0.003 sample | eval | 4 (+machine time) | P1 | W1–W6 | first DuckDB-only sweep done 21 Oct (SF1-SF300, 5 repeats; `~/sweep/collected*.md`); 26 Oct: switch inventory and harness `microbench` subcommand (`docs/MICROBENCHMARK_SWITCHES.md`), four switches added (snapshot cache, target early termination, sparse frontier divisor, few-sources limit), lane width a build-time define; smoke at SF10 passed, full SF10 and SF100 runs queued; rerun on the frozen commit as `run_all.sh microbenchmark` |
| W20 | Full read-only system comparison rerun on frozen commit | eval | 2 (+machine time) | P1 | W19 | open |
| W21 | Results archive, version pins, anonymous artifact (D7, E) | eval | 2 | P1 | ongoing | decided 26 Oct: GitHub. First on this branch as `repro/` (setup, prepare, run_all, collect, environment record, pinned versions, the result CSVs behind every figure and table); later a separate reproduction repository with this checkout as a submodule and `setup.sh` as the one entry point. Open: FalkorDB image pinned by tag `latest` (pin by digest for the frozen run), anonymisation for review |
| W22 | Related work + outline + intro draft. Started 22 Oct: `paper/` (PVLDB acmart template, `main.tex`, one file per section with the outline of section 8 as TODO notes, `references.bib` with 35 entries, VERIFY marks on uncertain ones), related work drafted (`paper/sections/related_work.tex`, five paragraphs: graph queries in RDBMSs, path finding, native graph systems, dynamic/versioned graph structures, indexes under MVCC). Intro drafted 22 Oct (`7a706d27`), framed on the CIDR 2023 open problem (tuple-driven parallelism, UDF-built global CSR); style guide `paper/STYLE.md` after Boncz's first-author papers; 'kernel' -> 'traversal'. Open: citation check (VERIFY marks), Figure 1, abstract | writing | 3 | P1 | — | in progress |
| W23 | Full draft, figures, internal review, polish | writing | 10 | P1 | W16–W20 | open |
| W24 | Teseo/Sortledton or GraphBLAS baseline (D4) | eval | 4 | P3 | W16 | open |
| W25 | WCC table function reads the index snapshot (generality argument, build vs index for a whole-graph algorithm) | op+index | 2 | P3 | W12 | open |
| W33 | Lane-width microbenchmark (decided 27 Oct). MS-BFS lanes per wave decide the bytes per vertex of the working set (3 x LANE_LIMIT / 8: 192 B at 512, 96 B at 256, 48 B at 128) against the number of waves per batch. Builds with `-DDUCKPGQ_LANE_LIMIT=128|256|512|1024` kept as separate extension files (`data/ldbc-pathfinding/builds/`), the harness picks one through `DUCKPGQ_EXTENSION`; measured with `microbench` at SF10 and SF100 on random pairs 16384 / 65536 and sources x all 1024, both routes, under the default, grouped-always and per-batch schedules. One row of the microbenchmark table and the memory-boundness argument of the paper (W31). Repro: `run_all.sh lanes` | eval | 1 | P1 | W31 | first probe (256 lanes) running 27 Oct |
| W35 | Where the index matters (author's list, 29 Oct). Throughput of single-pair queries from 1 to 32 clients, index against build-per-query (`throughput` subcommand, driver mode `--mode throughput`, 20 s per point, SF10/100/300); concurrent readers at SF100 and SF300 (1, 4, 16 readers); Section 6 opens with the one-thread result. Fixes found by profiling: parallel and lazy working-set zeroing, tombstones resolved by edge keys, undirected delete suppression | eval, index | 1 | P1 | W16 | in the rc6 matrix; figures `throughput`, `concurrent` |
| W36 | Making the index's case (reviewer note, 30 Oct: the index's measured benefit looks modest, the headline comes from the traversal). Evidence to lead with (probes 30 Oct, SF300): single-pair throughput index 61 -> 323 q/s from 1 to 32 clients against build 3.5 -> 6.0 q/s (17x to 54x); 16 readers under a writer: index 73 ms per query, build 3.7 s (51x), writer commits 158 vs 604 ms, process peak 5.9 vs 13.3 GiB. Weak spots to fix or explain: RSS of the loaded index 3.0 GiB against 610 MB accounted (LoadFromStorage transients, allocator), first use 0.47 s > one build, row ids 8 of the 11 B/edge. Candidates: load without double buffering, lazy per-partition load, compressed row ids | eval, index | 2 | P1 | W35 | 2 Nov: load deferred to first use, blocks streamed in rounds, allocator purged after the load (SF300 RSS after one directed query 3.10 -> 0.73 GiB, load peak 4.28 -> 1.33 GiB); fold timing in `duckpgq_csr_index_fold_stats`; bidirectional marker reachable over the index (probe only). Writing lead and the rerun remain; see the 2 Nov entry |
| W34 | Locality-aware dense ids at CREATE INDEX (retry, decided 27 Oct). Tried before on the old CSR without gain because LDBC knows is close to random at the scale of a cache line; retry on the radix-partitioned CSR, where a partition's destination slice of `next` is already local and the scattered reads are `visit[src]`. Variant: assign dense ids in BFS order from the highest-degree vertex (or degree-sorted), behind an index option (`WITH (ordering = 'bfs')`), dictionary translates both ways so nothing else changes. Measure with perf (cache misses per edge) and the microbench at SF100; expect a modest effect, report it either way as the honest limit of reordering on small-world graphs | index | 1-2 | P2 | W33 | open |
| W31 | Batch scheduling rule (found by the 26 Oct microbenchmarks). Grouped scheduling derives one group of 32 workers, so 65536 pairs run their 32 batches one after another; grouping off or 4 workers per batch is 0.41-0.56x the time at SF10. Study: a two-dimensional sweep groups x workers per batch over the divisors of 32 at 65536 pairs on SF10, SF100, SF300, both routes; derive workers per batch = threads / batches (floored at 1) bounded by a working-set budget (192 B per vertex per group); validate the rule lands at the optimum per scale factor. Paper: a microbenchmark figure (time vs group count, one line per SF, memory column), framed as intra- vs inter-batch parallelism and tied to the baselines needing 32 client threads. Changes the headline numbers, so before the freeze | op | 1 | P1 | W19 | open, next after the SF10 microbenchmark |
| W30 | Graph structure microbenchmark (decided 26 Oct). LDBC knows is the operator's friendliest graph (small world, diameter about 6, mild skew). One figure on LDBC Graphalytics datasets that differ where it matters: graph500-24 (hubs; 8.9M V, 260M E), cit-Patents (long level tail; 3.8M V, 16.5M E), datagen-8_4-fb (same family, other density; 3.8M V, 269M E), optionally dota-league or wiki-Talk. Shapes 65536 random pairs and 1024 sources x all, both DuckPGQ routes plus the fastest-loading baseline (Kuzu or Ladybug), reporting levels reached. Harness has download, materialisation and BFS reference validation (`prepare --graphalytics-datasets`). About a day of machine time; measured on the frozen build. Writing: one paragraph naming where the operator degrades and why | eval | 2 | P1 | W19, W31 | in the rc6 matrix (29 Oct): cit-Patents on every system, graph500-24 and datagen-8_4-fb on DuckPGQ and Kuzu, scheduling microbenchmark on graph500-24; smoke findings in the 29 Oct entries |
| W29 | Reach mode: sources x all vertices without a pair list (done 23 Oct). `reachoperator(src, src, ...)` has the argument forms of `iterativelengthoperator` and yields one row per vertex each source reaches, a list [dst, len] (a struct crashed DuckDB's statistics pass after the unused-columns optimizer pulled the field extraction up). One group per distinct source, no destination sets, the search runs to exhaustion or the pattern's bound; the parallel source emits slices of each group's distance array (65536 vertices per slice), one output chunk per input row with constant pass-through columns, and frees a group's arrays once emitted; a source absent from the graph reaches only itself. SF10, 32 threads, 1024 sources x all persons: build 0.43 s / index 0.22 s (pair mode 4.4 / 4.1 s, Kuzu 4.0 s); 1 source: index 3 ms (Kuzu 7 ms). Open: MATCH planning of an unbound or weakly bound destination onto reach mode (today the harness calls the marker); the cost rule between pair and reach mode belongs to W12 | op | 3 | P1 | W27 | done 26 Oct: MATCH plans an unbound destination onto reach mode (`9272fcb4`); a filtered destination keeps the pair mode by default (option `experimental_path_finding_operator_reach_filtered`), see the 26 Oct entry; cost rule proper is W12 |
| W28 | Reverse direction in the CSR index for directed graphs (decided to look into 23 Oct). Nx1 shapes and the bidirectional kernel need reverse partitions; today only the legacy CSR route builds them, symmetric edge sets reuse the forward partitions (`7fdfe65e`). Plan: one index holding both directions (`WITH (reverse = true)` or similar, one maintenance path, lengths-only reverse side ~5 B/edge), the operator resolving both from one cache key and choosing forward / reverse / bidirectional at runtime from the pair statistics; then bidirectional search over the index for the random-pair shape at scale (SF300: 0.8-1 ms per pair forward MS-BFS vs Neo4j's bidirectional shortestPath). Effort 1-2 days each step | op/index | 3 | P1 | W27 | steps 1-3 done 26 Oct (`WITH (reverse = true)`, storage format 2, reverse companions and suppression, reverse orientation over the index: SF10 directed 2000 sources x 1 destination 5 ms reverse vs 91 ms forward); step 4 (bidirectional over the index) open |
| W27 | Multi-source and all-pairs comparison (decided 22 Oct). Present query shapes by cardinality (1x1 point lookup, 1xN sssp, Nx1, NxM from a predicate on the source table or a join) rather than by pattern name; sweep the pair count 1, 16, 128, 1024, 2048, 16384, 65536 and all pairs on every system with the same pair tables, at SF10, SF100 and SF300 (decided 22 Oct: no reason to stay at small scale factors; DuckPGQ handled 65536 pairs at SF300 in the 21 Oct pair-count axis, build 74 s / index 52 s at 32 threads). Give every baseline a per-query timeout (e.g. 10 minutes) and report a timed-out point as such rather than skipping the point, since the per-pair systems grow linearly (at SF10: Neo4j ~0.7 ms, Kuzu ~6 ms, FalkorDB ~8 ms, Memgraph ~39 ms per pair); add a predicate-driven multi-source query (sources selected by an attribute, as in LDBC BI 19/20) so the many-pair case is not a synthetic pair table; run the systems' set-oriented procedures where they exist (Neo4j GDS single-source and all-pairs, Memgraph MAGE) so no baseline is shown on its slow path, and note that those procedures do not compose with a Cypher predicate in the same query; include all-pairs shortest path as the extreme of the sweep (our source-grouped kernel per source vs their per-pair searches). The absence of a batched, set-oriented path-finding operator is a design limitation of the graph databases to be stated as such, with the sweep as evidence | eval | 4 | P1 | W16, W17 | harness done 22 Oct (`sweep-pairs`, `sweep-pairs-table`): random pairs 1..65536 and k sources x all persons (k = 1, 16, 128, 1024; V^2 all pairs is not materialisable), 600 s timeout per query with server-side cancellation, larger counts after an exceeded one recorded as inferred, cross-system agreement check. SF10 run in progress 22 Oct; SF100 and SF300 next |
| W26 | Point-query kernel: single-pair/single-source queries paid ~0.12 s of dense bitset sweeps over 2M vertices regardless of index or build. Done 20 Oct (`b488486e`, `5455ec18`, `43a37a0f`): source-grouped frontier kernel on index snapshots, hybrid sparse/dense expansion with a per-partition source bucket index, MATCH passes the quantifier upper bound into the operator (both kernels stop at the depth bound), a source group stops once all its destinations are found, up to 16 distinct sources always run source-grouped, pairs with a NULL endpoint no longer force the 512-lane batch path (a single source over all 2M vertices went from 288 s to 0.15 s because 1214 isolated vertices made NULL pairs). 8M edges, index, 18 threads: 1 pair 0.01-0.02 s (Kuzu 0.03-0.05), 20 sources 0.13 s (Kuzu 0.07), 1 source x 2M destinations 0.15 s. Remaining gap on few-source queries is per-group array allocation and worker oversubscription (design doc 5.6); revisit only if the evaluation needs it | op | 3 | P1 | W12 | done |

Done on day 1: W1-W6, W8 (draft), W9, W10, W11, most of W12 and W15. Open P1: W7, W12 (cost choice), W15
(rest), W16-W23. The remaining engineering is roughly 15 pd; evaluation and writing (~25 pd plus machine
time) are now the critical path and depend on EC2 access and the author's hours.

## 5. Schedule (re-planned 19 Oct for a 1 February VLDB submission; 1 January = complete draft)

| Week | Dates | Engineering (Claude) | Evaluation / writing (author) |
|------|-------|----------------------|-------------------------------|
| 1 | 19-25 Oct | done: W1-W6, W8-W11, W14, W26; branch pushed for Linux CI 20 Oct; next: W7 path reconstruction | Venue decided (VLDB); review design doc decisions D2-D5; W18 Neo4j Enterprise request; start W22 outline |
| 2 | 26 Oct-1 Nov | done: W7, W17, W27, W28 steps 1-3, W29, W21 repro package, W19 switches; next: W31 batch scheduling rule, W19 microbenchmarks at SF100 | Decide Ladybug (section 9); W18 and W21 decided 26 Oct |
| 3 | 2-8 Nov | W15 remaining tests (restart under load, concurrent writers); remove dead option `task_size` | Tag frozen commit (`eval-freeze-rc1`); frozen rerun via `repro/run_all.sh` incl. microbenchmarks; then W30 graph structure |
| 4 | 9-15 Nov | W12 cost-based choice + W13 model skeleton; fixes from the sweep | **Checkpoint 13 Nov**: sweep results reviewed; related work (W22) |
| 5 | 16-22 Nov | W16 update workload in the harness (LDBC insert streams) | Intro + operator section draft |
| 6 | 23-29 Nov | W13 calibration from sweep data; W25 if time | Update-workload sweeps on EC2 (W16) |
| 7 | 30 Nov-6 Dec | Bug fixing from sweeps; W24 if time | Index section draft; microbenchmark sweeps (W19 part 2) |
| 8 | 7-13 Dec | Engineering freeze except fixes | **Checkpoint 13 Dec**: update-workload numbers; W20 final comparison rerun |
| 9 | 14-20 Dec | Figures and tables from the archive | Evaluation section draft |
| 10-11 | 21 Dec-3 Jan | Buffer / holidays | **1 Jan: complete draft with final numbers** |
| 12-13 | 4-17 Jan | Fixes only | Internal review, polish; (SIGMOD Round 1 would be ~17 Jan) |
| 14-15 | 18-31 Jan | - | Final pass; **VLDB abstract 25 Jan, paper 1 Feb** |

## 6. Checkpoints and fallbacks

- **13 November (end of week 4):** design doc reviewed (decisions D2-D5 settled); first read-only sweep on
  a frozen commit on EC2 completed and archived; point-query kernel in place. Three of the original four
  criteria were already met on 19 Oct; the sweep is the remaining one. No-go: results at scale contradict the
  local numbers -> re-plan the evaluation before writing.
- **13 December (end of week 8):** update-workload numbers exist and show the index beating
  rebuild-per-query at realistic update rates. If not, the paper narrows its index claim to
  snapshot-consistent reads with rebuild-on-vacuum and reports the trade-off honestly.
- **1 January:** complete draft with final numbers, or move the target from the 1 February to the 1 March
  VLDB round.

## 7. Risks

| Risk | Mitigation |
|------|-----------|
| Barrier still assumes all workers of an event are co-scheduled (two concurrent path queries or `external_threads>1` with idle client threads can stall; now cancellable instead of hanging) | Single-query sweeps are unaffected; restructure as event-per-phase if concurrent-query experiments are needed |
| Index design takes longer than week 4 | Fallback path above; keep epoch design minimal (append + tombstone only; UPDATE = delete + insert) |
| DuckDB index API lacks a hook we need (e.g. snapshot handle, two-table dependency) | Document as a finding; implement minimal addition in the fork only if unavoidable; key dictionary on edge table only |
| Sweeps lost or unrepeatable (results only on EC2) | W21 from week 1: archive after every sweep, tag commits |
| Neo4j comparison attacked as unfair | W18; report 4-thread parity and state limits in figure captions |
| Measurement validity questioned | A1–A5 fixed before any reported run; verify flag on for all configurations |
| Holidays in weeks 10–11 | Scheduled as buffer; machine-time sweeps run unattended |

## 8. Paper outline (12 pages)

1. Introduction (thesis, contributions, 1.5 p)
2. Background: SQL/PGQ in DuckPGQ, DuckDB pipelines, MVCC and indexes, MS-BFS (1 p)
3. Path-finding operator: pair batches, partitioned CSR build, MS-BFS lanes, orientation and grouping,
   planner integration (2.5 p)
4. MVCC-consistent CSR index: epochs, deltas, tombstones, snapshot selection, vacuum, checkpoint and
   recovery, correctness (2.5 p)
5. Choosing a strategy: cost model and the engine hooks an extension needs (1 p)
6. Evaluation: setup; read-only vs Kuzu/Neo4j; updates and delta size; end-to-end queries; microbenchmarks;
   memory and scaling (3 p)
7. Related work (0.75 p)
8. Conclusion (0.25 p)

## 9. Open decisions

- Path reconstruction is in scope (decided 19 Oct): the paper is about paths, not distances. Weighted (cheapest) paths are future work; the index keeps edge row ids so weights can be looked up later.
- Venue: VLDB, 1 February 2027 round (decided 20 Oct). SIGMOD 2028 Round 1 is the fallback.
- Design decisions D2-D5 in `docs/CSR_INDEX_DESIGN.md` (epoch retention without an oldest-active-bound accessor;
  8 B row ids per edge; fold ratio 0.1; undirected as an index option). D1 (keys, not row ids) confirmed 19 Oct.
- Index granularity: per-epoch deltas (implemented) vs per-edge commit stamps (follow-up).
- Remove the in-memory per-connection cache with the prototype persistence (W14): done 20 Oct.
- Native-graph baseline: Kuzu is faster than LadybugDB on the cold-start workload (design doc 5.6); feature Kuzu.
  FalkorDB (RedisGraph successor, GraphBLAS-based, in-memory Redis module) considered and left out (19 Oct): a
  matrix-based data point, if wanted for the kernel discussion after W26, is better taken from GraphBLAS/LAGraph
  directly (W24).
- Staffing: one author with ~1 day/week plus Claude on engineering; the author's time goes to review,
  EC2 sweeps, and writing.

- Ladybug as the maintained successor of Kuzu (raised 26 Oct): Kuzu's last release is 0.11.3 (10 Oct 2025, project archived); Ladybug (PyPI `real_ladybug`, 0.15.3 on 1 Apr 2026) continues it with the same Python API. Proposal: add it as a system next to Kuzu at SF10 and SF100 (about four machine hours after the microbenchmarks), report Ladybug as the embedded baseline if the two agree within noise. Open.
- Terminology (decided 26 Oct): the paper says microbenchmarks, not ablations; harness subcommands `microbench` / `microbench-table` (old names kept as aliases), `docs/MICROBENCHMARK_SWITCHES.md`.

## 10. Evaluation machines (decided 19 Oct, revised 21 Oct)

Sizing is set by the index build and by Neo4j's heap projection, not by queries: peak ~50-60 B/edge during the
build (edge lists 24 B + buckets 16 B + epoch 10-17 B), so datagen-8_9-fb (1.7B edges) needs ~100 GB plus ~27 GB
for the table; Neo4j GDS projects the same graph into 50-85 GB of heap. 64 GB covers only the small/medium
Graphalytics sets (<= ~500M edges); 256 GB covers everything in the harness.

| Phase | Instance | vCPU (= physical cores, no SMT) / RAM | On-demand (approx.) |
|---|---|---|---|
| Primary (started 21 Oct): all datasets up to graph500-24, all systems, thread scaling up to 32 | `m7a.8xlarge` (AMD Genoa) | 32 / 128 GiB | ~$1.85/h |
| Only for datagen-9_4 / graph500-25 class datasets (build peak ~60 GB + Neo4j heap) | `r7a.8xlarge` | 32 / 256 GiB | ~$2.4/h |
| Only if scaling beyond 32 threads is needed | `m7a.16xlarge` | 64 / 256 GiB | ~$3.7/h |

Revision 21 Oct: 128 GiB covers every dataset discussed so far (LDBC SF1-SF100 need < 3 GB; graph500-24 with 260M
edges peaks at ~20 GB; Neo4j heap and page cache 16-32 GB on top). The same Genoa CPU keeps the thread sweep
comparable across the m7a and r7a sizes.

Storage: EBS only. Provision a gp3 volume of 500 GB-1 TB with 1,000 MB/s throughput and 16,000 IOPS (the default
125 MB/s would dominate cold-start and import numbers). Define cold start as "fresh process, warm OS cache", as
measured locally on 19 Oct, and run any dropped-cache experiment separately and labelled. Rules: one instance type
for every system and phase; spot is acceptable since the harness writes each result as it finishes; record
instance type, AMI, kernel, volume type, DuckDB SHA, Kuzu and Neo4j versions in the results archive from the first
run (D7). The August 2026 sweeps did not record their instance type.

## 10b. DuckDB-only sweep recipe (first sweep, decided 20 Oct)

On the r7a.8xlarge, after `GEN=ninja make release` of the frozen commit and a build of the LDBC generator extension
(`~/git/ldbc-data-gen`, used by `prepare`):

```
python3 scripts/pathfinding_benchmark.py prepare --scale-factors 1 3 10 --threads 32
for sf in 1 3 10; do
  for threads in 1 4 8 16 32; do
    python3 scripts/pathfinding_benchmark.py run --scale-factor $sf --threads $threads --repeats 5 \
        --mode index_comparison --pairs 1024 --query-pattern point_to_point
    python3 scripts/pathfinding_benchmark.py run --scale-factor $sf --threads $threads --repeats 5 \
        --mode index_comparison --pairs 1024 --query-pattern sssp
    python3 scripts/pathfinding_benchmark.py run --scale-factor $sf --threads $threads --repeats 5 \
        --mode index_comparison --pairs 64 --query-pattern all_pairs
  done
done
```

`index_comparison` records three rows per repeat: `operator` (CSR built per query), `index_build` (CREATE INDEX
time as `csr_build_s`) and `index_operator` (query over the persisted index). Results land in
`data/ldbc-pathfinding/results/<sf>/` as per-run JSON lines plus `summary_*.csv` and `stats_*.csv`. Record the
instance type and the commit hash in `--notes` (D7). Kuzu and Neo4j follow once W17/W18 are in place.

## 11. Progress log

- 19 Oct: merged main (`ea98090f`), fixed build/tests (`7c5db25a`), release review done. Operator: event
  dependencies `1729367a`, bounds `578baf3c`, abortable barrier `28a3ee99`, planner `e7c36dad`, working sets
  `e08b95f5`, strategy record `879ae6c0`. Index: type `9af62e18`, operator integration `16aca50e`, parallel
  build `79b984eb`, sort-and-emit build `337c2ff5`, sparse dictionary `6d38d2c9`, shared build `310fb731`,
  delta/tombstone overlay `af9d769b`, fold `5db16e4b`, persistence `55429a47`. Design doc and this plan drafted.
  Cold-start comparison vs Kuzu/Ladybug measured (design doc 5.6).
- 20 Oct: W26 done. Source-grouped kernel on index snapshots `b488486e`; depth bound from MATCH into both kernels,
  destination-based early termination, few-sources rule, NULL-pair tolerant source grouping, worker count by edge
  count `5455ec18`; per-partition source bucket index for O(1) row lookup `43a37a0f`. Found and fixed a pathology:
  a single NULL pair (vertex key without edges) disabled source grouping and sent a single-source query over 2M
  destinations through 196 full MS-BFS batches (288 s -> 0.15 s). 8M-edge index: 1 pair 0.01-0.02 s, 20 sources
  0.13 s, 1 source x 2M destinations 0.15 s; single-threaded 0.12 s / 0.87 s. Design doc 5.6 updated. Full suite
  91/91. Branch pushed by the user for Linux CI.
- 20 Oct (later): W14 done. Prototype persistence (`__duckpgq_csr_*` tables, triggers, `duckpgq_mark_csr_invalid`),
  eager build, both settings, the per-connection partitioned CSR cache and the planner's cache lookup removed with
  10 tests, 3 scripts and `docs/CSR_PERSISTENCE.md`. Full suite 81/81. Build-per-query on 8M edges without index:
  1 pair 0.21 s, 20 sources 0.47 s (every query now pays the ~0.15 s build; the index path is unchanged).
  Next: W7 path reconstruction.
- 20 Oct (later): venue decided (VLDB). W7 step 1 (`af26e5ad`): shortest paths over the CSR index through the
  operator with parent pointers in the source-grouped kernel; row ids exposed on epoch and delta partitions; MATCH
  routes element_id/vertices/edges/path_length to one shortestpathoperator call. Suite 82/82. Decision: the first
  sweep is DuckDB-only; next engineering item is the harness index mode, then W7 step 2 (build route).
- 20 Oct (evening): harness index modes (`index_build`, `index_operator`, `index`, `index_comparison`) added and
  smoke-tested; DuckDB-only sweep recipe in section 10b. Next engineering: W7 step 2 (paths on the build route),
  W15 remaining tests, W12 cost choice.
- 21 Oct: machine revised to `m7a.8xlarge` (32 cores, 128 GiB) for all sweeps; `r7a.8xlarge` only for the largest
  Graphalytics sets. Handoff note `docs/SESSION_HANDOFF.md` added for continuing on EC2. Instance started.
- 21 Oct (EC2, m7a.8xlarge, commit `daab1f1c`, uncommitted fixes): first DuckDB-only sweep (10b) on LDBC SF1-SF300,
  5 repeats, no failed runs; results in `data/ldbc-pathfinding/results/sf*/`, run logs in `~/sweep` on the instance.
  Findings: (1) the operator read src/dst from columns 0 and 1 of its pair input and ignored the function
  arguments, so the index route returned reversed pairs when the keys came out of a hash join (591/1024 SF1 pairs
  wrong); fixed by resolving the two arguments in `LogicalPathFindingOperator::ResolveColumnBindings` and
  evaluating them in `SinkPairs` into four leading pair columns (search ids, original keys), test
  `path_finding_pair_columns.test`. (2) A self pair of a vertex without edges returned NULL on the index route and 0
  on the build route; `EmitPathFindingOutput` now answers 0 / [key] for equal non-NULL endpoints on every route.
  (3) The index route's query time was flat across threads (1.3 s at SF300 for every thread count): it is the lazy
  deserialization of the persisted index (1.3 GB, ~42M edges/s, serial, double copy in `LoadFromStorage`) inside
  the first query of each fresh process. Second query in the same process: sssp 30 ms at 32 threads / 87 ms at 1
  thread (build route 0.39 s / 5.3 s), point_to_point 1.04 s / 5.1 s (build route 1.73 s / 13.5 s). Harness mode
  `index_operator_warm` (runs the query twice, times the second) added to `index_comparison`. (4) The index build
  uses under 5 of 32 cores and ~30% of its 4.7 s at SF300 is writing to the 250 MB/s volume (2.8-3.3 s on tmpfs).
  (5) The EBS volume measures 250 MB/s, not the 1,000 MB/s of section 10. Pair-count axis at SF300: the index wins
  at 1 thread for every pair count (4.2x at 1 pair, 1.75x at 8192) and at 32 threads from 8192 pairs upward
  (1.28x; 1.43x at 65536), cold-process numbers. Harness: `index_query_sql` materializes key pairs untimed,
  verifier skips `index_build` rows. Next: faster index load (parallel partition deserialization, no double
  copy), point_to_point kernel scaling over the index (5x on 32 threads), W16.
- 21 Oct (later): parallel index load (`LoadFromStorage`: parallel segment copy into an uninitialized buffer, skip
  pass then parallel partition deserialization, single-copy vector assign). SF300 load 1.15 s -> 0.09 s at 32
  threads (the zero-fill of the 610 MB staging buffer was most of the remaining cost once the copies ran in
  parallel). Harness `index_comparison` at SF300, 3 repeats, cold = first query of a fresh process, warm = second:
  sssp 32 threads operator 0.40 s / index cold 0.17 s / warm 0.024 s; sssp 1 thread 5.3 / 1.30 / 0.086;
  point_to_point 32 threads 1.69 / 1.11 / 0.95; point_to_point 1 thread 13.5 / 6.3 / 4.9. The load follows the
  `threads` setting, so single-threaded runs still pay 1.1 s. Warm single pair over the index is ~0.1 s at every
  thread count (fixed cost, not yet profiled); warm sssp scales 87 -> 27 ms from 1 to 16 threads and is flat after.
- 21 Oct (evening): W16 update workload. Harness `update-run` (sequential: build-per-query, index with automatic
  fold, index without fold, on database copies, exact edge counts from the staged `knows_update_log`),
  `update-concurrent` (C++ driver, one writer + R readers, index and build route in the same read transaction) and
  `update-kuzu` (same batches and pairs on Kuzu 0.11.3). Data: LDBC BI insert/delete batches of Person_knows_Person
  (SF10: 339k inserts, 50k deletes between snapshot persons). Findings and fixes, all committed:
  (1) The reader snapshot cost O(delta + tombstones) row-version checks and two dictionary lookups per edge on
  every query: SF10 sssp grew from 8 ms to 124 ms over 332k pending operations and the index averaged 41 ms against
  26 ms for build-per-query (SF100: 331 vs 132 ms). Fixed by commit groups (one check per Append/TryDelete call),
  stamping deleted delta rows instead of tombstoning them, append-time id resolution (re-resolved at folds: the
  dictionary is rebuilt in key order and is not prefix-stable; a stale-id bug surfaced after the first automatic
  fold) and a one-entry snapshot cache keyed by (epoch generation, newest visible change group). After: SF10 32
  threads sssp build 26 / index_auto 19 / nofold 25 ms (10 queries per commit: 10.4 ms); point_to_point 86 / 76 /
  82 ms; 1 thread sssp 138 / 23 / 22 ms; SF100 sssp 136 / 113 / 112 ms (still rising to 200 ms at 1.35M pending,
  the rebuild after a commit is O(delta) bucketing). Update cost per commit is the same for all routes (+0.3-7 ms).
  (2) Concurrent path-finding queries deadlock: the BFS kernels synchronize worker tasks with barriers, and with 4
  readers at 32 threads the scheduler filled with tasks whose peers could not run (164 threads in futex wait).
  Workaround in the driver: `experimental_path_finding_operator_threads_per_batch = threads / (readers + 1)`. Real
  fix needed: one event per BFS level (W15 item). (3) Two connections initializing DuckPGQ state at once hit a
  catalog write-write conflict on `__duckpgq_internal`. (4) The cache key names the file catalog, not `memory`.
  Concurrent SF10 sssp, writer committing 2000 ops every 200 ms, 190 commits, no mismatches: readers 1/4/8/16 index
  11/18/37/72 ms vs build 23/32/49/84 ms, 25/72/85/88 iterations per second; point_to_point 4 readers 113 vs 143 ms;
  unpaced writer (14 commits/s) 8 readers 39 vs 39 ms. Kuzu: results agree step by step; sssp needs the source as a
  literal (a WITH-bound source ran the recursive join from every vertex: 20 s vs 8 ms at SF1); point_to_point with
  1024 pairs bound through a node table takes 21 s at SF1 (formulation to be revisited, W17). Kuzu SF10 sssp, same
  190 commits, 32 threads, results identical on all 191 steps: query mean 16.6 ms (DuckPGQ index 19 ms, build 26 ms),
  update batch mean 346 ms (DuckDB 8-9 ms; Kuzu via MATCH Op ... CREATE / DELETE, one transaction per batch); Kuzu
  ended with one edge more than expected (2,124,203 vs 2,124,202), results unaffected, cause open.
- 22 Oct: deadlock fixed at the root. Every kernel (source-grouped, MS-BFS iterative length and its grouped
  scheduler, partitioned CSR build, push-pull, bidirectional) now runs as a chain of per-phase events
  (`PhasedKernel`/`PhasedKernelEvent`): the tasks of a phase run independently, the serial step between phases runs
  in `FinishEvent` and inserts the next phase's event. No task waits for another, `duckpgq_barrier` is gone, the
  concurrent driver needs no worker cap: 4/8/16 readers at 32 threads with 32 workers per query run clean
  (78/87/90 iterations per second, no mismatches). Warm SF300 at 32 threads: build route sssp 0.30 s (was 0.39),
  point_to_point 1.61 s (was 1.73); index route unchanged (0.031 s / 0.96 s). Regression test
  `path_finding_concurrent_queries.test_slow` (eight connections, index and build route; the deadlock is timing
  dependent and does not reproduce reliably in it, the driver run is the definitive check).
- 22 Oct (later): overlay rebuild parallelized (counting sort by destination range, ranges sorted and packed in
  parallel, `9c780af3`): SF10 rebuild after a commit 41-51 -> 32-43 ms; SF100 sssp under updates index 95 ms vs
  build 131 ms (was 331 vs 132 before the 21-22 Oct work), still 39 -> 159 ms over 1.35M pending operations with one
  query per commit (the remaining cost is the O(delta) copy and visibility pass; a fold policy belongs to W13).
  SF10 point_to_point under updates with the event-chain kernels: build 76 / index_auto 62 / nofold 66 ms (was
  86 / 76 / 82). Kuzu 0.11.3 on the same batches, results identical on every step: sssp 16 ms per query and 342 ms
  per 2000-op batch (DuckPGQ index 19 ms / 9 ms); point_to_point needs one query per pair (a pair table bound at
  both ends runs the recursive join over far more than the pairs): 6.3 ms per pair, 6.5 s per 1024 pairs at SF10
  against 62-76 ms. Kuzu's MATCH ... DELETE in the same transaction as the CREATE did not see the created
  relationship; the runner commits inserts and deletes separately. lance-graph 0.5.4 checked as a further baseline:
  Cypher over Lance/DataFusion with variable-length patterns but no shortest-path semantics, no mutation statements
  found, no wheel for this box (Rust build needed); related work and at most a read-only bounded-reachability
  comparison (P3).
- 22 Oct (laptop): paper skeleton committed (`db71ccbb`): `paper/` on the PVLDB template (Vol. 20), section stubs
  from the outline, related work draft, bibliography. `paper/` was gitignored before and is tracked now; build
  artifacts are ignored via `paper/.gitignore`. Compile with `cd paper && PATH=/Library/TeX/texbin:$PATH latexmk -pdf
  main.tex`. Decision (user, 22 Oct): the 21-22 Oct sweep numbers are provisional; every number in the paper is
  rerun on one frozen commit once the implementation has settled (before the 13 Dec checkpoint at the latest).
  Tooling on the laptop: TeX Live 2026 and poppler present; Skim not installed despite the attempt.
- 22 Oct (later): `paper/STYLE.md` (analysis of X100, FSST, Teseo, DuckPGQ CIDR, Kersten et al.; ten rules;
  terminology table, 'traversal' not 'kernel'), related work rewritten (`f4af3280`), introduction drafted
  (`7a706d27`): the CIDR 2023 paper's own limitation (morsel-driven parallelism is tuple-driven; CSR as UDF-built
  global state outside the transaction) is the hook, the operator and the index are the answer. The user is
  looking for PDFs of 'Database Architecture Evolution' (VLDB 2009) and 'TPC-H Analyzed' to sharpen the guide.
- 22 Oct (evening): operator section drafted (`70a5d43a`), 'partitioned CSR' named as the layout. Decision (user):
  reverse CSR, push-pull and bidirectional traversals are low priority; they stay in the code and the microbenchmark only,
  and get paper space only if they become faster than the two main traversals.
- 22 Oct (evening): Memgraph (memgraph/memgraph:latest, Bolt) and FalkorDB (falkordb/falkordb:latest) added to the
  update workload (`update-memgraph`, `update-falkordb`, Docker containers on the EC2 box); results identical to
  DuckDB on every step for both patterns. SF10, 190 commits of 2000 operations, one query per commit, query mean /
  update batch mean: DuckPGQ index (auto fold) 19 ms / 9 ms, build per query 26 ms / 8 ms, Kuzu 16 ms / 342 ms,
  Memgraph 41 ms / 26 ms, FalkorDB 9.3 s / 111 ms for sssp (1024 destinations); point_to_point (1024 pairs, 20
  commits for the graph databases): DuckPGQ 62 / 76 ms, Kuzu 6.5 s (one query per pair), Memgraph 40 s (`*BFS` with a
  bound target is one BFS per pair), FalkorDB 8.1 s (one `shortestPath` per pair; its single-source query is the same
  per-destination search, hence 9.3 s). Loads at SF10: Memgraph 6-7 s (LOAD CSV), FalkorDB 85 s (UNWIND batches),
  Kuzu < 1 s (COPY). None of the three has a batched many-pair or many-destination primitive that shares the search;
  the comparison for the paper should lead with single-source (the fair fight) and state every Cypher formulation.
  FalkorDB serializes writes against reads with a per-graph lock (no MVCC), the contrast for the concurrent pass.
- 22 Oct (night): Neo4j 5.26 Enterprise added (`update-neo4j`; Docker `neo4j:5-enterprise` under the evaluation
  licence, `NEO4J_ACCEPT_LICENSE_AGREEMENT=yes`, Bolt 7688, 16 GB heap + 16 GB page cache, Cypher `runtime=parallel`).
  Results identical to DuckDB on every step. SF10, same batches: sssp (1024 destinations) 10.3 s per query (1024
  `shortestPath` searches), point_to_point (1024 pairs, `UNWIND` + `shortestPath`) 0.76 s, update batch 69 ms, load 21 s
  via LOAD CSV. The 13x gap between its two shapes with the same per-pair primitive is unexplained (planner or
  parallel-runtime behaviour with a single source row); try `runtime=pipelined` and GDS before the frozen rerun.
  Licence: evaluation terms only; publication rights must be settled (W18) before these numbers appear in the paper.
  Cross-system table (`~/sweep/collect_systems.py 10`): sssp DuckPGQ index 19 ms / build 26 ms / Kuzu 16 ms /
  Memgraph 41 ms / FalkorDB 9.3 s / Neo4j 10.3 s; point_to_point 62 / 76 ms / 6.5 s / 40 s / 8.1 s / 0.76 s; update
  batch 9 / 8 / 342 / 26 / 111 / 69 ms.
- 22 Oct (observations for the paper, decided with the author): the graph databases answer a set of pairs one
  search at a time, so a predicate on the source table (not a point lookup) or a join turns into N independent
  searches with no shared work; that is a design limitation to be stated as one, quantified by a source-cardinality
  sweep (1, 16, 128, 1024, all pairs) rather than by two query types. For a fair comparison run Neo4j GDS and
  Memgraph MAGE set procedures beside Cypher, and note they do not compose with a predicate in the same query.
  Next engineering/eval items: W17 (LDBC IC13/14, BI19/20 for all systems) together with W27 (multi-source and
  all-pairs sweep), then W7 step 2 and W12/W13. Neo4j's 13x gap between its two 1024-search queries is open.
  Pair-count sweep for W27: 1, 16, 128, 1024, 2048, 16384, 65536, all pairs; scale factors 10, 100, 300; the
  baselines get a timeout per query and a timed-out point is reported, not dropped.
- 22 Oct (late): W27 harness (`sweep-pairs`), W17 harness (`ldbc-queries`), Neo4j GDS, W7 step 2.
  Baseline query findings while smoke-testing, all now in the harness: (1) Neo4j's 13x gap between its two
  1024-search queries was the parallel runtime, not the algorithm: `WHERE b.id IN $dsts` plans a MultiNodeIndexSeek
  that hands the runtime one row, so every shortestPath ran on one worker; `UNWIND $dsts AS d MATCH (b {id: d})`
  fans out and matches the point-to-point time (SF1: 0.77 s -> 0.23 s; the pipelined runtime is 0.75 s for both
  forms). (2) Memgraph's planner puts a source filter after a `*BFS` expansion from every vertex unless a `WITH a`
  barrier precedes the pattern (35 s instead of 10 ms at SF1). (3) Neo4j shortestPath rejects a = b, so the
  all-destinations query excludes the source. (4) GDS 2.13 installed in `pf-neo4j` via `NEO4J_PLUGINS`; unlicensed,
  so concurrency is capped at 4 and its procedures cannot run under the parallel runtime; `neo4j_gds` system uses a
  projected graph (undirected projection for the LDBC queries), delta-stepping single-source and Dijkstra per pair.
  (5) Memgraph MAGE: the `memgraph/memgraph` image only carries the networkx-based `nxalg` procedures; Memgraph's
  native `*BFS` expansion from a bound source is already one BFS per source (SF1: 16 sources x all persons 52 ms,
  DuckPGQ build 45 ms), so no MAGE run. The sources x all persons product is streamed from a cross join on the
  DuckPGQ side (1024 x 1.2M persons at SF300 is not materialisable). DuckPGQ SF10 sweep, 32 threads, first numbers:
  index 2.6 s / build ~3 s for 65536 random pairs; 1024 sources x all persons (22.5M reachable pairs) build 13.1 s,
  index 17.9 s (the index route is slower on the all-destinations shape; key translation and the person join on the
  pair side, to be looked at). Kuzu 65536 random pairs 325 s (5 ms/pair), Memgraph 39 ms/pair (16384 pairs will
  timed out).
- 22 Oct (night): SF10 sweep complete (`sweep_pairs_sf10_threads32_1792681084488488018.csv`, all 11 points agree
  across six systems). Random pairs, 32 threads: 65536 pairs DuckPGQ index 2.6 s / build 3.0 s, Neo4j 11.7 s
  (parallel runtime, UNWIND), Kuzu 330 s, FalkorDB 360 s, Memgraph times out from 16384 pairs
  (40 ms per pair); at 1 pair DuckPGQ build 23 ms / index 4 ms, Kuzu 11 ms, Memgraph 41 ms, FalkorDB 17 ms,
  Neo4j 70 ms. Sources x all persons (1024 sources, 22.5M reachable pairs): Kuzu 4.0 s (one recursive join per
  source), Memgraph 38 s (one `*BFS` per source), DuckPGQ build 13.6 s / index 17.8 s, Neo4j and FalkorDB exceed
  the timeout from 128 and 16 sources (one shortestPath per pair). The DuckPGQ number was investigated the same
  night: the 1024-source query ran at 1 thread in 14.1 s and at 32 threads in 12.2 s, i.e. serially. Three serial
  parts: (1) every source group was a 29-worker BFS with an event per level (65 ms CPU per traversal, 17%
  utilisation); now groups scheduled together divide the threads, and a single-worker group runs its whole search
  in one task (traversal CPU 66 -> 17 s); (2) the scheduler registered 70M destinations into per-group
  `unordered_set`s (3.5 s); groups that target more than 1/64 of the vertices now use a bitmap; (3) Finalize copied
  and analysed the 70M-row pair list in three serial passes (3.5 s); one pass was dead (the endpoint-pair phase
  recomputed statistics the main phase recomputes), the main pass now materialises the chunks with a parallel
  scan and merges per-thread statistics (HLL merge), and the per-group state allocation runs in parallel. Result
  (SF10, 32 threads, same answers): 1024 sources x all 13.8 -> 4.4 s (Kuzu 4.0), 128 sources 1.73 -> 0.59 s
  (Kuzu 0.63), 16 sources 0.245 -> 0.096 s (Kuzu 0.10), 1024 random pairs with paths 1.34 -> 0.54 s; single
  source and random-pair lengths unchanged. What remains on the sources x all shape is the pair-list interface
  itself: the cross product is sunk (0.9 s for 70M rows), grouped (0.5 s serial), scattered (0.75 s); a
  destination-free "all vertices" form of the operator would skip it, noted as future work. SF10 DuckPGQ points
  are rerun on this build before the SF100/SF300 sweeps.
- 22 Oct (night, results): SF10 W27 sweep on the final build (`sweep-pairs-table` over the three SF10 CSVs; 32
  threads, 600 s timeout). Random pairs 1 / 16 / 128 / 1024 / 2048 / 16384 / 65536: DuckPGQ index 4 / 20 / 25 / 50 /
  87 / 658 ms / 2.6 s; build 23 / 45 / 50 / 74 / 119 / 776 ms / 3.1 s; Neo4j 70 / 112 / 552 / 716 / 772 ms / 2.9 /
  11.7 s; Kuzu 11 / 85 / 629 ms / 5.1 / 10.2 / 82 / 330 s; FalkorDB 17 / 92 / 719 ms / 5.7 / 11.5 / 92 / 360 s;
  Memgraph 41 / 459 ms / 5.1 / 40 / 81 s / >600 / >600; Neo4j GDS (4 threads, Dijkstra per pair) 23 / 143 ms / 1.3 /
  9.7 / 19.7 / 152 / 570 s. Sources x all persons 1 / 16 / 128 / 1024: DuckPGQ index 10 / 67 / 527 ms / 4.1 s,
  build 27 / 98 / 579 ms / 4.4 s, Kuzu 7 / 101 / 632 ms / 4.0 s, Memgraph 14 / 573 ms / 4.9 / 38 s, GDS
  (delta-stepping per source) 25 / 350 ms / 3.0 / 22 s, Neo4j 18 s / 179 s / >600 / >600, FalkorDB 297 s / >600 /
  >600 / >600. Reading: with a bound destination set the systems that run one search per pair scale linearly
  (Neo4j is the fast one at 0.2 ms per pair under the parallel runtime, still 4.5x DuckPGQ at 65536 pairs; Kuzu,
  FalkorDB 5 ms per pair; Memgraph 40 ms); on sources x all persons the systems with a single-source primitive
  (Kuzu's recursive join, Memgraph's BFS expansion, GDS) are within 1x-10x and Kuzu matches us, which is the
  honest result for that shape: the work is the traversal, our pair-list interface adds the cross product.
  W17 at SF10 (`ldbc-queries-table`, hop-count variants, 5 parameter sets x 3 repeats, all systems agree):
  IC13 DuckPGQ index 4 ms / build 28 ms / Neo4j 5 ms / Kuzu 8 ms / GDS 64 ms / Memgraph 385 ms; BI19 (149 x 79
  down to 80 x 70 persons of two cities) index 128 ms / build 172 ms / Neo4j 45 ms / Kuzu 1.6 s / GDS 10.2 s /
  Memgraph 41.6 s; BI20 (1277-1339 employees x 1 person) index 25 ms / build 256 ms / Neo4j 31 ms / Memgraph
  540 ms / Kuzu 7.6 s / GDS 58 s. Neo4j's bidirectional shortestPath is very effective when the pairs are close
  (same city, 2-3 hops). FalkorDB does not support undirected shortestPath; its LDBC graph now holds both
  directions and the queries are directed (rerun queued after the SF100/SF300 chain). Loads at SF10: DuckPGQ
  0.2-0.6 s, Kuzu 0.6 s, Memgraph 8 s, Neo4j 23 s, FalkorDB 93 s.
- 23 Oct: SF100 sweep complete (all 11 points agree). Random pairs 65536: DuckPGQ index 16.8 s / build 21.5 s,
  Neo4j 169 s, Kuzu and FalkorDB > 600 s, Memgraph > 600 s from 1024 pairs; 1 pair index 8 ms / build 99 ms,
  Neo4j 14 ms, Kuzu 22 ms. Sources x all (1024): Kuzu 9.4 s, DuckPGQ build 24.5 s / index 26.0 s, GDS 191 s,
  Memgraph, Neo4j, FalkorDB > 600 s. W17 SF100: IC13 index 14 ms / build 182 ms / Neo4j 6 ms / Kuzu 26 ms; BI19
  index 6.0 s / build 8.4 s / Neo4j 4.3 s / Kuzu 63 s; BI20 index 1.2 s / build 3.0 s / Neo4j 127 ms / Memgraph
  6.4 s / Kuzu 165 s. W17 SF300 (all agree): IC13 index 27 ms / build 541 ms / Neo4j 5 ms / Kuzu 53 ms / FalkorDB
  118 ms; BI19 index 44.6 s / build 61 s / Neo4j 48 s / Kuzu 329 s, the rest > 600 s; BI20 index 7.6 s / build
  12.7 s / Neo4j 1.2 s / Memgraph 48 s, the rest > 600 s. The first SF300 sweep died on the 1024 sources x 1.19M
  persons point (1.2G pairs: the DuckDB process was killed, the pair list alone is ~58 GB) after the build route's
  random pairs (65536 in 68.5 s, 1 pair 286 ms) and 128 sources (7.8 s); the harness now records a DuckPGQ failure
  and skips sources x all points above `--max-pairs` (500M); rerun queued (`sf300_chain`).
  Reverse orientation on symmetric edge sets (`7fdfe65e`): Nx1 shapes (BI20) were N forward searches because
  endpoint inputs and index snapshots were forward-only; an undirected index (both directions in the epoch) or an
  undirected MATCH pattern (both directions in the endpoint input) now lets the ratio heuristic search from the
  destination side. SF10 BI20: index 25 -> 6 ms, build 256 -> 32 ms (Neo4j 31 ms); the LDBC harness uses
  `CREATE INDEX ... WITH (undirected = true)` on knows instead of a directed index on the closure table. Still open
  for directed graphs: a reverse direction in the index (W28 below). Storage, measured by checkpointing a copy with
  and without the index: SF10 25.4 MB index vs 12.6 MB knows table (13.8 B/edge), SF100 232 MB vs 123 MB (12.4
  B/edge): 8 B edge row id, 2 B destination, the rest sparse rows, bucket index, dictionary; a lengths-only reverse
  side would add ~5 B/edge. `docs/csr_index_explainer.html`: self-contained explainer of the index.
- 23 Oct (afternoon): reach mode (W29). The sources x all persons shape was the pair-list interface at its worst
  (70M pairs sunk, grouped and scattered at SF10, 1.2G pairs at SF300 not representable). `reachoperator` takes
  the sources only and emits [dst, len] per reached vertex from the per-source distance arrays through a
  parallel source. SF10, 32 threads, both routes, same answers as the pair mode: 1 / 16 / 128 / 1024 sources
  build 22 / 33 / 85 / 430 ms, index 3 / 13 / 42 / 220 ms (pair mode 27 / 98 / 579 ms / 4.4 s build; Kuzu 7 /
  101 / 632 ms / 4.0 s). The harness's multi-source form uses the reach mode; the SF100 and SF300 DuckPGQ
  points are queued for a rerun after the SF300 baseline chain (`after_sf300`). Lesson for the paper: a path-finding
  operator over bound pairs is one shape; "from these sources, everything" needs the destination-free shape, and
  with it the traversal is the cost (the 1024-source point is 1024 BFS runs over 1.8M edges in 0.2 s).
- 23 Oct (evening, final provisional tables; collected 26 Oct): all queued runs done 19:33 UTC, every point agrees
  across the systems that completed it. Files: `sweep_pairs_sf{100,300}_*` (full sweep + DuckPGQ reach rerun),
  `ldbc_queries_sf{100,300}_*` (full + DuckPGQ undirected-index rerun); print with the full CSV first.
  SF300 random pairs 1 / 16 / 128 / 1024 / 2048 / 16384 / 65536: DuckPGQ index 9 / 106 / 514 / 984 ms / 1.9 /
  14.0 / 55.2 s; build 288 ms / 1.0 / 1.0 / 1.6 / 2.8 / 17.9 / 70.3 s; Neo4j 15 / 515 ms / 24 / 39 / 43 / 192 s /
  > 600 (its per-pair cost grew from 0.18 ms at SF10 to 12 ms at SF300: the bidirectional search is not scale-free,
  the worry that it overtakes us at scale is settled); Kuzu 33 / 647 ms / 5.8 / 46 / 96 s / > 600 / > 600; FalkorDB
  113 / 927 ms / 8.3 / 69 / 137 s / > 600 / > 600; Memgraph 2.4 / 27 / 307 s / > 600 ...; GDS 79 ms / 3.4 / 49 /
  404 s / > 600 .... SF300 sources x all 1 / 16 / 128 / 1024: DuckPGQ index (reach mode) 9 / 135 / 657 ms / 4.2 s,
  build 282 / 542 ms / 1.7 / 9.7 s; Kuzu 3 / 151 ms / 2.0 s / not run (above the 500M-pair limit); Memgraph 1 ms /
  17 / 284 s / not run; GDS 51 ms / 4.1 / 57 s / not run; Neo4j 119 ms then > 600; FalkorDB > 600. SF100 sources x
  all with reach mode: index 15 / 91 / 383 ms / 2.3 s (Kuzu 13 / 148 ms / 1.2 / 9.4 s). SF100 random pairs on the
  final build: index 8 / 62 / 157 / 303 / 543 ms / 4.3 / 16.9 s.
  W17 on the undirected index with the reverse orientation: SF100 IC13 14 ms / BI19 5.9 s / BI20 25 ms (Neo4j 6 ms /
  4.3 s / 127 ms; Kuzu 26 ms / 63 s / 165 s); SF300 IC13 27 ms / BI19 43.7 s / BI20 55 ms (Neo4j 5 ms / 48 s / 1.2 s;
  Kuzu 53 ms / 329 s / > 600). BI20 went from 7.6 s to 55 ms at SF300 with the reverse orientation. What is left:
  BI19 (persons of city 1 x persons of city 2, about 1500 x 800 at SF300) runs as a pair list with 1500 sources;
  the reach mode through MATCH with the destination predicate applied after the reach is the planned fix (W29 step
  2); IC13, a point lookup, is 27 ms against Neo4j's 5 ms at SF300, the per-query fixed cost of the index route.
  Loads at SF300: Memgraph 279 s, Neo4j 841 s, FalkorDB 2597 s, Kuzu and DuckPGQ under a second (persisted).
- 26 Oct: paper draft has all technical sections (intro, related work, operator, index with timeline figure, section 5
  interface table, evaluation with figures and tables from the 22-26 Oct sweeps); 12 pages before background,
  cost-model text, abstract and conclusion, so a cut pass is due. Pending final edits recorded in `paper/NOTES.md`
  (thesis sentence without the four interface names; three headline numbers instead of eight). Figure 1 is a
  column-width TikZ figure on page 1; captions follow the rule in `paper/STYLE.md`.
- 26 Oct: W29 step 2, MATCH on the reach mode (`9272fcb4` and the follow-up). Decided after the whole pattern is
  known: a path-finding destination that no condition references, with no path projected and not the source
  itself, is served by `reachoperator`; the destination leaves the candidate query and, when its columns are
  projected or filtered, the destination table joins back on the reached vertex (key over an index, rowid on the
  build route) in the outer query, which keeps the COLUMNS order. A destination pinned by key (`b.id = ...`,
  `b.id IN (...)`, a further edge) keeps the pair mode. A destination with a non-key predicate (BI19's
  `b.cityId = c2`) also keeps the pair mode by default, measured: SF100, city 1425 to city 1302 through MATCH on
  the undirected index, pair mode 6.9 s (884 source groups, 420k pairs, every search stops once its destinations
  are found) against reach mode 7.8 s (884 full traversals, 401M distances produced, then filtered). The reach
  mode wins when the destination set is a large fraction of the vertices; a selective predicate favours early
  termination. `experimental_path_finding_operator_reach_filtered` (default false) enables the reach for filtered
  destinations; the proper rule needs a selectivity estimate at plan time and belongs to W12. The unbound query
  "everyone city 1425 reaches" (1095 sources x 473k persons) takes 7.8 s through MATCH, 51M distances per second.
  Options: `experimental_path_finding_operator_reach` (default true) returns every pattern to the pair mode; two
  tests that count pair-mode batches set it. Fixed the same day: `{1,1}` with `path_length(p)` or `element_id(p)` projected dereferenced a
  NULL WHERE clause when the operator option was on (the named-subpath pass is deferred and ran after the pattern
  pass had moved the element WHERE clauses into the main conditions; the SQL-fallback builder now skips moved
  clauses and `CreateWhereClause` skips nulls).
  Client-side concurrency (`--client-threads`, `d99fed4e`) measured 26 Oct: Memgraph gains 13-24x, FalkorDB 4x,
  Kuzu 11x on 65536 pairs (SF10: 110 s, 83 s, 29 s against the index's 2.6 s) and 6.5x on 1024 sources x all
  (0.62 s against 0.22 s); SF100 Kuzu@32 170 s on 65536 pairs, level with Neo4j's parallel runtime, 4.3 s on
  1024 sources x all against 2.3 s. Figures in `paper/figures/` (`scripts/plot_sweep_results.py`): random pairs,
  sources x all, LDBC, speedup, scaling, throughput, first query, updates, client threads; LaTeX tables with
  every system in `paper/tables/`.
- 26 Oct (later): W28 steps 1-3. `CREATE INDEX ... USING CSR (src, dst) WITH (reverse = true)` stores the edges a
  second time by source range in the same epoch, without row ids (the forward side keeps them for paths); the
  bulk build buckets (dst, src) in the same pass, the storage stream is version 2 with the reverse partitions
  after the forward ones (version 1 streams still load, forward only; a reverse index whose stream predates the
  option rebuilds from the table at the first read), a tombstone's reverse position is found from its forward
  position (source row by binary search over the row offsets, then the destination's row in the reverse
  partition of the source's range), and the snapshot carries reverse partitions, reverse delta companions
  (visible delta edges packed a second time with the endpoints swapped) and reverse suppression. An undirected
  index aliases its forward vectors as the reverse side, so `undirected = true` ignores `reverse`. The operator
  takes the reverse side from the snapshot into `reverse_partition_csrs` with its own companions and suppression
  (`SearchDeltaCSRs`/`SearchSuppressed` pick by orientation) and `CanSearchInReverse` is true when the snapshot
  has one. Test `csr_index_reverse.test`: reverse orientation, forward agreement, committed insert and delete on
  both sides, a private snapshot with uncommitted changes, fold, checkpoint and restart, undirected + reverse.
  SF10 directed knows, 2000 random sources to the person with the most incoming edges, index route: reverse
  orientation 5 ms, forward 91 ms (18x); index build with the reverse side 0.18 s (1.84M edges, 32 threads).
  Open: step 4, the bidirectional traversal over the index for random pairs at scale, and the storage cost
  measurement of the reverse side (about 5 B per edge by construction).
- 26 Oct (afternoon): reproduction package `repro/` (W21). `setup.sh` (toolchain check, pinned Python clients,
  `GEN=ninja make release`, generator clone at `1add85f` and build, containers), `containers.sh` (the three
  baseline servers with the flags they ran with: Memgraph 3.14.0 without edge properties, FalkorDB 4.2.2, Neo4j
  5.26.32 Enterprise 16G heap/16G page cache with GDS 2.13.14), `prepare.sh`, `run_all.sh` (the matrix in the
  order it was run, resumable per step through `logs/<step>.done`, subsets sweep/ldbc/client/updates),
  `collect.sh` (figures, tables, archive refresh; `archive` mode renders from the committed CSVs alone),
  `environment.sh` (machine and version record, `ENVIRONMENT.txt`). The harness reads
  `DUCKPGQ_GENERATOR_ROOT`, the plot script `DUCKPGQ_RESULTS_DIR`. `repro/results/` holds the 173 CSVs behind
  the current figures and tables (20 MB) plus the harness text tables; rendering from the archive reproduces
  `paper/tables/*.tex` byte for byte. Decisions recorded in W18 and W21.
- 26 Oct (late afternoon): microbenchmark switches (W19). Inventory of every mechanism that affects query time in
  `docs/MICROBENCHMARK_SWITCHES.md`: about twenty switchable, about twenty hard-coded. Added as `SET` options with the
  measured behaviour as default: `experimental_path_finding_operator_snapshot_cache` (true),
  `..._target_early_termination` (true), `..._sparse_frontier_divisor` (64; 0 always sweeps),
  `..._few_sources_limit` (16; 0 off); `LANE_LIMIT` overridable with `cmake -DDUCKPGQ_LANE_LIMIT`. The `run`
  subcommand's `--grouped-batches` default now follows the engine default (true); the 21 Oct DuckDB-only sweep ran
  with grouped batches off. Harness `microbench` / `microbench-table`: 23 configurations in groups kernel, index, reach,
  threads over random pairs, same destination and sources x all, both routes, per-point timeout, agreement check;
  `DuckPGQSystem` takes settings, an index WITH clause (separate index per clause) and a pair-list form of the
  sources x all shape. Test `path_finding_microbenchmark_switches.test`. Smoke at SF10 (1 repeat, points 1/128/1024
  pairs and 1/128 sources): all 8 points agree. Already visible: pair list instead of reach for 128 sources 7.0x
  (build) and 9.5x (index) slower; reverse side for 1024 sources to one destination 43 ms to 5 ms (0.12x); forcing
  dense or sparse expansion 1.3-1.5x slower at 128 sources; `threads_per_batch=4` 2-3x slower on random pairs;
  source grouping off 2x (build) to 4x (index) slower for a single pair. Oddity to check in the full run: on the
  index route 2 threads is slower than 1 thread (167 vs 98 ms at 1024 pairs). Dead option `task_size` to remove
  before the freeze. Full runs queued: SF10 then SF100, 3 repeats, all configurations and shapes.
- 26 Oct (evening): SF10 microbenchmarks complete (`ablation_sf10_threads32_1793027665795144714.csv`, 3 repeats,
  600 s timeout, 23 configurations x both routes x 11 points, all points agree; tables in
  `~/sweep/microbench_sf10_tables.md`). Findings beyond the smoke: (1) batch scheduling, 65536 random pairs:
  grouped off 0.56x (build, 3.04 to 1.69 s) and 0.40x (index, 2.61 to 1.04 s); 4 workers per batch 0.43x / 0.41x;
  the default derives one group of 32 workers (W31). (2) Thread scaling index route 65536 pairs: 1 thread 5.8 s,
  2 threads 10.2 s, 4 threads 6.3 s, 8 threads 4.1 s, 16 threads 3.1 s, 32 threads 2.6 s; the 2-thread point is
  the same scheduler issue. Sources x all 1024 scales 9.5x from 1 to 32 threads on the index route (2.19 s to
  0.23 s), 6.2x on the build route. (3) Source group ratio 1 (group everything): 5.0x slower at 65536 pairs; ratio
  16 equals 4. (4) Per-source kernel for one pair: 4.4-5.2x faster than lanes on the index route, 2x on build.
  (5) Reach vs pair list, 1024 sources x all: 11.0x (build) and 14.6x (index). (6) Reverse side, 65536 sources to
  one destination, index: 2.62 s to 12 ms; forward-only with the reverse side present equals the baseline. (7) The
  reverse side costs the forward sources x all shape 1.44x on the index route (231 to 332 ms at 1024 sources) and
  1.25x at 128 sources; random pairs unaffected. To investigate (W28): what the forward search pays for the
  reverse partitions being present (snapshot packing or partition loading). (8) Forcing dense or sparse frontier
  expansion: 1.5-1.8x slower for sources x all; no effect on pairs. (9) Doubling partitions: 1.3x slower on
  sources x all, flat on pairs. (10) Within noise: dedupe, early termination on these shapes, snapshot cache with an
  empty change log. Scheduling study configs added to the harness (`microbench --configs scheduling`: workers per
  batch 1..16, groups 2..16 at one worker, grouped off).
- 26 Oct (evening): W31 scheduling sweep at SF10, random pairs, 3 repeats (`microbench --configs scheduling`).
  Workers per batch w with 32/w groups; baseline is w=32 (one group). Build route, 2048 / 16384 / 65536 pairs:
  w=32 0.12 / 0.78 / 3.03 s; w=16 0.14 / 0.51 / 1.91; w=8 0.20 / 0.42 / 1.48; w=4 0.32 / 0.40 / 1.32; w=2 0.49 /
  0.61 / 1.23; w=1 0.57 / 0.79 / 1.23; grouping off 0.12 / 0.46 / 1.72. Index route: w=32 0.09 / 0.66 / 2.63 s;
  w=4 0.26 / 0.32 / 1.09; w=1 0.42 / 0.59 / 0.80; grouping off 0.09 / 0.31 / 1.07. Capping the groups at w=1
  (2/4/8/16 groups at 65536 pairs: 8.9 / 4.8 / 2.7 / 1.7 s build) shows the cost is linear in the batches a group
  runs in sequence. The optimum is w = threads / batches at every point (1 batch: 32; 8 batches: 4; 32 batches: 1),
  and grouped with the rule beats grouping off (0.80 vs 1.07 s on the index at 65536 pairs: one working set per
  group instead of one per batch). Rule implemented: `GetGroupedWorkersPerBatch` takes the batch count, groups are
  bounded by a working-set budget of a quarter of the buffer manager's memory (192 B per vertex per group), spare
  threads go back to the batches when the budget binds. Headline effect at SF10, 65536 pairs: index 2.6 s to about
  0.8 s, build 3.0 s to 1.2 s; SF100 and SF300 to be re-measured.
- 26 Oct (evening): reverse-side forward cost (finding 7 above) not reproducible with freshly built indexes. Both
  SF10 indexes dropped and recreated, index route, 3 repeats: 128 sources x all baseline 45 ms vs reverse 45 ms;
  1024 sources 232 ms vs 232 ms. The 1.44x row came from a reverse index created while the 22 Oct baseline index
  (storage format 1) coexisted; the forward-index rows measured in the same window were normal, so the cause is
  not the second index as such. Unexplained; watch the SF100 microbenchmark, which recreates the situation. Rule for
  the frozen rerun: every index built fresh (the repro scripts start from an empty data directory).
- 26 Oct (evening): W31 rule verified at SF10 (`microbench_rule_sf10.out`): the new default equals the best explicit
  setting at every point (build 0.12 / 0.40 / 1.22 s, index 0.09 / 0.32 / 0.80 s at 2048 / 16384 / 65536 pairs;
  grouping off now 1.3-1.4x slower at 65536). Thread scaling on the index at 65536 pairs is monotonic again: 12.6 /
  6.3 / 3.2 / 1.7 / 1.1 / 0.80 s for 1 / 2 / 4 / 8 / 16 / 32 threads (15.7x), build 6.5 / 3.6 / 2.1 / 1.5 / 1.2 /
  1.2 s. The 1-thread index points are 2-3x slower than in the morning run (12.6 vs 5.8 s; sources x all 1024: 6.5
  vs 2.2 s) because the SF10 index was rebuilt fresh in between: the partition count is fixed at CREATE INDEX from
  the creating session's threads (64 partitions at 32 threads), and a vertex's adjacency is spread over every
  partition (partitioned by destination range), so a per-source expansion pays one lookup per partition per
  frontier vertex. Check: an index built with `SET threads=4` (8 partitions) answers the 1-thread sources x all
  query in 2.96 s against 6.47 s with 64 partitions; both 0.23 s at 32 threads. So the 22 Oct index had fewer
  partitions than today's (built with an older geometry), which also explains the morning's "reverse side costs
  1.44x" row (fresh 64-partition index vs old index). Consequences: (a) the thread-scaling microbenchmark on the
  index route measures the geometry of the index as much as the kernel; report it with the partition count and
  build indexes with the thread count they will be queried with, or (b, W32 candidate) decouple the index geometry
  from the creating session (e.g. partitions from the vertex count and the machine's core count) and give the
  per-source kernel a per-vertex partition bitmap so sparse expansion touches only partitions that hold edges of
  the vertex. SF100 indexes dropped so the SF100 microbenchmarks build them fresh.
- 27 Oct (morning): overnight chain done (`microbench_sf100.out`, `microbench_sched_sf100.out`,
  `microbench_sched_sf300.out`; tables in `~/sweep/microbench_*_tables.md`; all points agree). SF100
  microbenchmarks (fresh indexes, 3 repeats, build / index): (1) scheduling, 65536 pairs: grouped (one group of 32
  under the old default; the same time as 32 one-worker groups under the 26 Oct rule) 24.1 / 13.6 s, per-batch
  events 15.5 / 7.5 s (0.64x / 0.55x); the SF10 result inverts at SF100 and SF300 (index 40.8 s grouped vs 23.3 s
  per-batch events at SF300). Capping the groups at one worker shows why: 2 groups answer 65536 pairs in 11.7 s on
  the index and 32 groups in 13.5 s, so 32 concurrent single-worker sweeps gain nothing over 2: each group streams
  its own visit array (V x 64 B: 4.7 MB at SF10, 29 MB at SF100, 75 MB at SF300) and 32 of them exceed the 128 MB
  L3; per-batch events let the threads of one level share one working set. Rule now: grouped (w = threads /
  batches) while min(batches, threads) x 192 B x V <= `experimental_path_finding_operator_grouped_batches_budget`
  (default 512 MB: SF10 32 x 14 MB = 450 MB grouped, SF100 32 x 86 MB and SF300 32 x 225 MB per-batch events;
  16384 pairs at SF100 8 x 86 MB = 690 MB per-batch events, 1.9 vs 3.2 s), strategy string records
  `grouped_working_sets_mb`. For the paper figure: time vs scheduling at SF10 / SF100 / SF300 shows the crossover
  between per-level barrier cost (small graphs) and working-set locality (large graphs). (2) Reach vs pair list,
  1024 sources x all: 6.0x (build, 4.1 vs 24.8 s) and 10.0x (index, 2.45 vs 24.6 s). (3) Reverse side, 65536
  sources to one destination, index: 13.5 s to 27 ms; no forward cost (sources x all 2.42 vs 2.45 s), so the SF10
  1.44x row did not recur with fresh indexes. (4) Per-source kernel for one pair over the index: 8 ms vs 87-96 ms
  with lanes (11-12x); build 110 vs 215 ms. (5) Source group ratio 1 at 65536 pairs: out of memory (65536 groups x
  450K x 8 B distance arrays); the ratio of 4 is what prevents that; 16 equals 4. (6) Forced dense or sparse
  expansion: 1.4-1.5x slower on sources x all, flat on pairs. (7) Doubling partitions on the build route: 1.3x
  slower at 65536 pairs and on sources x all. (8) Threads 1 to 32, index: 65536 pairs 139 to 13.6 s (10.2x),
  sources x all 1024 52.5 to 2.45 s (21x, the 1-thread point carrying the 64-partition lookup cost of the 26 Oct
  geometry note); build 102 to 24 s and 47 to 4.1 s. (9) Within noise: dedupe, early termination, snapshot cache
  (empty log), threads_per_batch=4 at 65536 pairs (0.87-0.90x, consistent with the per-batch-events finding).
- 27 Oct (afternoon): W31 step 2, the adaptive batch scheduler. Measurements first (`~/sweep/sched_probe.txt`,
  perf stat on the 65536-pair index query, SF100): K independent single-worker streams scale linearly to 8 (141.9
  s at K=1, 19.4 s at K=8), bend at 16 (11.5 s) and hit a wall at 32 (10.4 s) where cache misses jump from 10.5 G
  to 25 G and IPC from 1.15 to 0.53; misses stay flat up to 16 streams although 16 visit arrays are 464 MB (not an
  L3 capacity cliff but the memory system saturating). All 32 threads busy: 1x32 19.0 s with 22% more instructions
  (barrier spin: 46% of cycles in RunPhase outside Explore), 4x8 10.9 s, 32x1 10.4 s, per-batch events 7.7 s with
  as many misses as 32x1 but IPC 0.69 (pooled partition tasks keep every core productive). SF10: per-batch events
  have 3x the misses of 32x1 (2.7 vs 0.9 G), the cost of allocating and zeroing a working set per batch. Lane
  width 256 (W33 first row): identical times and miss counts to 512 at SF10 and SF100, so bytes per vertex are not
  the lever; the traffic is the edge sweep and one visit line per source. SF1 / SF3 65536 pairs: grouped 0.30 /
  0.23 s vs per-batch 0.29 / 0.41 s (index). Design implemented (`grouped_iterative_length_event.*`,
  `phased_kernel_event.*`): worker groups take batches from a queue and share pooled, reusable working sets; the
  window of live groups is an admission controller fed by edges swept per second (one shared increment per worker
  per phase): grow by doubling while the rate improves > 10% (measured only after every live group finished a batch
  under the window and >= 4 graph sweeps), step back once on a > 10% drop, else hold; groups spawn further groups as
  new event chains (a runtime-added event is only scheduled through a completing dependency, so a spawned event
  depends on its spawner; the first version without that dependency hung, found with gdb). Two regimes by the
  working-set budget (512 MB): cache resident starts wide with one worker per group (SF10 65536 pairs 0.67 s, better
  than the 0.73-0.80 s before because the counter contention is gone); memory bound starts at 4 groups with the
  level tasks of all groups pooled over every thread (`batch_oversubscription`), traces SF100 `4 > 8 > 16 hold`,
  SF300 `4 > 8 hold`. 3 repeats, index, 65536 pairs: SF100 8.03 s vs 7.65-7.74 s per-batch events, SF300 20.4 vs
  20.1 s, holding 16 / 8 working sets instead of 32 (1.4 / 1.8 GB instead of 2.8 / 7.2 GB). Own threads per group
  above the budget stays at 11 s (SF100) whatever the window: pooling the tasks is what closes the gap. Default now:
  the grouped scheduler in both regimes; per-batch events remain the microbenchmark switch
  (`grouped_batches=false`). Strategy string: `regime`, `grouped_working_sets_mb`, `window_trace`. Open: the
  learned window per graph (store in the cache entry), and whether the budget constant can be replaced by starting
  wide and shrinking on a measured drop.
- 27 Oct (midday): adaptive scheduler default verified against per-batch events, 3 repeats, both routes
  (`microbench_default_sf*.out`). Index 65536 pairs: SF10 0.75 vs 1.23 s, SF100 7.97 vs 7.64 s, SF300 20.3 vs 20.1
  s; build 65536: SF10 1.00 vs 1.92 s, SF100 12.5 vs 12.2 s, SF300 39.8 vs 39.7 s; sources x all unchanged (the
  per-source kernel). Weak point found: SF100 16384 pairs (8 batches, memory-bound regime) 2.60 vs 1.96 s on the
  index and 4.67 vs 3.24 s on the build route, because the ramp from 4 groups spends half the query's batches at
  window 4. Fix: the ramp starts at 8 groups (SF300's knee; below 8 the window is never the bottleneck). Frontier
  summary bitmap and visit-line prefetch written (W31 step 3, memory traffic of the explore phase), with the
  microbenchmark group `memory`; lane-activity instrumentation now records the vertices with any lane active per
  level.
- 27 Oct: paper Sections 3 and 4 audited against the code (26 Oct, two claim-by-claim passes; eleven corrections
  applied, `44aa6ccd`, `74534530`). Decision: repeat the audit on the frozen commit after the memory-bandwidth work on
  the multi-source traversal and the other open optimizations have settled; recorded in `paper/NOTES.md`.
- 27 Oct (midday): frontier bitmap and prefetch measured (`microbench_memory_sf10/100.out`, 3 repeats). SF100, the
  per-source bitmap test on every level: index 65536 pairs 6.35 s vs 7.76 s without (1.22x), 16384 pairs 1.91 vs
  2.62 s (1.37x); build 9.46 vs 12.87 s (1.36x) and 2.94 vs 4.63 s (1.57x). SF10: the test costs 10% at 65536
  pairs (0.83 vs 0.75 s) and gains 5-8% at 2048 / 16384. Prefetch (4 / 8 / 16 rows ahead): within 3% everywhere,
  default off. The bitmap test follows the scheduler's regime (`frontier_bitmap_filter` -1: on when memory bound,
  off when cache resident; 0 / 1 force). Activity profile of one SF100 batch (eight waves): levels 1-2 and 8-18
  have 0.0-13% of vertices with any active lane (one lane each at the tail: straggler pairs at distance 10-18),
  levels 3-7 46-97%; a wave spends 11 of 18 levels sweeping the CSR for a handful of vertices. Sparse-level path
  written: a level with active x divisor < V (divisor 64, the per-source kernel's) expands the active list (from
  the bitmap) by row lookup per partition instead of the sweep; first level of every wave included. Lunch chain
  (`run_lunch_chain.sh`) measures it. Note: the author merged paper commits (`4dd78ba8`, operator section
  corrected against the code at `64bc8f54`); the scheduling text there predates the adaptive scheduler and the
  regime rules and needs a pass once the defaults settle.
- 27 Oct (early afternoon): sparse levels measured (`microbench_memory2_sf*.out`, 3 repeats, `memory` group).
  Index 65536 pairs, plain explore -> bitmap filter + sparse levels: SF10 0.78 -> 0.68 s (1.14x), SF100 7.9 -> 5.8 s
  (1.37x), SF300 20.7 -> 12.3 s (1.68x); build SF100 12.6 -> 8.6 s (1.47x). Split: the per-source bitmap test is the
  larger part at scale (SF300 65536: 13.3 s without it), the row-lookup sparse levels add 5-13% (SF10 65536 773 ->
  684 ms, SF300 13.2 -> 12.3 s). Divisor 16 (active < V/16 takes the sparse path) beats 64 by 5-10% at the
  16384-pair points, 256 is worse: adopted as its own option `sparse_level_divisor` (the per-source kernel keeps
  `sparse_frontier_divisor` = 64). Prefetch neutral (default 0). The bitmap test pays even for a single SF100 batch
  (2048 pairs: 526 vs 554 ms), so its rule is the size of one working set (> budget / 16 = 32 MB) rather than the
  scheduler's regime; recorded as `bitmap_filter` and `sparse_level_divisor` in the strategy string. Headline after
  W31 steps 2-3 (index, 65536 random pairs): SF10 0.68 s (was 2.6 s on 25 Oct), SF100 5.8 s (was 16.9 s), SF300
  12.3 s (was 55 s). Pending: ramp-start check and activity profiles at SF10 / SF300 (lunch chain); commit.
- 27 Oct (noon): ramp-start check after the explore changes (`microbench_ramp8_sf100/300.out`, 3 repeats): SF300
  adaptive default = per-batch events on both routes (index 12.25 vs 12.13 s, build 20.3 vs 20.3 s at 65536 pairs);
  SF100 per-batch ahead again (index 5.33 vs 5.86 s, 16384 pairs 1.58 vs 1.93 s; build 8.13 vs 8.60, 2.43 vs 3.46
  s). With 8 batches both schedulers run all 8 concurrently, so the 25% gap at 16384 pairs is not the window; to
  isolate (fixed 8x32 grouped vs per-batch, phase timings). Activity profiles: SF10 waves reach level 17, SF300
  level 26 (19 of 26 levels under 2% active); dense core at levels 3-7 at every scale factor.
- 27 Oct (early afternoon): the SF100 scheduler gap isolated by alternating the variants at 16384 pairs: adaptive
  default 1.69 / 1.76 s, fixed 8 groups x 32 pooled tasks 1.50 / 1.53 s, per-batch events 1.57 / 1.52 s. The
  default's strategy string showed 8 working sets of 41 MB (332 MB, under the 512 MB budget), so the regime rule
  said cache resident and gave each group its own 4 threads; pooling is what the point wanted. The two decisions
  are now separate: own threads only while one working set is <= budget / 16 (32 MB; SF10's 13 MB), pooled tasks
  otherwise (`tasks` in the strategy string); the window starts at all groups while the total fits the budget and
  ramps from 16 otherwise (fixed 8 / 16 / 32 groups are within 2% at SF100 and SF300 after the explore changes;
  the ramp from 8 cost 5%). Fixed 32 x 32 equals per-batch events exactly (5.16 s), so the grouped mechanism has no
  inherent cost. Working-set sizes as the engine computes them from the index dictionary (vertices with edges):
  SF10 13 MB, SF100 41 MB, SF300 about 110 MB per group; earlier notes quoting 86 / 225 MB used person counts
  (68.7K / 473K / 1.19M persons; 1.84M / 18.7M / 55.7M knows edges).
- 27 Oct (afternoon): final scheduler default verified (`microbench_final_sf*.out`, 3 repeats, both routes, 2048 /
  16384 / 65536 pairs, every point agreeing, no errors). Default vs per-batch events, index: SF10 0.68 vs 1.12 s
  (1.64x), SF100 5.20 vs 5.20 s, SF300 12.33 vs 12.37 s; build: SF10 0.91 vs 1.56 s (1.70x), SF100 8.24 vs 8.09 s
  (0.98x), SF300 20.3 vs 20.3 s; 2048 and 16384 pairs within 3% everywhere. W31 steps 2 and 3 closed: one
  scheduler at every scale, equal to the best fixed shape where it is not better. Headline, index route, 65536
  random pairs: SF10 0.68 s, SF100 5.20 s, SF300 12.3 s (25 Oct archive: 2.6 / 16.9 / 55 s). Next: W32 partition
  geometry microbenchmark (option `partition_vertices`, harness group `partitions`, one index per geometry).
- 27 Oct (afternoon): W32 partition geometry measured (`microbench_partitions_sf10/100.out`, 3 repeats, option
  `partition_vertices`, one index per geometry). Partitions at SF10 / SF100: default 2 x threads = 64 / 64;
  4096-vertex 17 / 116; 8192 9 / 58; 16384 5 / 29; 32768 3 / 15; 65535 2 / 8. Index route, 65536 pairs: SF10 675
  -> 387 ms (65535-wide, 1.74x), SF100 5.28 -> 3.45 s (1.53x); sources x all 1024: SF10 228 -> 79 ms (2.9x), SF100
  2.37 -> 1.11 s (2.1x); build route the same direction (SF100 8.28 -> 4.30 s, 4.09 -> 2.18 s). The cost: a
  single-batch lane query gets its parallelism from the partitions, so 2048 pairs go SF10 103 -> 262 ms, SF100 528
  -> 1100 ms (2-2.5x slower); 4096-vertex partitions are slower than the default everywhere at SF100 (more visit
  re-reads, no more parallelism). Both routes fix the geometry before the pair shape is known (the build route
  radix-partitions edges as they arrive, the index at CREATE INDEX), so the choice cannot follow the query. W32
  step 2: decouple a batch's parallelism from the partition count with (partition, destination sub-range) explore
  and check tasks when a level has fewer partitions than workers, then default to the coarsest geometry (65535
  vertices per partition). Default unchanged until then.
- 27 Oct (late afternoon): W32 step 2. Destination sub-range tasks: when a query's batches x partitions leave
  threads idle (the scheduler's hint threads / (partitions x batches)), each partition's destination range is split
  into sub-ranges and explore / check tasks are (partition, sub-range) pairs with disjoint writes; the build's radix
  sort now orders every row's destinations (two LSD passes on the 16-bit local destination before the source
  passes) so a sub-range task binary-searches its slice of a row instead of scanning the row. Two bugs on the way: the
  group scheduled its own worker count while the batch had sized its arrays for the partition count (out-of-bounds
  writes, one failed test), and the first rule split every batch of a 32-batch query. SF100, 1 repeat, 8 partitions
  vs the 64 of the thread rule: index 2048 pairs 531 -> 816 ms (1.54x slower; 1.09 s without sub-ranges), 16384
  pairs 1.42 -> 0.99 s, 65536 5.12 -> 3.34 s, sources x all 2.27 -> 1.05 s; build 682 -> 927 ms, 2.25 -> 1.34 s,
  8.11 -> 4.28 s, 3.91 -> 2.14 s. The single-batch penalty that remains is inherent to the geometry (every task
  reads every row header and visit line of its partition); it is the price of 1.5-2.2x on the set-oriented shapes
  and the per-source kernel, which is the paper's thesis. Default now 65535 vertices per partition
  (`partition_vertices`; <= 0 is the thread rule, microbenchmark `threads_rule_partitions`). Verification at SF10 /
  SF100 / SF300 with fresh indexes follows.
- 27 Oct (end of afternoon): W32 closed. Default geometry: 65535 vertices per partition with a floor of eight
  partitions (SF10 8, SF100 8, SF300 19 instead of 64); the per-source kernel's dense sweep splits a partition's
  rows between workers when partitions < workers (discovery is a compare-and-swap, so row ranges are safe), the
  lane kernel splits destination sub-ranges with rows sorted by destination. Verification vs the thread rule
  (`microbench_floor_sf10/100.out`, `microbench_coarse_sf300.out`, 3 repeats), "faster" / "slower" of the default:
  index 65536 pairs SF10 1.48x faster (446 vs 658 ms), SF100 1.51x (3.43 vs 5.18 s), SF300 1.21x (10.0 vs 12.2 s);
  16384 pairs 1.23x / 1.53x / 1.16x faster; 1024 sources x all 2.07x / 2.09x / 1.28x faster (112 ms, 1.11 s, 3.97
  s); 1 pair and 1 source level (3-10 ms, 18 vs 15 ms at SF100); 128 and 2048 pairs (one batch) 1.3-1.6x slower
  (SF100 2048: 831 vs 507 ms). Build route: 65536 pairs 1.64x / 1.92x / 1.56x faster, sources x all 1.78x / 1.84x /
  1.45x faster, 2048 pairs 1.25-1.4x slower, 1 pair and 1 source 1.1-1.35x slower because the per-query CSR build
  sorts one task per partition (W32 step 3, open: a parallel per-partition sort would remove that). The single-batch
  penalty is inherent to coarse partitions (every task reads every row header and visit line of its partition) and
  is the price of the set-oriented gains; the `partitions` group documents the trade-off. Headline, index route:
  SF10 65536 pairs 0.45 s, 1024 sources x all 0.11 s; SF100 3.43 s and 1.11 s; SF300 10.0 s and 3.97 s.
- 27 Oct (evening): freeze preparation. Dead option `task_size` removed (`1cc48dc2`); `repro/environment.sh` records
  every operator option default from the built extension (`repro/ENVIRONMENT.txt`); switches document gets a terms
  section (shape classes by counts and kernel; every ratio with its direction). Soak of today's changes on the shapes
  the microbenchmarks did not cover, DuckPGQ only, SF10 and SF100 (`~/sweep/run_soak.sh`, log `~/sweep/soak.log`):
  sweep-pairs and ldbc-queries with the counts compared against the archived CSVs (`compare_counts.py`), the index
  group (reverse side, same destination), update-run sssp and point-to-point (190 x 2000) and update-concurrent with 4
  readers. Tag `eval-freeze-rc1` and the frozen rerun follow a clean soak. Left for after the paper's numbers, with
  reasons: W32 step 3 (parallel per-partition sort; build route single searches 1.1-1.35x slower than the thread
  rule), the learned scheduler window per graph (changes no number), W34 locality ordering (unmeasured), W28 step 4.
- 27 Oct (evening): soak clean (`~/sweep/soak.log`, build `1cc48dc2`, 9 minutes): SF10 and SF100 sweep-pairs (44
  points each) and ldbc-queries (60 points each) agree with the archived counts, 0 mismatches; index group (reverse
  side, same destination) 6 points agree; update-run sssp and point-to-point, 190 x 2000, verified with 0 mismatches
  on build, index_auto and index_nofold; update-concurrent 4 readers 7696 events, 190 commits, 0 mismatches, 0
  errors (index query mean 15.5 ms, build 25 ms, commit 32 ms). The repro matrix's microbench step now also runs the
  `memory`, `partitions` and `scheduling` groups (SF300 scheduling on the index route). Ready to tag
  `eval-freeze-rc1`.
- 27 Oct 15:07 UTC: tag `eval-freeze-rc1` (`7e9778c0`); frozen rerun started (`repro/run_all.sh`, log
  `repro/logs/run_all.out`, one `.done` marker per step). Every benchmark index was dropped beforehand so the run
  builds them under the tagged geometry; containers up (Memgraph 3.14.0, FalkorDB 4.2.2, Neo4j 5.26.32 Enterprise
  with GDS 2.13.14). Expected about 3.5 days; nothing else runs on the machine meanwhile. Afterwards:
  `./repro/collect.sh`, commit `repro/results` and `paper/`, compare with the 25 Oct archive.
- 27 Oct (paper): after the frozen sweep on eval-freeze-rc1, verify every number in the paper against the sweep's
  tables, figures and CSVs and make the text cite its source; replace the laptop numbers in Section 3. Checklist in
  `paper/NOTES.md` under "TODO after the frozen-commit sweep".
- 28 Oct: frozen run steps 1-6 done (sweeps and LDBC at all three scale factors, 20 h, no errors, every point
  agreeing). Decided: the LDBC table and figure report medians (the baselines' first repeats are cold: Kuzu IC13 at
  SF300 mean 186 ms vs median 51 ms, Memgraph BI20 at SF10 578 vs 275 ms; DuckPGQ medians equal its means because
  every query runs once untimed in its process). To do after the run, together with `collect.sh`: `ldbc-queries-table`
  and `ldbc_figure` on medians, raw rows unchanged.
- 28 Oct (afternoon): the author's audit of the frozen commit found index bugs (tests in `4bad0c97`, merged here as
  `05f80f7f`, failing on rc1): (1) fold order, an older transaction folding after a newer one installs the older
  epoch as newest and compaction drops entries only the newer one covered; (2) row-id reuse after a failed commit,
  a reverted append's log entry becomes visible once the row id is reused by a committed row; (3) two readers that
  differ only in a fully deleted change group share a cached snapshot (the cache key was the newest visible group,
  and a fully deleted group is decided per row); plus two performance notes, duplicate overlay edges for a snapshot
  on the newest epoch while the older one is retained, and a tombstone for a row still in the log. Decision: the
  rc1 run continues (none of these touch the read path with an empty log); fixes written in the working tree,
  unbuilt until the run ends: Fold skips when the newest epoch is not older than the folder's view; Append marks a
  reused row id's previous entry DEAD (invisible, excluded from folds, dropped by compaction and serialisation);
  the snapshot skips log entries its epoch already contains; the cache key hashes every per-entry visibility
  decision. Then build, suite incl. the three new tests, tag `eval-freeze-rc2`, rerun the full matrix (about 1.5
  days); rc1 serves as the validation set. The author's paper commits (sections audited against the frozen commit)
  came in with the same merge.
- 29 Oct (morning): rc1 matrix finished 28 Oct about 23:00 UTC (35 steps, 32.4 h of step time, every step exit 0,
  every point agreeing); `collect.sh` run, archive, figures and tables committed (`7c65bed0`). Index fixes built and
  tested: 95 test cases pass including the three audit tests (`2517ebc2`); soak on the fixed build: update-run
  (190 x 2000, 0 mismatches on all three configs, index query mean 18-23 ms, commit 15 ms), update-concurrent 4
  readers (7834 events, 0 mismatches), read-only spot check equal to the rc1 counts. Tag `eval-freeze-rc2`; the full
  matrix reruns on it (rc1 is the validation set: every read-only number should reproduce within noise).
- 29 Oct: two DuckDB-native baselines added to the matrix (author's request): `duckpgq_recursive` (WITH RECURSIVE ...
  USING KEY, shortest lengths by keyed minimum, depth cap 1000) and `duckpgq_scalar` (the CIDR 2023 UDF route:
  create_csr_edge / create_csr_vertex + iterativelength per pair). Driver `scripts/native_baselines_sweep.py` on top
  of the harness (kept outside `pathfinding_benchmark.py` while the rc2 matrix re-reads it per step; to be folded in
  after the run), same pair tables, repeats, timeout and CSV as `sweep-pairs`, the index route in the same sweep for
  the agreement check, no warm-up query for the native routes. Smoke at SF1: all 5 points agree across the three
  routes. Queued as `repro/run_native_baselines.sh`: waits for "matrix finished", then SF10 and SF100, random pairs
  and sources x all, 32 threads, 600 s, 3 repeats. Report: time per point and the first timed-out point per shape.
- 29 Oct: teaser figure gains DuckDB's recursive CTE (author's request), drawn in ink rather than a system colour
  as the in-engine reference, labelled at its timeout triangle ("DuckDB recursive CTE: > 600 s at 1k pairs" on the
  SF10 probe, 4 threads during the matrix: 128 pairs 15.8 s, 1024 pairs over 120 s; sources x all 128 in 13.6 s vs
  0.11 s on the index). The SF100 line appears once the native-baselines step has run after the rc2 matrix;
  `collect.sh` re-renders it. Caption in `paper/sections/introduction.tex` needs the recursive CTE sentence then
  (author's file). DuckDB version under test: v2.0.0-dev1 at submodule `45f4fdf3`, to be cited as the commit.
- 29 Oct (late morning): rc2 run stopped at 1.6 h (author's check): the rc1 SF300 single-source sample had no
  outgoing edge, so that point measured nothing (Memgraph 2 ms, Neo4j 141 ms there); the SF10 single pair has no
  path (valid, the text says so); the LDBC table and figure now use medians (the author implemented it); result files
  are ordered by the run time in the file name, not by modification time (the author's fix; the last such sort in the
  updates figure fixed here). Changes for the restart: multi-source samples require an outgoing edge
  (`ensure_multi_source_table`, deterministic hash order kept), the multi-source tables, their exports and every
  benchmark index dropped at all scale factors; the two DuckDB-native baselines are regular harness systems
  (`duckpgq_recursive`, `duckpgq_scalar`, class `DuckPGQNativeSystem`) with a `native` step in `run_all.sh` (SF10 and
  SF100 with the index route for the agreement check); table names "DuckDB recursive CTE" and "DuckPGQ 2023 UDFs".
  Smoke at SF1: all points agree across the three routes. Sources identical to rc2; tag `eval-freeze-rc3` on the
  harness state; full matrix restarted.
- 29 Oct (midday): rc3 stopped minutes in for the author's list. In the tree now: medians in the sweep tables, the
  figures and the teaser (`load()` summarises repeats by the median; the harness printers too; the LDBC table stays
  median per parameter set, mean over sets); `fixed-costs` subcommand and matrix step (database file size, CSR index
  build time x3 and bytes per edge from the new `duckpgq_csr_index_size`, every baseline's fresh load time and store
  size: Kuzu database file, Memgraph process resident memory, FalkorDB graph memory, Neo4j store directory after a
  checkpoint; SF1 smoke: index 11.9 B/edge, Kuzu 104, FalkorDB 42, Neo4j 33 B/edge); per-row visibility switch
  `duckpgq_csr_index_change_groups` (false decides every logged row by its own row version) with the update-run
  configuration `index_per_row` for the per-row cost claim; the unpaced concurrent writer step (4 readers, pause 0);
  Section 3 switches as the microbenchmark group `section3` (1 pair with and without the per-source kernel, 20
  sources x 200 destinations as the `all_pairs` shape with source grouping on and off, paths vs lengths through
  `shortestpathoperator`, all agreeing at SF1). MAGE: the Memgraph image's query modules (community detection,
  PageRank, node2vec, text and vector search) include no shortest-path procedure; the built-in BFS the harness uses
  is Memgraph's path operator. Sources: one new option and one new function (95 tests pass). Tag `eval-freeze-rc4`,
  full matrix restarted.
- 29 Oct (afternoon): lane-per-source MS-BFS waves (author's diagnosis of BI19: 1.4K sources x 1.7K destinations at
  SF300 ran 1.4K single-source searches, Neo4j's work in parallel; one lane per pair would need 4.6K waves). New
  kernel `LaneWaveState` on the lane kernel's explore and check phases (virtual hooks `DetectReached`,
  `MarkUnreachable`, `StartNextWave` in `IterativeLengthState`; finished lanes are masked out of `next` in the check
  phase, Then et al.): a wave is up to 512 source groups, one lane each, with the group's destination list; after
  every check phase a lane records the level of newly reached destinations and stops when none is left; groups in
  lane mode keep a destination-distance map instead of the per-vertex arrays. Rule: lengths, more groups than the
  few-sources limit (`experimental_path_finding_operator_lane_waves`, default true; `source_group_kernel` and
  `lane_waves` in the strategy string). 96 tests pass (new `path_finding_lane_waves.test`). BI19 on the index, all
  counts equal to the rc1 archive: SF10 61 -> 15 ms (4x faster), SF100 3.6 s -> 252 ms (14x faster), SF300 30.6 s
  -> 1.6 s (19x faster; Neo4j 46 s, so 29x faster than Neo4j instead of 1.5x); build route SF300 39.4 -> 2.6 s.
  Section 3 microbenchmarks (`section3` group, 1 repeat): 20 sources x 200 destinations on the index SF10 20 ms lane
  waves vs 13 ms per-source searches (1.5x slower at this size) vs 86 ms lane-per-pair; SF100 79 vs 91 ms (1.15x
  faster) vs 509 ms; one pair on the index: per-source kernel 4 / 9 ms vs lanes 13 / 45 ms (SF10 / SF100); paths
  vs lengths at 2048 random pairs: 3.6x / 4.5x slower (index), 3.9x / 5.3x (build). Tag `eval-freeze-rc5`, matrix
  restarted.
- 29 Oct (evening): W30 brought forward (author's request before the rc5 matrix restarted; rc5 stopped after its
  three fixed-costs steps). Three Graphalytics graphs join the matrix: cit-Patents (3.77M vertices, 16.5M edges,
  directed, 55% of the vertices have an outgoing edge, 86% an incoming one), graph500-24 (8.87M vertices, 521M
  directed edges after symmetrising the undirected generator output, hubs) and datagen-8_4-fb (3.81M vertices, 539M
  directed edges, dense LDBC family); download and DuckDB materialisation took four minutes in total
  (`prepare --graphalytics-datasets`, `repro/prepare.sh`). Harness: a benchmark target is an LDBC scale factor or a
  Graphalytics dataset (`--dataset` on `sweep-pairs`, `microbench`, `fixed-costs`; `sf_name`/`db_path` dispatch,
  the Graphalytics databases carry the LDBC table names so every driver and baseline loader runs unchanged, an empty
  update log stands in for the LDBC one). Sampling (author's rule, all targets): sources are drawn from the vertices
  with an outgoing edge and destinations from those with an incoming edge, deterministic positions in the candidate
  lists, so the LDBC random-pair tables change too (15% of SF10 persons have no outgoing knows edge); the cached pair
  exports and Kuzu snapshots were removed and rebuild on first use. Hop bounds: LDBC keeps `..30`; on the
  Graphalytics graphs the Cypher systems run unbounded and Kuzu's cap (a binder error above 30) is lifted per
  connection with `CALL var_length_extend_max_depth=1000` (`kuzu_connect`). `sweep-pairs` prints the graph's
  sampling populations and the reachable fraction per point; the table printer adds a reachable-pairs row and
  vertices reached per source. Matrix subset `graphalytics` in `run_all.sh`: fixed costs and the full sweep plus the
  32-client pass on cit-Patents for every system (16.5M edges, every baseline loads in minutes: Kuzu 2 s, Neo4j 282 s),
  DuckPGQ and Kuzu on the two large graphs, the scheduling microbenchmark on graph500-24 (index route; one wave's
  working set, 192 B x 8.87M vertices = 1.7 GB, is three times the 512 MiB budget, so the adaptive scheduler starts
  in its memory-bound regime). Figure `graphalytics` (plot script, two shapes x three graphs) and the archive
  directories `repro/results/graphalytics_*`.
  Smoke on cit-Patents (1 repeat, 300 s timeout): DuckPGQ index and Kuzu agree on all 5 points; 1024 random pairs
  index 0.60 s vs Kuzu 40.1 s (67x slower than the index); 16 sources x all: index 46 ms, Kuzu 76 ms. Two findings
  for the writing: (1) even with the edge-aware sample 0.0% of the random pairs are reachable on cit-Patents (a
  citation DAG: a source reaches about 2200 vertices, 0.06% of the graph; LDBC random pairs are 34-38% reachable at
  every SF), so the random-pairs shape there measures exhaustive searches without early termination; the sources x
  all shape does reach the deep levels (16 sources: deepest level 19, median 7, p99 16). (2) The lane kernel has a
  fixed cost per batch proportional to the vertex count: 128 unreachable pairs take 0.29 s on the index (strategy
  `grouped_working_sets_mb=346`, user 0.35-0.5 s and sys 0.2 s for a 0.29 s wall, so a serial allocation and first
  touch of the working set, not memory bandwidth; the same with sparse levels or the frontier bitmap off), Neo4j's
  bidirectional shortestPath answers the same 128 pairs in 24 ms; with one thread the 128 pairs take the same
  0.33 s, and 1024 pairs 0.60 s (one batch, user 1.8 s). Neo4j's
  sources x all form (one shortestPath per destination over 3.77M vertices) takes 30 s per source and times out at
  16 sources. Candidate operator fix after the freeze: pool or lazily touch the per-batch working sets (W31 follow-up).
- 29 Oct (late evening): the author's second list before the relaunch: measure where the index matters, two code
  changes, and two lane-wave points. Done in the tree:
  (1) Lane waves through the worker-group controller (author's point 1): `AppendGroupedKernelEvents` builds the
  controller for a list of lane-kernel states, the MS-BFS batches of a pair list or the waves of a source-grouped
  query, so the window bounds live working sets and the workers per group the tasks (strategy keys `wave_*`;
  `grouped_batches=false` keeps one event per wave as the microbenchmark baseline). BI19 index: SF10 15 -> 17 ms
  (noise), SF300 1.74 s before, see (3) for after. The serial destination check (point 2) is 0.08% of the BI19 SF300
  samples, about 23 ms per run; left as is.
  (2) Single pair at SF300 over the index: the harness's 9-10 ms is the search, not the setup. In one process the
  time per pair ranges 3-17 ms by pair (a 3-4 hop frontier expansion on a 1.19M-vertex, 55M-edge graph; profile:
  Relax 25%, ExplorePartition 21%, ExpandVertex 18%, frontier emplace_back 16%, memset 2%, Clear 2%), so reusing the
  per-source arrays would gain a few percent; Neo4j's 2 ms comes from its bidirectional search. An *empty* search (a
  source without outgoing edges: no dictionary entry, distinct sources 0, so the MS-BFS lane kernel ran) cost 66 ms:
  a serial memset of the 229 MB working set at allocation and again in `Clear()` at the end of the batch; on
  cit-Patents (724 MB) that was the 0.29 s fixed cost of 128 pairs. Fixed: `BFSWorkingSet::Zero` zeroes in parallel
  (one thread per 8 MB), the last wave of a batch marks the set dirty instead of clearing it and the next batch that
  attaches it zeroes it (`HasNextWave`), `FillSeen` fills the seen mask in parallel. Index route after: SF300 empty
  pair 66 -> 6 ms (11x faster), 65536 random pairs 9.2 s (rc1 10.1 s), BI19 1.74 -> 1.26-1.30 s (1.35x faster);
  cit-Patents 128 pairs 0.29 -> 0.056 s (5x faster), 1024 pairs 0.60 -> 0.115 s; SF10 65536 pairs 0.33-0.43 s.
  (3) One snapshot per commit (author's point 2): the profile of 16 readers at SF10 shows BuildSnapshot at 1.4%
  and the DuckDB scheduler and mutexes at about 45% (short queries, CPU contention); at SF300 the duplicated work is
  elsewhere: `ResolveTombstonePositions` scanned all 55M epoch row ids after every commit with deletes, outside the
  lock, so every reader repeated it: 46% of all CPU with 16 readers. Tombstones now carry the deleted edge's keys
  (TryDelete evaluates the key expressions as Append does) and resolve by lookup: dictionary ids, the destination's
  partition, the source's sparse row, the row id among its edges; entries loaded from storage keep the scan. SF300,
  16 readers, 20 commits, index route: mean query 166 -> 69 ms (2.4x faster), p99 359 -> 122 ms, commit 178 -> 101 ms;
  tombstone and snapshot work 0.19% of the CPU. update-run SF10 (30 batches, 4 configs) agrees on every step.
  (4) Found on the way: an undirected index suppressed only one direction of a deleted epoch edge (the old scan kept
  one position per row id; the mirrored edge stayed traversable). Fixed with `mirror_tombstone_positions`; new test
  `csr_index_undirected_delete.test`.
  (5) Measurements added to the matrix: `throughput` subcommand and `run_all.sh throughput` (driver mode
  `--mode throughput`: C clients run single-pair queries round robin over the 1024 random pairs for 20 s, index
  against build, clients 1 2 4 8 16 32, SF10/100/300; W35); SF10 smoke with 4 clients: index 1594 q/s at 2.4 ms
  median vs build 169 q/s at 23 ms (9.4x more queries per second). Concurrent readers at SF100 (100 commits) and
  SF300 (60 commits) with 1, 4 and 16 readers (the SF300 update log is staged from the generator's batches). Figures
  `concurrent` (readers vs latency per SF) and `throughput` (clients vs queries per second per SF) in the plot script.
  Section 6 should open with the one-thread result (index 6x faster under updates), the author's text.
- 29 Oct (night): simplification of the kernel choice (author's trace of both routes; "section 3 is hard to read
  because of the different modes and schedulers"). Lengths now always group by source: a few distinct sources (the
  few-sources limit, 16) run the per-source frontier kernel, more run as MS-BFS waves of one lane per source with
  its destination list, scheduled by the worker-group controller like any batch list. The ratio threshold
  (`source_group_ratio`: pairs >= 4 x distinct sources) is gone; `source_group_ratio <= 0` keeps the former
  one-lane-per-pair batches as the microbenchmark baseline (`no_source_grouping`; the push-pull and bidirectional
  variants still use them). The group settings are read once per query (`SourceGroupedIterativeLengthState::Settings`,
  65536 groups used to cost about 300,000 setting lookups). Measured first (operator phase timings): the serial
  grouping pass is 6 ms for 65536 random pairs at SF10 and 27-32 ms for BI19's 2.56M pairs at SF300, so it stays
  serial; the result scatter of the grouped path, however, ran on one thread (`MaxThreads` 1 for every mode but
  reach): 406 ms of BI19's 1.3 s were 2.56M distance-map lookups. The pair modes' result scan is now parallel (the
  source threads claim output chunks with `fetch_add`). A/B on the index, 65536 random pairs, grouped waves vs the
  former lanes per pair: SF10 0.40-0.46 vs 0.44-0.46 s (neutral), SF100 3.02 vs 3.28 s (1.09x faster), SF300 9.2 vs
  9.65 s (1.05x faster); build route SF10 0.55 vs 0.56-0.59 s. With the parallel scatter: BI19 SF300 1.3 -> 0.92-1.07 s
  (1.3x faster), 65536 pairs SF10 0.44-0.46 s, SF300 9.15-9.29 s. Section 3 microbenchmark at SF10 (1 repeat, index):
  2048 random pairs 57 ms grouped waves vs 115 ms lanes per pair (2x faster) vs 386 ms per-source searches; 20 x 200
  all pairs 16 ms (waves) vs 62 ms (lanes per pair) vs 13 ms (per-source); every configuration agrees. 97 tests pass;
  update-run SF10 (20 batches, 4 configs) agrees on every step. Scheduler switches act on the waves (`wave_*` keys).
  The matrix is NOT restarted: the author asked to hold the sweep until told, clean up, and use rc1's results
  meanwhile. Tag `eval-freeze-rc7` marks the state.
- 29 Oct (night, 2): bounded memory for per-source searches (author's request; paths and reach always run on the
  per-source kernel and used to allocate every search's per-vertex arrays up front and keep them until the scatter).
  (1) A search extracts what its pairs need when it ends and frees its arrays: lengths, the distances of its
  destinations (`target_distance`, as lane mode); paths, the path list of every reached destination (dense ids,
  mapped to keys at the scatter); reach, the reached (vertex, distance) entries at 8 bytes each. Destinations are
  registered for every length search now (the early-termination switch only decides stopping). (2) Arrays are
  allocated in Start and the searches run in rounds (`SourceSearchQueue`, `SourceSearchRoundKernel`): at most
  budget / (vertices x 13 B, 25 B for paths) in flight, at least one and at most the thread count, the threads
  divided over them rounded up (18 searches of one worker left 14 cores idle: BI19 paths SF300 63 s; with 2 workers
  33 s). `experimental_path_finding_operator_source_search_rounds = false` keeps the former behaviour; strategy keys
  `source_search_mb`, `source_search_rounds`, `source_search_workers`. (3) New test
  `path_finding_source_search_rounds.test` (100 sources x 40 destinations with paths and 100 sources x all reach,
  budgets of 1 and 3 searches in flight, equal to the unbounded run and to the pair-mode lengths); 98 tests pass.
  Measurements (index route, one process each, peak RSS of the process):
  | query | rc7 | rc8 |
  | BI19 returning paths, SF300 (2186 sources, 2.56M pairs) | 71.9 GiB, 37.7 s | 5.6 GiB, 33.1 s (12.8x less memory, 1.14x faster) |
  | BI19 returning paths, SF100 (884 sources, 420k pairs) | 12.0 GiB, 5.24 s | 1.6 GiB, 4.13 s (7.6x less, 1.27x faster) |
  | 1024 sources x all (reach), SF300 (530M reached entries) | 19.4 GiB, 5.24 s | 7.8 GiB, 4.08 s (2.5x less, 1.28x faster) |
  | IC13 single pair, SF10 | 0.19 GiB, 4 ms | 0.19 GiB, 4 ms |
  | 16 sources x 64 destinations (lengths, per-source kernel), SF10 | 0.20 GiB, 9 ms | 0.20 GiB, 10 ms |
  | 2048 random pairs (lengths, lane waves), SF10 | 0.26 GiB, 41 ms | 0.21 GiB, 41 ms |
  Neo4j's BI19 at SF300 (rc1, parameter set 1) is 53.6 s with its shortestPath materialising a path per pair.
  Tag `eval-freeze-rc8`; the sweep stays on hold.
- 29 Oct (night, 3): Neo4j comparison for the rc8 numbers (SF300 reloaded into the container, 885 s + 36 s for the
  city attributes; BI19 parameter set 1, cities 1425 -> 1303): the harness form (shortestPath per pair, count and sum
  of length) 48.3 / 48.4 s, with the paths materialised (sum of size(nodes(p))) 49.4 / 48.5 s, same counts
  (2376182 paths, 8254011 edges; 10630193 path nodes); the container stays at 21.04 GiB throughout (JVM heap 16 GB
  reserved, page cache 16 GB: the per-query memory is invisible from outside, the heap is preallocated). Against
  DuckPGQ rc8 on the index: paths 33.1 s at a 5.6 GiB process peak (1.5x faster than Neo4j), lengths 1.0 s via lane
  waves (48x faster). Neo4j cannot run the reach shape at scale (SF300: 16 sources x all timed out at 600 s, one
  shortestPath per destination).
- 30 Oct: W36, the index's case (the reviewer session calls the CSR index the paper's weakest point: it saves the
  22-264 ms build, ties the build route under updates at 32 threads at SF10 and with 16 readers at SF10, and wins
  clearly only on one thread and on single queries at SF300). Probes on the rc8 build, machine idle, SF300 unless
  stated, index route against build-per-query route:
  (1) Single-pair throughput (driver `--mode throughput`, 10 s per point): index 61 / 202 / 289 / 323 q/s at 1 / 4 /
  16 / 32 clients (median 16 / 19 / 50 / 86 ms); build 3.5 / 4.7 / 5.5 / 6.0 q/s (median 0.29 / 0.85 / 3.7 / 5.8 s):
  17x more queries per second at one client, 54x at 32. The build route saturates at 6 q/s because every query's
  build takes all cores for 264 ms; the index route saturates the CPU at about 90 ms of CPU per single-pair search
  (355 q/s bound). Capping the workers per query to threads / clients does not move it (290 q/s at 32 clients), so
  the per-source search itself is the cost there, not scheduling. (2) 16 readers under a writer committing 2000
  operations every 200 ms (20 commits): index 73 ms per query (p99 118 ms), build 3.7 s (p99 6.0 s), 51x faster;
  the writer's commits 158 ms with index readers vs 604 ms with build readers (each build scans the table); process
  peak 5.9 GiB vs 13.3 GiB (one shared snapshot vs a transient CSR per query). (3) One single-pair query: index
  28 ms, build 284-323 ms; process peak 4.1 GiB (index) vs 2.5 GiB (build): the loaded index costs 3.0 GiB of RSS
  against 610 MB accounted by duckpgq_csr_index_size (duckdb_memory() sees 4 MiB; the index lives in std::vectors);
  LoadFromStorage apparently buffers the serialised form and the deserialised structures at once and the allocator
  keeps the peak. (4) Already in the archive: under updates at SF100 (one source to 1024 destinations after each of
  150 commits of 10000 operations) index 114 vs build 143 ms per query and commits 148 vs 218 ms; at SF10 on one
  thread 22 vs 135 ms.
  What this says: the index pays off where the build is paid per query and multiplies with load (throughput,
  concurrent readers, writer latency, memory under concurrency), and for short queries; for one heavy query the
  traversal dominates on both routes, which the paper should say plainly. Section 6's index part should open with
  (1) and (2) once the rerun (W35 steps) reproduces them.
  Candidates, ranked: (a) writing: lead with throughput and the 16-reader numbers, state the single heavy query
  honestly; (b) RSS of the loaded index: stream LoadFromStorage block by block, avoid the double buffer, release the
  serialised buffer before building the partitions, malloc_trim after the load; target RSS within 1.3x of the
  accounted bytes, then report bytes per edge as RSS; (c) compressed row ids (8 of the 11 B/edge; row ids are
  near-sequential per partition: delta or bit packing would bring the index to about 5 B/edge; they serve tombstone
  resolution and path edge ids only); (d) lazy per-partition load on first touch for the cold first query (0.47 s at
  SF300, more than one build); (e) fold latency at SF300 (a fold rebuilds and persists, about the 4.6 s of CREATE
  INDEX) is a p99 spike for the reader that triggers it: measure in the rerun's update steps, keep the background
  fold as future work; (f) not the index: a bidirectional single-pair search would cut the 90 ms of CPU per
  single-pair query on both routes. (a) and (b) before the camera-ready; (c) and (d) if time allows.
- 2 Nov: W36 follow-up on the rc8 build, SF300 unless stated. Checks first: the matrix has the throughput step at every
  scale factor and the concurrent readers at SF100 and SF300 (`repro/run_all.sh`); the random single pair on the
  directed index takes 3-9 ms (frozen run 9 ms) and 16 ms on the undirected index, the IC13 parameter pairs 25 and
  37 ms (frozen run 28 ms): the 28 ms "single pair" of the 30 Oct entry was IC13, nothing got slower since rc1.
  The 3.0 GiB of RSS against 610 MB accounted (30 Oct) was not the staging buffer (glibc memory, mmapped, returned at
  free; forcing glibc to return everything changed nothing). Two causes: (1) `BindIndexes` binds every index of the
  table and `CSRIndex::Create` deserialized eagerly, so a query on the directed index also loaded the undirected one
  (610 + 1217 MB, both accounted exactly by `duckpgq_csr_index_size`); (2) the FixedSizeAllocator loads every block it
  hands out through the buffer manager (jemalloc) and keeps them until it is destroyed, and jemalloc keeps the freed
  pages dirty for its decay period: 1.2 GiB of RSS over the indexes (RSS 1.89 GiB with dirty_decay_ms=0, 3.10 GiB
  with the defaults, 1.89 GiB again after 20 s idle with `allocator_background_threads`). Fix (this commit):
  `DeferLoad` keeps the storage info and `EnsureLoadedLocked` deserializes on the first Snapshot, Append, TryDelete,
  Fold, stats or checkpoint (DuckDB's `GetInMemorySize` accounting returns the serialized size without loading); the
  block copy runs in rounds of max(8 x threads, 256) blocks, each round with a FixedSizeAllocator over its own
  blocks only (WAL replay, whose transient handles Init moves out, keeps one round); `Allocator::FlushAll()` (jemalloc
  purge + malloc_trim) after the load. Measured: RSS after one directed single-pair query 3.10 -> 0.73 GiB (accounted
  610 MB + 65 MB baseline), load peak (VmHWM) 4.28 -> 1.33 GiB; with the undirected index loaded as well 1.96 GiB
  (both accounted) and a 3.15 GiB peak. All 98 SQL test files pass. The cold first query at SF300 (page cache cold)
  was 6.1 s with 2.6 s of system time, i.e. the 1.3 GB read from the 250 MB/s volume; 0.47 s is the warm-cache figure.
  Fold latency (candidate e): `duckpgq_csr_index_fold_stats(table, index)` = 'folds=..;last_fold_ms=..;fold_ms=..';
  the concurrent driver appends it to its per-query stats column and `update-run` records `folds`, `last_fold_ms`,
  `fold_ms` per step, so the rerun's update steps report the fold a reader pays at SF100/SF300.
  Bidirectional single pair (candidate f): the marker had only the 3- and 4-argument forms, the index route needs the
  5-argument cache-only form; added. The existing kernel over the undirected index gives the right lengths but is
  slower on single pairs: SF300 128 ms against 18 ms (32 threads), 144-165 against 83 ms (1 thread); SF10 12-20 ms
  against 3-4 ms. Its cost is the eager per-query state (six bitset<LANE_LIMIT> vectors over all vertices, 384
  B/vertex: 457 MB zeroed per query at SF300, A3 was never fixed for this kernel), not the search: at SF10 on one
  thread the search itself takes 2-4 ms of CPU against about 25 ms for the per-source kernel, so the meet-in-the-middle
  traversal does roughly 10x less work on these 3-4 hop pairs. A fair single-pair number needs the bidirectional
  search on the per-source kernel's lazily zeroed working sets (and the reverse side, which the undirected index has
  and `WITH (reverse = true)` gives directed graphs); estimate for SF300: single pair from 18 ms towards 5 ms, i.e.
  Neo4j's range. Not started; decision pending. Row ids (candidate c) and lazy per-partition load (d) dropped for
  this paper per the 2 Nov review: state the one-time cold load next to the load time instead.
  Rerun: the deferred load changes the index route's memory and first-query figures, so the matrix needs a new tag
  (rc9) on this commit before it restarts; the three rc6 fixed-costs steps in `repro/logs` are stale and must be
  removed first.
- 2 Nov (afternoon): code-quality sweep (three read-only reviews, then three cleanup passes, all approved by the
  author except upstream-parity deletions). Operator (`8e76d751`): dead shortest-path kernel directory removed; working
  sets prepared by each kernel's own workers in a prepare phase instead of ParallelFor's raw std::threads inside kernel
  events; one bfs_benchmark.{hpp,cpp} for the benchmark plumbing copied into every kernel; ReachDetect/UnReachableSet/
  DepthBoundReached shared, so push-pull and bidirectional honour a hop bound; barrier-era members removed; scheduling,
  finalize and scatter code de-duplicated; a pre-existing overflow in the pull CSR build fixed (predecessors sized from
  the exclusive sum's last slot, which lacked the last vertex's count). Index (`8522b1c4`): dead version-1 load branch
  removed and the docs corrected (an unknown format rebuilds from the table); one partition (de)serializer for both
  sides; GetInMemorySize counts the reverse side, row buckets, mirror/reverse positions and the delta row index (SF300
  directed 609.6 -> 616.6 MB, i.e. 11.1 B/edge); tombstone scan follows the thread setting; shared lookups and named
  position arithmetic; partitioned_csr_cache renamed partitioned_csr_geometry. Planner (this commit): seven-BIGINT
  direct-endpoint route and four-argument csr_id+key markers removed (no callers), one mode table and an input-route
  enum, settings read once per query and registered from a table, marker bind data removed, test for the five-argument
  bidirectional marker. Kept for upstream parity: iterativelength2, iterativelengthbidirectional, reachability, the
  duckpgq_utils helpers, csr_creation's upstream lines. All 99 SQL test files pass after each pass; SF300 timings
  unchanged across the three passes (random pairs 1 / 1024 / 65536 on the index: 3-10 ms / 0.20 s / 8.8 s; 1024
  multi-source pairs 12 ms).
  Compiler flags, for the paper's SIMD sentence: DuckDB's build (`duckdb/scripts/architecture_flags.cmake`) compiles
  every benchmark binary with `-march=x86-64-v3 -mtune=generic` (GCC 11.5), i.e. AVX2: a 512-bit lane OR is two 256-bit
  instructions, not four 128-bit ones. The m7a's Zen 4 cores have AVX-512 (avx512f/bw/dq/vl); `-DNATIVE_ARCH=1` would
  give `-march=native`. The author decided (2 Nov) not to run a native build: the paper reports the x86-64-v3 build.
- 2 Nov (late afternoon): W36 numbers on the cleaned build (`b096d329`), SF300, machine idle. Throughput of single
  random pairs, 32 threads shared, 10 s per point: index 62.8 / 210 / 303 / 336 q/s at 1 / 4 / 16 / 32 clients
  (median 15.5 / 18.3 / 47.6 / 82.7 ms), build 3.7 / 4.8 / 5.4 / 6.2 q/s (median 273 ms / 853 ms / 3.4 s / 6.1 s):
  17x / 44x / 56x / 54x more queries per second. Sixteen readers under a writer (2000 operations every 200 ms, 20
  commits), one route per run: index 68 ms mean, 124 ms p99, commits 126 ms mean; build 3.6 s mean, 5.4 s p99,
  commits 883 ms mean: 53x faster per query, 7x faster commits; process peak 15.3 GiB for the build run.
  Two matrix problems found by these probes, both fixed in `repro/run_all.sh`: (1) the concurrent steps ran both
  routes in one driver run, so every reader alternated an index and a build query and the index was measured while
  the other readers saturated the cores with builds (shared run: index 142 ms per query, commits 846 ms; alone: 68 ms
  and 126 ms). Every concurrent step now runs one route (`--routes index|build`, step names carry the route; the
  figure script takes the newest file per reader count and kind). (2) At the default fold ratio 0.1 no fold happens
  at SF100 or SF300 in the matrix (120k log entries against 55.6M edges), so item (e), the fold latency, had no
  step: `concurrent_sf300_r16_fold` runs 16 index readers with `--fold-ratio 0.0005` (a fold about every 14 commits);
  the figure script excludes that file.
  The fold step found three index bugs (fixed, all 99 test files pass): (a) fold herd: every reader that saw the
  log past the ratio queued on the fold lock and, once its turn came, folded again if its bound was newer than the
  fresh epoch (12 folds of 3 s in a row, readers stalled 36 s); automatic folds now re-check the trigger under the
  lock and skip when another fold is running (`Fold(..., ratio)`, try-lock). (b) The trigger measured the raw log,
  which keeps the entries the retained older epoch still needs, so it stayed over the ratio until a second fold
  dropped that epoch (two folds per crossing); it now measures the entries the newest epoch does not account for
  (`PendingLogLocked`, counters recomputed by each fold). (c) Deleting a row that a fold had already pulled into an
  epoch only stamped its log entry, so readers on that epoch kept seeing the edge; the second fold had hidden this.
  `TryDelete` writes a tombstone for such rows (`csr_index_operator.test:105` caught it once the double fold was
  gone). Also: a reader outlived by two folds builds a private epoch instead of failing with "no snapshot for this
  transaction" (one reader hit it in the herd run).
  Fold latency at SF300 after the fixes (16 index readers, ratio 0.0005, 40 commits): 3 folds of 2.96 / 2.98 / 3.07 s
  (RebuildFromTable + BuildEpoch, about the 4.6 s of CREATE INDEX minus the persist); the folding reader pays it as
  query latency (max 3.1 s), the other readers no longer wait: mean 72 ms, p99 120 ms, 7 of 2326 queries over 1 s.
  The writer's commit that overlaps a fold takes about 3.2 s (CPU competition with the rebuild's 32 threads; the
  rebuild holds no index lock while scanning); commits otherwise 100 ms median. Process peak of the index run with
  folds 7.3 GiB (the rebuild's transient) against 15.3 GiB for the build route.
- 2 Nov (evening): the fold held a lock on the whole system. The folding reader kept the index entry's read handle
  (DuckDB `StorageLock`) for the 3 s table rebuild; the writer's next commit queued for the exclusive lock, and
  `StorageLock::GetSharedLock` makes every later reader wait behind a registered writer, so for the fold's duration
  no reader started a query (2.7 s gaps in the 16-reader probe) and the overlapping commit took 2.9 s (commit p99
  2881 ms). Fix (`RunFold`): the automatic fold moved from Snapshot into Resolve; the trigger and ordering checks take
  the handle briefly (`FoldDue`), the table scan and epoch build run with no handle on the entry
  (`BuildEpochFromTable`, static; the fold mutex is a shared_ptr so it outlives a dropped index), and the install
  takes the handle again for milliseconds (`InstallFoldedEpoch`, which re-checks the ordering and skips when the
  entry was rebound). `duckpgq_csr_index_fold` uses the same path with ratio 0. Probe after the fix (16 index
  readers, ratio 0.0005, 40 commits): query starts stay at 80-150 per second through each fold, commits 113 ms
  median, 542 ms max (was 2.9 s), three folds of 3.0-3.5 s paid only by the reader that triggered each (max query
  3.7 s, 3 of 2109 over 1 s), p99 274 ms (the fold's compaction and the first snapshot over the 44k-entry log that
  accumulated during the 3.5 s rebuild), peak 7.9 GiB. Figures and tables (`e75b816a`): `throughput_clients`
  (q/s and median-to-p99 bands), `concurrent` (median + p99 bands, commit latency row), `fold_timeline`;
  `throughput-table` and the new `concurrent-table` print median and p99; the driver reports its peak RSS and the
  harness stores `peak_rss_mib`. All 99 test files pass.
- 2 Nov (night): checkpoint write amplification of the index (W36 follow-up, item 1 of the index review). DuckDB
  serializes every bound index at every checkpoint (`TableIndexList::SerializeToDisk`, no dirty check) and the index
  wrote its whole state each time; since the deferred load a checkpoint also forced the load of every CSR index of
  the table. Measured at SF100 (copy of the benchmark database, one-row insert into an unrelated table, then
  CHECKPOINT): 3.66 s with the indexes unloaded (both loaded by the checkpoint: RSS 65 -> 927 MB) and 2.8 s on each
  later checkpoint with nothing changed, the file growing 1.29 -> 1.64 GB until the old blocks were reclaimed. The
  archived SF100 update run shows commit spikes of 12-23 s at the same three steps in every configuration (DuckDB's
  own table checkpoint plus, when the index is bound, this rewrite), so the update experiment's commit means and p99
  carried checkpoints. Fix: `SerializeToDisk` hands back the stored info while nothing changed (change_count vs
  persisted_change_count: appends, deletes, folds and resets count); the loader reads the on-disk blocks through the
  block manager instead of a FixedSizeAllocator, whose buffers mark their blocks as modified (freed at the next
  checkpoint) when destroyed; on a rewrite or when the index is destroyed (DROP INDEX), `ReleaseStoredBlocksLocked`
  frees the previous blocks; WAL serialization keeps its transient buffers in its own allocator so it never drops
  on-disk blocks; the data offset inside a fixed-size buffer replicates the allocator's layout
  (`FixedSizeSegmentDataOffset`). After the fix the same SF100 probe: 15 / 13 / 12 ms per checkpoint, no load forced
  (RSS 62 MB after the first), file size unchanged. New test `csr_index_checkpoint.test` (block count unchanged by
  unrelated checkpoints, reused blocks survive a restart, rewrite after an edge insert, release on drop). The
  correctness oracle (item 2): `concurrent_sf10_r4_check` runs both routes in one process with fold ratio 0.01 and
  the harness fails a concurrent run with mismatches or errors (`b68fd8c2`). All 100 SQL test files pass.
- 2 Nov (late): row-bucket block size (the author's question: two rows per bucket was a default, not a tuned value).
  New setting `experimental_path_finding_operator_row_bucket_rows` (default 2; 0 = no bucket index, binary search
  over the partition's rows) threaded through every CSR build (per-query build, CREATE INDEX, fold, delta overlay;
  the loader takes the global value) and microbenchmark configs `row_buckets_{0,1,2,4,8,16,64}` (group
  `row_buckets`, one index per value). Index route, 32 threads, median of 3. SF100: no difference at any point
  (1 source x all 20 ms for every value; 16 sources 70-75 ms; random pairs 1 / 16 / 128 / 2048 / 65536: 14-15 ms /
  55-61 / 63-64 / 128-130 ms / 3.17-3.19 s), including the binary search (0). SF300: 1 source x all 45-47 ms,
  16 sources 178-188 ms, 1 / 16 / 2048 random pairs 21-23 / 132-143 / 329-343 ms, again with no ordering by block
  size (the binary search is within noise of every bucket size). So the block size does not matter, and the row
  lookup is no longer where a sparse level spends its time: the 20 Oct gain of the bucket index (twenty sources
  0.28 -> 0.13 s, `43a37a0f`) predates the lazy working sets, the few-sources rule and the per-source kernel, which
  removed the lookups that made the binary search visible. For the paper: the description of the index stands (one
  bucket entry, a scan of about two rows); the evolution step's "0.28 to 0.13 s" is a historical measurement that
  no longer reproduces as a difference against the binary search on today's kernels (evaluation.tex, step (4);
  operator.tex's logarithmic-probes argument). Memory: 4 / rows-per-bucket bytes per sparse row either way (about
  2 bytes per row at the default). Not worth rerun time; the default stays 2.
- 2 Nov (late, 2): Section 3 crossover microbenchmark (`microbench --configs crossover`, group of three forced
  kernels: `single_source_kernel` = few_sources_limit 1000000, `multi_source_dedup` = few_sources_limit 0 (MS-BFS
  waves, one lane per distinct source), `lane_per_pair` = source_group_ratio 0 (the former batches of one lane per
  pair); `--source-count` takes a list for the sources x destinations shape; every microbenchmark row now records
  `peak_rss_mib` (process VmHWM, includes the index load) and the `strategy` string, whose working-set keys give the
  kernel's memory). Index route, SF10/100/300, k = 1 ... 4096 distinct sources, k random pairs and k sources x 200
  destinations, 3 repeats, all 72 points agree across the three kernels. Matrix step `microbench_crossover_sf*`,
  `crossover-table` subcommand (collect.sh writes crossover_table.txt), figure `crossover` (time row and working-set
  row per shape, one column per scale factor, dotted line at the crossover = the k after the last k at which the
  single-source traversal is within 10% of the best other kernel).
  Crossovers: SF10 k = 64 (random pairs) / 32 (sources x 200); SF100 16 / 16; SF300 16 / 16. At k = 16 the per-source
  kernel is 35% slower than the lanes at SF100 (random pairs 58 vs 43 ms; sources x 200 77 vs 51 ms) and 23% / 69%
  slower at SF300 (139 vs 115 ms; 204 vs 121 ms), while at k = 8 it still wins or ties everywhere (SF300 85 vs 107
  ms and 113 vs 109 ms). So the default few-sources limit of 16 is at the boundary and one step too high at SF100
  and SF300; 8 would cost SF10 one or two ms at k = 9-16 (8 vs 9-10 ms) and gain 25-40% at SF100/SF300 for k = 9-16.
  Decision open (the author's). Memory: the per-source kernel holds 5 MB (SF100) / 14 MB (SF300) of working set
  whatever k is; the lanes hold one working set per wave batch (41 MB at SF100, 105 MB at SF300), 420 MB at
  k = 1024 and 1.7 GB at k = 4096 at SF300 (process peak 3.4-3.7 GiB on top of the 1.24 GiB loaded index).
  One lane per pair is never the best choice: equal to the deduplicated lanes while sources are distinct anyway
  (random pairs up to k = 256), 4x slower at k = 8 and 47x at k = 4096 for sources x 200 at SF100 (16.8 s vs 0.36 s,
  1.3 GB vs 665 MB of working sets); at SF300 k = 4096 sources x 200: 112 s vs 0.90 s (lanes) vs 15.9 s
  (per-source), 3.4 GB of working sets and a 6.5 GiB process peak. Extremes at SF300, sources x 200: k = 4096 lanes
  0.90 s against 15.9 s per-source (18x faster); random pairs k = 4096 lanes 0.71 s against 9.2 s (13x faster).
- 2 Nov (evening, 2): reach mode on the lanes (the author's second queued task). `ReachLaneWaveState` on the lane
  kernel: lane i is source group i with no destination list; `CheckChange` reports the newly reached vertices of
  each lane after the mask and `& ~seen` to a per-worker, per-lane `LaneReachRecorder` (8-byte (vertex, distance)
  entries, no lock, no per-entry allocation) inside the check-phase tasks; a COLLECT phase concatenates each lane's
  buffers (plus the (source, 0) row) and hands them to the group through `SetReached`, so `GetReachData` is unchanged
  (order within a source is now unspecified; nothing relied on the former ascending order). Lanes deactivate when they
  reach nothing new or hit the depth bound. Choice rule: reach with more distinct sources than the few-sources limit
  runs as lane waves through the worker-group scheduler (`experimental_path_finding_operator_reach_lanes`, default
  true; the microbenchmark config `reach_per_source` forces the per-source searches); paths stay per-source. Tests:
  `reach_lanes.test` (k = 1, 17, 512, 513, 1100 sources, bound and unbound, index, undirected index and build routes,
  EXCEPT ALL both ways, kernel and wave count asserted from the strategy string); all 101 test files pass.
  Measurements, index route, sources x all, 32 threads, median of 3, lanes vs per-source (counts and sums identical):
  SF10 k = 128: 23 vs 29 ms, k = 1024: 52 vs 121 ms (2.3x faster); SF100 k = 128: 107 vs 230 ms, k = 1024: 0.39 vs
  1.13 s (2.9x); SF300 k = 128: 0.23 vs 0.70 s (3.0x), k = 1024: 0.79 vs 3.92 s (5.0x faster; 530 M entries); build
  route SF300 k = 1024: 0.97 vs 7.32 s (7.6x). Peak RSS of the lane route is about 1.5x the per-source route's at
  k = 1024 (SF300 8.6 vs 5.7 GiB): growth slack of the per-worker per-lane vectors and the collect-time copy; a count
  pass to reserve, or a scatter that reads the worker segments in place, would remove most of it (follow-up).
  BUILD FLAG FINDING: `build/release/CMakeCache.txt` has carried `DUCKPGQ_LANE_LIMIT=256` since the W33 lane-width
  probe (27 Oct), so every binary built from this directory since then, including every measurement of 2 Nov above,
  ran with 256 lanes (96 B per vertex per working set: the 41 MB at SF100 and 105 MB at SF300 in the crossover
  tables are the 256-lane values; 512 lanes give 86 and 229 MB). W33 measured 256 and 512 as equally fast at SF10
  and SF100, so the timings stand within noise, but the rerun must be built with the lane width stated: the build
  is reconfigured with `-DDUCKPGQ_LANE_LIMIT=512` (next entry), and `repro/` passes the flag explicitly.
- 2 Nov (night, 2): working-set cap and the lane width. (1) `experimental_path_finding_operator_working_set_cap`
  (BIGINT, default -1 = a quarter of DuckDB's memory_limit from the buffer manager, 0 = no bound, > 0 bytes): the
  memory safety bound of the schedulers, which bounds the MS-BFS worker groups that run at once (the wide start
  included; `max_groups` in the strategy string) and the per-source searches in flight per round. The
  grouped-batches budget keeps its two cache-regime jobs (start wide while the groups' working sets fit it; own
  threads and bitmap filter off while one working set is under a sixteenth of it) and its description says so;
  the 512 MiB there is the L3-based threshold, not a memory bound. On this machine (memory_limit 98.5 GiB, cap 24.6
  GiB) nothing changes at SF10-SF300 (32 working sets are at most 7.3 GB; per-source rounds stay at 32 in flight:
  BI19 paths SF300 32.7 s against 33.1 s before); graph500-24's wide start is bounded to 14 groups of 1.7 GB instead
  of 32 (54 GB). The rounds test now sets the cap instead of the budget. (2) Build reconfigured with
  `-DDUCKPGQ_LANE_LIMIT=512` (CMake cache; `repro/setup.sh` passes the flag), all 101 test files pass. The same
  SF300 points on the 512-lane build against today's 256-lane numbers (index route, 32 threads): random pairs 65536:
  10.7 s against 8.8 s (512 is 22% slower); 1024 pairs: 0.27 against 0.20 s (35% slower); reach 1024 sources on the
  lanes: 0.97 against 0.79 s (22% slower), 128 sources 0.26 against 0.23 s; single pair, throughput (342 q/s at 32
  clients) and 16 readers under a writer (median 67 ms, p99 116 ms) unchanged, as they run the per-source kernel.
  W33 (27 Oct) found 256 and 512 equal at SF10 and SF100; at SF300 the 229 MB working set of 512 lanes is memory
  bound and the halved bytes per vertex win more than the doubled wave count costs. Decision open (the author's):
  keep 512 (the paper's text: 512 lanes, 192 B per vertex, 512-bit or) or make 256 the default (every probe since
  27 Oct ran with it; the paper's lane width, bytes per vertex and the SIMD sentence change). rc9 is not tagged
  until this is decided; the sweep stays on hold.
- 2 Nov (night, 3): the few-sources limit is a graph property (the author's question: a limit tuned on LDBC SNB only is
  arbitrary). Crossover sweep on the three Graphalytics graphs (index route, 512-lane build, 2 repeats, k up to
  1024/4096; results in `results/graphalytics_*/microbench_*.csv`, all points agree): the single-source traversal
  stops winning at k = 256 on cit-Patents (3.8M vertices, 16.5M edges, a search reaches about 2200 vertices; per-source
  k = 64: 73 ms against 94 ms lanes; k = 1024: 469 ms against 171 ms), at k = 4 on datagen-8_4-fb (3.8M, 269M, dense:
  k = 16 per-source 1.34 s against 344 ms lanes; k = 1024 35.7 s against 1.13 s, 32x slower), at k = 16 on
  graph500-24 (8.9M, 260M: k = 16 3.52 s against 822 ms; k = 1024 88 s against 2.35 s), and at k = 16-64 on LDBC.
  So the crossover spans 4 to 256 across graphs and a fixed 16 is wrong by 4x in both directions. What drives it is
  the work of one per-source search (the edges it reaches: nearly all of a dense social graph, a few thousand on the
  citation DAG) against a wave's cost, which is one sweep of the whole graph per level whatever k is. A rule the
  operator can evaluate: run the first round of sources per-source, read the edges (or vertices) the searches
  reached, and move the remaining sources to lanes when k x reach exceeds a constant times the graph's edge count
  (the constant from these sweeps, about 8 x levels). Effort M (the lane batches must start after a per-source
  round; the reach is known from the searches' results). Alternative without code: a per-graph setting in the harness,
  which is tuning. Decision open (the author's); the default stays 16 for now.
  The working-set cap did its job here: one lane per pair on cit-Patents k = 1024 x 200 reached 22.1 GB of working
  sets (cap 24.6 GB), on graph500-24 k = 256 x 200 24.4 GB with a 30.9 GiB process peak, and k = 1024 x 200 did not
  finish within the timeout; per-source and deduplicated lanes stayed at 109 MB and 1.6-3.3 GB.
- 3 Nov: lane width measured properly (W33 had only ever run the 256 build, at SF10 and SF100, on the 27 Oct kernel).
  Three extension builds of commit `dff0c0eb` (`-DDUCKPGQ_LANE_LIMIT=128|256|512`, kept in
  `data/ldbc-pathfinding/builds/lanes<w>/duckpgq.duckdb_extension`, selected through `DUCKPGQ_EXTENSION`), index
  route, 32 threads, median of 3. SF300: random pairs 65536 10.55 / 9.62 / 11.67 s (128 / 256 / 512 lanes), 16384
  2.80 / 2.62 / 3.15 s, 2048 385 / 356 / 416 ms; sources x all on the lanes 1024 742 / 777 / 965 ms, 128 195 / 222 /
  258 ms; process peak at 65536 pairs 3.3 / 6.1 / 8.6 GiB. SF100: 65536 pairs 3.37 / 3.23 / 3.63 s, 16384 949 / 866
  / 991 ms, 1024 sources 337 / 390 / 439 ms. 256 is fastest on random pairs at both scales (11-21% ahead of 512 at
  SF300) and halves 512's peak memory; 128 is fastest on reach (23% ahead of 512 at 1024 sources) and leanest, 5-10%
  behind 256 on pairs; 512 is slowest everywhere on the lane kernel. Vector width is a second-order part of it (512
  lanes are two AVX2 instructions per edge on the x86-64-v3 build, 256 one, 128 one SSE instruction): if it were the
  lever, 128 would gain nothing over 256, and it does on reach. The lever is bytes per vertex (3 x lanes / 8 per
  working set) in a memory-bound sweep. Recommendation: 256 as the default (the width every probe since 27 Oct ran
  with; the paper's 512 lanes / 192 B per vertex / 512-bit or become 256 / 96 B / one 256-bit or); 128 if memory
  under concurrency should lead. Decision open (the author's); the active build is at 512 until then.
- 3 Nov (2): lane width 256 is the default (`b2f6043c`; the author's decision: the right trade between memory and
  speed); the build is reconfigured to 256, all 101 test files pass. For the paper: 256 lanes, 96 B per vertex per
  working set, one 256-bit or per edge on the x86-64-v3 build (the SIMD sentence). Two things found on the way:
  (1) the SF300 `benchmark_pairs_65536` table had not been regenerated since the edge-aware sampling of 29 Oct (the
  rc6 run stopped before its SF300 sweep), so every 65536-pair probe of SF300 up to 2 Nov ran on the old uniform
  sample (23202 reachable pairs, 8.8 s at 256 lanes); the 3 Nov lane-width runs rebuilt it (31747 reachable, 9.6 s at
  256 lanes, every kernel and the build route agree). The sampling is deterministic (row_number over rowid); rc9
  regenerates every table, so its numbers are comparable among themselves, not to the probes. (2) Follow-ups:
  `distinct_src` in the strategy string is a HyperLogLog estimate and reported 76718 for 65536 distinct sources
  (17% high; it feeds the source-group ratio, where the exact group count is used anyway); a pair whose vertex id
  exceeds the vertex count on the build route fails with an internal cast assertion instead of an input error.
  Tag `eval-freeze-rc9` at `b2f6043c` + this entry; the stale rc6 markers moved to `repro/logs_rc6/`; the sweep stays
  on hold until the author says go. Open for the author: the few-sources rule (default 16 kept for rc9).
- 3 Nov (3): the batch scheduler simplified (the author's decision: simplify rather than defend the 512 MiB rule).
  Gone: the adaptive ramp (rate rule, window controller, edges-swept clock, kernel spawning), the start-wide /
  cache-regime decision and the 512 MiB `grouped_batches_budget`, the own-threads / pooled switch and
  `batch_oversubscription`. Now: the batches (or lane waves) queue, min(batches, threads) worker groups take them,
  bounded by the working-set cap (a quarter of memory_limit); each group's level runs as its share of the threads
  (threads / groups), split into tasks of at least `experimental_path_finding_operator_task_edges` edges (default
  4 Mi, measured) and at most the threads: SF10 (1.8M edges) gets one task per group at 32 groups, SF100 (18.7M) 5,
  SF300 (55.7M) 14, and a lone batch 32. The bitmap filter's threshold is its own setting
  (`bitmap_filter_working_set`, 32 MiB: the working set above which a source's visit line is no longer cache
  resident), the one cache constant left. `max_concurrent_batches` and `threads_per_batch` stay as fixed shapes for
  the microbenchmark; configs adaptive*/grouped_always removed, `task_edges_*` added (group `task_edges`),
  `sched_g32_w32` added. Test `path_finding_adaptive_scheduler.test` -> `path_finding_grouped_scheduler.test`; all
  101 test files pass. task_edges sweep (index, 32 threads, median of 3): SF10 needs one task per group (4 Mi or
  more; 1 Mi = two tasks is already 1.5-1.7x slower on 16384/65536 pairs: 192/649 ms against 131/389 ms); SF100 and
  SF300 are flat within 2% from 64 Ki to 4 Mi at 32 groups and lose 5-28% at 16 Mi or no split. Against rc9 on the
  same tables: SF300 65536 pairs 9.88 s against 9.62 s (2.7% slower, inside the 9.67-9.80 s band of identical shapes),
  16384 2.69 against 2.62 s, 2048 341 against 356 ms, 1024 sources x all 794 against 777 ms; SF100 65536 3.24 against
  3.23 s, 16384 889 against 866 ms, 1024 sources 381 against 390 ms. For Section 6.5 at 256 lanes: one batch at a time
  (`sched_g1_w32`) is 3.6-9x slower than the default (SF300 65536 pairs 38.9 s, SF10 3.53 s against 0.39 s); one event
  per batch (`no_grouped_batches`) 1.6-2.4x slower at SF100/SF300 (SF300 16.6 s), since 256-lane waves start 256
  independent events each with its own working set. Tag `eval-freeze-rc10` on this commit; the sweep stays on hold.
- 3 Nov (4): SF10 dry run of the whole matrix on tag `eval-freeze-rc10` (SCALE_FACTORS=10, every subset but
  graphalytics; the Memgraph, FalkorDB and Neo4j containers were restarted first, their ports 7687 / 6379 / 7688).
  35 steps, all exit 0, 7 h 20 min (the pair sweep over all systems 2 h 19 min, LDBC queries 46 min, native baselines
  54 min, the baselines' update workloads 1 h 15 min); every point agrees across systems and configurations, the
  both-routes oracle compared 4536 index answers against the build route under folds with 0 mismatches. Two matrix
  script fixes on the way (`66169da3`, tag moved): steps written for SF100/SF300 and the `for sf in 10 100` loops
  honour SCALE_FACTORS, and `STEP_LIST_ONLY=1` lists the planned steps (`~/sweep/follow.sh` shows step k of N live).
  SF10 headline numbers (index route, median of 3): random pairs 1 / 1024 / 65536: 3 / 21 / 383 ms (Neo4j 12 ms /
  783 ms / 12.9 s; Kuzu 7 ms / 5.6 s / 358 s, 31.7 s with 32 clients); sources x all 1024: 51 ms (Kuzu 4.4 s, 687 ms
  with 32 clients); IC13 / BI19 / BI20 4 / 12 / 5 ms (Neo4j 3 / 40 / 22 ms; BI19 was 61 ms in rc1); throughput 396 ->
  5583 q/s from 1 to 32 clients against 56 -> 187 q/s for the build route (30x), p99 19 ms against 295 ms, peak 291
  MiB against 2.0 GiB; updates: index 15 ms against build 20 ms median per query, one fold of 95 ms in 190 commits
  (query max 158 ms); 16 readers under a writer: index 49 / 243 ms median / p99 against build 100 / 164 ms, commits
  176 against 86 ms. Microbenchmarks confirm the 3 Nov defaults from inside the matrix: task_edges 4 Mi at the
  optimum (64 Ki 1.8x slower at 65536 pairs; 32 groups x 32 tasks 1.84x slower, 32 x 1 equal); one batch at a time
  9.3x slower (the Section 6.5 sentence); coarse partitions 1.6-1.8x ahead of the thread rule; crossover k = 64 / 32
  as in the probe. Observations for the paper, none a defect: (a) at SF10 with 65536 random pairs one lane per pair is
  13% faster than lanes per distinct source (nearly every pair has its own source; at SF300 the grouped lanes win
  1.7x), so "never the best choice" should read "never at scale"; (b) at SF10 the index route's p99 under 8-16 readers
  is worse than the build route's and the writer's commits are 2x slower with index readers (every commit appends to
  the index and invalidates the shared snapshot that the readers rebuild), while the median is 2x better; at SF300
  the index wins 53x on the median and 7x on commits; (c) 20 sources x 200 runs 20% faster per-source than on the
  lanes at SF10 (the k = 32 crossover again: the fixed limit 16 is one step low at SF10, one step high at SF300);
  (d) sparse level divisor 8 is 13% faster than 16 at 16384 pairs at SF10. Verdict: ready; the SF10 markers are
  valid rc10 results and the full sweep (`SCALE_FACTORS="10 100 300" ./repro/run_all.sh all`) skips them. The
  collector ran with the figure and table directories redirected (nothing under paper/ written).
- 4 Nov: Graphalytics block of the rc10 dry run (`SCALE_FACTORS=10 ./repro/run_all.sh graphalytics`). Decisions on
  the way: (a) FalkorDB stays in the matrix (its loads are the long pole: 13 min for cit-Patents, 43 min at SF300,
  about 11 h of loads and timeouts over the full matrix) because dropping a system after seeing its numbers is not
  defensible; (b) cit-Patents runs sources x all only (`7ea3ab4a`): a random pair on the citation DAG is unreachable
  by construction (every pair of the 65536 sample had no path), so the random shape would measure the cost of finding
  no path at hours of baseline timeouts; (c) the harness's 500M pair limit skipped Kuzu at 1024 sources on cit-Patents
  while DuckPGQ ran the point in reach mode; the limit now applies only to DuckPGQ's pair-list formulation of
  sources x all (the microbenchmark), every baseline runs every point under the timeout (`28da74d9`). cit-Patents
  (3.77M vertices, 16.5M edges, 32 threads, median of 3, sources x all with 1 / 16 / 128 / 1024 sources, a source
  reaches about 2200 vertices): index 35 / 124 / 180 / 407 ms, build 148 / 240 / 285 / 534 ms, Kuzu 8 / 71 / 392 ms /
  3.33 s (32 clients: 7 / 118 / 299 ms / 1.55 s), Memgraph 4 / 59 / 376 ms / 3.35 s (32 clients 498 ms at 1024),
  Neo4j GDS 68 ms / 1.04 / 8.3 / 66.7 s, Neo4j 27 s / 309 s / timeout, FalkorDB timeout at one source. The single
  source is the one point where the per-pair engines win (Kuzu 8 ms, Memgraph 4 ms against the index's 35 ms): a
  2200-vertex reach is below the operator's fixed cost (the 3.8M-vertex working set and the output path), to state
  as such. Fixed costs: DuckDB file 323 MB, CSR index 282 MB (17.1 B/edge, 1.0 s to build), Kuzu 398 MB (2.8 s
  load), Neo4j 881 MB (267 s), Memgraph 1.95 GB (88 s), FalkorDB 1.17 GB (797 s). graph500-24 (8.9M vertices, 260M
  edges loaded in both directions, 521M CSR entries): DuckDB file 8.0 GB, index 6.7 GB (12.9 B/edge, 50 s), Kuzu
  9.2 GB (68 s). The graph500-24 sweep then killed the DuckDB process twice (signal 9) at 1024 sources x all on the
  build route: the reach of 1024 sources on this graph is 99.9% of the vertices each, 9.1 B (vertex, distance)
  entries, 73 GB of entries alone before the recorder vectors' growth slack, held until the output scatter (128
  sources were 1.1 B entries, 6.4 s, 28.9 GB RSS). No DuckDB memory accounting covers these vectors, so the kernel
  killed the process instead of the query failing. Fix (`a146ffee`, tag `eval-freeze-rc11`): reach mode charges its
  materialized result against a budget of memory_limit minus the working-set cap (three quarters of memory_limit by
  default, 73.7 GB on the sweep machine), 16 bytes per entry (twice the entry: the vectors double), charged by the
  recording workers in blocks of 1 Mi entries and at the end of every level, shared by the waves and per-source
  searches of a query; a result that does not fit fails with an out-of-memory error naming the cap and the entry
  count, the strategy string carries `reach_result_cap_mb`. Test `reach_result_budget.test` (102 test files pass).
  The point will therefore read "out of memory" for both DuckPGQ routes at 1024 sources on graph500-24 (Kuzu runs the
  same point and will time out); the rc10 Graphalytics results stand (the budget changes no number). Streaming the
  reach output instead (asked 4 Nov) would mean running the waves from the operator's source phase so finished waves
  are emitted and freed while later waves run: DuckDB starts an operator's source only after its Finalize events are
  done, so the lane kernel's phases would have to be driven by the parallel source's tasks (claim a worker slot of
  the current phase, run it, the last one advances the phase), and one 256-lane wave on this graph still holds 2.3 B
  entries (18 GB) before it can be emitted, so waves would also run one at a time once the budget is reached. A
  one-to-two-day change to the execution model of every reach query, with the whole reach path to re-validate; not
  before this sweep. Recorded as future work for the paper: the reach output is materialized per query, bounded by
  the budget, where per-wave or per-level emission would bound it by one wave (18 GB here) or one level.
  Decided 4 Nov (author): hold off on the streaming reach output; the 1024-source graph500-24 point stays an
  out-of-memory row for DuckPGQ, explained by the materialized reach set, with per-wave emission as future work.
- 4 Nov (2): the fold's table scan ran on one thread (one `TableScanState` into one edge list, since the first index
  commit of 19 Oct; CREATE INDEX got DuckDB's parallel index-build sink for free, the fold runs inside a reader's query
  outside any pipeline). No reason forced it: row groups are claimed per thread as the table scan operator does
  (`DataTable::NextParallelScan`), the version checks are against the transaction's start time with no shared scan
  state, and the fold holds only its own mutex during the rebuild. Now the fold scans with min(threads, row groups)
  threads into per-thread edge lists and `BuildEpoch` slices them as it slices the sink's lists; `FoldStats` reports
  `last_fold_scan_ms`, the update-run rows carry it. SF300 (55.7M edges, 32 threads, a fresh copy of the database,
  three forced folds): serial scan 3.16 / 2.83 / 2.92 s per fold; parallel scan 1.26 / 1.05 / 1.16 s, of which the
  scan is 220 / 80 / 77 ms. The serial scan and edge collection was about 1.8 s of the 2.9 s fold (62%); the fold is
  now 2.5x faster, 1.1 s at SF300, and the reader that triggers a fold pays that instead of 3 s. Test
  `csr_index_fold_parallel_scan.test` (five row groups; the folded epoch equals the log overlay, a CREATE INDEX epoch
  of the same rows, and the fold with one thread). Section 4.4 should drop "on one thread". Also: `REUSE_BASELINES=1`
  switch in `repro/run_all.sh` (DuckPGQ-only fixed-costs and LDBC steps under `_duckpgq` step names; the table
  printers take the newest file per system and shape) for DuckPGQ-only reruns after the sweep; off for the sweep
  itself (one run on one commit; the pair sweeps' samples changed on 29 Oct so their baselines can never be reused
  from before that). The sweep log now prints DuckDB's error line for a failed point instead of the first output line.
  graph500-24 sweep (rc11): sources x all 1 / 16 / 128 / 1024: index 0.44 / 5.1 / 4.7 s / out of memory, build 2.9 /
  7.2 / 6.2 s / out of memory, Kuzu 0.34 / 8.1 / 61.6 / 495 s (9.08 B result rows, streamed per source, inside the
  600 s timeout). A baseline completing where DuckPGQ fails is the worst outcome for the row, so the reach result
  storage changes before the full sweep (decided 4 Nov): per lane, lists while sparse and one byte per vertex
  (distance + 1, zero-filled pages, lane-major) once a lane's reach passes a sixteenth of the vertices, switched
  between rounds; the budget charges real bytes. 9 GB for the 1024-source point instead of 73 GB; the alternatives
  weighed (4-byte lists 36 GB, per-level bitmaps 7 GB with per-level bookkeeping, vertex-major bytes with a strided
  scatter, streaming) are in the conversation record of 4 Nov. Limit to state: all results are alive at emission, so
  sources x vertices above about 80 B on a 123 GB machine still needs streaming.
- 4 Nov (3): reach result storage (decided above, `ReachResult`). Per lane the result starts as (vertex, distance)
  entries; between BFS rounds a lane whose entries pass 1/64 of the vertices switches to one byte per vertex holding
  distance + 1 (0 = not reached), allocated zero-filled with calloc so untouched pages cost nothing, and the entries
  are replayed into it; a lane whose next level would not fit a byte (254) switches back. The per-source searches
  extract the same dense form. The scatter slices a dense lane by vertex range and a sparse lane by position; the
  index route resolves keys of a dense result with a forward cursor over the dictionary bitmap
  (`CSRIndexDictionary::KeyCursor`: a binary search plus bit scan per key made the index route 2x slower than the
  build route at 9.1 B rows). The budget charges real bytes (entries at 16 while they sit in growing vectors, arrays
  at their size). Setting `experimental_path_finding_operator_reach_dense_divisor` (64; 0 = entries only, the
  microbenchmark switch). graph500-24, 32 threads, one repeat, sources x all: index 128 sources 4.66 -> 2.62 s, 1024
  sources out of memory -> 8.8 s (peak RSS 36 GB; 46 GB with the divisor at 16, the lists before the switch); build
  128 sources 6.2 -> 5.6 s, 1024 sources 10.8 s (33 GB). Kuzu's 495 s for the same 9.08 B rows (equal count and
  total length) is now 56x slower than the index route. Tests `reach_dense_results.test` (entries against bytes on
  lanes and per-source searches, the 254-level fallback on a ring, a 64 MiB limit the entries exceed and the bytes
  fit, gap keys for the cursor) and `reach_result_budget.test` adjusted; 104 test files pass. Peak RSS still holds
  about 13 GB beyond results + index + working sets at 1024 sources (freed list memory the allocator keeps, the
  buffer pool's copy of the index blocks after the load): a follow-up for the memory column, not for the sweep. The
  pair sweep rows now carry `peak_rss_mib` for DuckPGQ. Tag `eval-freeze-rc13`. DuckPGQ-only reruns of the pair
  sweeps at SF10, cit-Patents and graph500-24 follow the remaining Graphalytics steps (reach rows changed; the table
  printers take the newest file per system and shape, the baselines' rows of 3-4 Nov stand on the same samples).
- 4 Nov (4): Graphalytics block complete on rc13 (datagen-8_4-fb fixed costs 4 min, sweep 65 min: index 1024 sources
  x all 4.2 s for 3.9 B rows against Kuzu 191 s, 1024 random pairs 0.98 s against 156 s, Kuzu times out from 16384
  pairs; the scheduling microbenchmark on graph500-24 took 4 h: 12 configurations x 3 repeats of 5 / 38 / 144 s at
  2048 / 16384 / 65536 pairs; the window shapes are within 2% at 65536 pairs (g4..g32 with 32 workers 144-149 s),
  one batch at a time 175 s (1.2x slower, not the 9x of SF10: a 1.7 GB working set per wave is memory-bound work
  that 32 threads saturate), 32 groups of 1 worker 185 s, `no_grouped_batches` at 65536 pairs failed (see the step
  log)). DuckPGQ-only sweep reruns on rc13: SF10 18 s, cit-Patents 17 s, graph500-24 47 min (index 1 / 16 / 128 /
  1024 sources 0.35 / 4.5 / 2.7 / 8.6 s). Full sweep started 2026-11-04 20:21 UTC on `cf4d88ce` (eval-freeze-rc13),
  `SCALE_FACTORS="10 100 300" ./repro/run_all.sh all`, log `repro/logs/run_all.out`, SF10 and Graphalytics steps
  skipped; expected about 33 h.
- 6 Nov: FULL SWEEP COMPLETE on `cf4d88ce` (eval-freeze-rc13): started 4 Nov 20:21 UTC, `matrix finished` 6 Nov
  03:21 UTC, 31 h, every step exit 0 (SF100/SF300: fixed costs 21/62 min, pair sweeps 3.6/4.7 h, LDBC queries
  5.5/5.0 h, SF100 client steps 1.4/1.9 h, native baselines 50 min, microbenchmarks 4.3 h + 11-27 min each,
  throughput 4.5 min each, update SF100 7 min, concurrent runs 1-1.5 min each). Post-sweep questions of 5 Nov:
  Q1 (build-index gap at 65536 pairs SF300, 2.6-2.9 s): phase columns put the whole gap in `bfs` (394.8 CPU-s on
  the build route against 308.3 on the index route; the build route's own CSR phases are 0.35 s: local_csr_forward
  0.349, radix partition 0.174, partition build 0.175, overlapping), not in pair analysis, grouping or scatter. Both
  routes build their partitions with the same radix sort and emit function, so the layout is identical; what differs
  is the id space: the build route numbers vertices by the person table's row ids, the index by sorted keys. Test on
  a copy of the SF300 database: a CSR index on an edge table keyed by person row ids (dense ids = row ids) answers the
  same 65536 pairs in 12.2 / 12.3 / 12.2 s against 9.80 / 9.79 / 9.77 s for the id-keyed index, i.e. 2.4 s of the
  gap is the vertex numbering (traversal locality of the row-id order), 0.35 s the per-query CSR build. Paper: the
  build route pays its CSR build plus the table's row order; the index owes 25% of its lead on large batches to the
  sorted-key numbering, not to avoiding the build. No fix (a renumbering in the build route would cost what it saves).
  Q2 (single pair SF300 10 -> 22 ms since rc1): not a regression. The rc1 binary (7e9778c0 rebuilt at 256 lanes,
  the width the rc1 run had) answers today's single pair in 22 / 23 / 23 ms, rc13 in 18 / 24 / 23 ms, both on the
  per-source kernel (strategy source_groups=1; a single group never runs lanes, so few_sources_limit=0 changes
  nothing). The pair sample changed on 29 Oct (edge-aware sampling); the single pair is search-bound (3-17 ms by
  pair, 23 Oct) and the new pair is a longer one. The MS-BFS working set has been allocated per batch through the
  buffer manager since 19 Oct in both builds (no cross-query reuse ever existed; dff0c0eb did not touch it); the
  per-source kernel's arrays are 14 MB at SF300 (source_search_mb=14). Q3 (fold step, rc13, repo_commit cc1caf95 =
  plan commit on cf4d88ce): 16 readers, folds every 0.05% of edges, 3208 queries, median 65.3 ms, p99 277 ms, max
  1842 ms (the fold payer); 4 folds of 1600 / 1673 / 1766 / 1602 ms with scans of 187 / 140 / 181 / 121 ms (the
  fold under 16 readers and a writer takes 1.6-1.8 s against 1.1 s idle); commits median 137 ms, p99 343 ms. Q4:
  peak_rss_mib present for both routes in throughput and concurrent rows (SF300 throughput 32 clients: index 1.7
  GiB, build 23.3 GiB; 16 readers: index 6.0 GiB, build 17.8 GiB). THE INDEX'S CASE on rc13 (Section 6 lead):
  SF300 16 readers under a writer: index 81.6 / 188 ms median / p99 against build 3856 / 5916 ms (47x), commits
  153 against 647 ms (4.2x); SF100: 63.7 / 195 against 1196 / 1679 ms (19x), commits 214 against 348 ms.
  Throughput 32 clients: SF300 329 against 5 q/s (66x, p99 279 ms against 10.2 s), SF100 928 against 14 q/s. One
  client: SF300 61 against 4 q/s, SF100 112 against 7. The SF300 probe of 2 Nov reproduces; the title holds.
  Housekeeping: `~/.claude/CLAUDE.md` forbids trailers; 13 commits of 29 Oct (7c65bed0..d9701272) carry one, rewrite
  coordinated with the Mac side. SF10 update/concurrent steps (14) rerun on rc13 right after the sweep (author's OK,
  5 Nov); dry-run markers moved to `repro/logs_sf10_dryrun_updates/`.
- 9 Nov: SYSTEM SELECTION (for the paper's setup section; the author asked for the rationale to be ready). Versions
  measured: DuckDB v2.0.0-dev (45f4fdf3) with DuckPGQ at eval-freeze-rc13; Kuzu 0.11.3 (Python package, the last
  release before development stopped); Neo4j 5.26.32 Enterprise (container pf-neo4j) with Graph Data Science 2.13.14
  (unlicensed edition, capped at 4 threads, refuses the parallel runtime); Memgraph 3.14.0 (container of 16 Oct
  2026); FalkorDB module 4.22.2 (container of 19 Oct 2026). Why these: Kuzu for the embedded, columnar, recursive-join
  graph database closest in architecture (per-source frontier expansion inside a pipeline); Neo4j Cypher as the
  reference property-graph engine, GDS for its single-source algorithms; Memgraph for an in-memory engine with a
  built-in BFS expansion; FalkorDB for a sparse-matrix (GraphBLAS) engine; DuckDB's recursive CTE and the CIDR 2023
  scalar-UDF route as the in-engine references. Considered and not in the matrix: LadybugDB 0.15.3, the community
  fork of Kuzu after the project was archived (Python package real-ladybug, same API; the harness runs it through the
  Kuzu system with DUCKPGQ_KUZU_FLAVOR=ladybug, Python 3.11 virtualenv ~/sweep/ladybug-venv311, result rows labelled
  "ladybug" in data/ldbc-pathfinding/results/sf10). SF10, 32 threads, medians of 3, Ladybug against Kuzu: random pairs
  1 / 16 / 128 / 1024 / 2048 / 16384 / 65536: 8 / 108 / 1.0 s / 8.6 s / 17.0 s / 138 s / 548 s against 9 ms / 85 ms /
  631 ms / 5.1 s / 10.3 s / 82 s / 327 s; sources x all 1 / 16 / 128 / 1024: 6 ms / 144 ms / 1.2 s / 9.6 s against
  5 ms / 67 ms / 534 ms / 4.0 s; LDBC IC13 / BI19 / BI20: 23 ms / 4.7 s / 19.7 s against 8 ms / 1.6 s / 7.6 s. The fork
  is 1.5-2.6x slower than Kuzu 0.11.3 on every point with more than one search and equal on a single pair, so Kuzu
  stays as the baseline; one sentence in the setup. Configuration caveats to state: Kuzu runs one query per pair and
  per source because a WITH-bound source or a pair table bound at both ends makes its recursive join run over far more
  than the pairs (20 s / 15 s at SF1), with var_length_extend_max_depth raised on the Graphalytics graphs; Neo4j binds
  the sources with UNWIND (an IN list plans one index-seek row and serialises shortestPath), hop bound 30 on LDBC and
  none on Graphalytics; Memgraph needs the WITH barrier before *BFS; FalkorDB has no undirected shortestPath (its LDBC
  graph holds both directions); the 32-client passes give the per-query engines client-side parallelism.
- 9 Nov (2): post-sweep checks on rc13 (task of 9 Nov; measurements only, archive of 551b224c untouched, new files
  under repro/results/sf*/oracle and repro/results/probes_9nov). (1) Correctness oracle at scale (update-concurrent,
  both routes in one transaction and compared, 16 readers under the writer, 20 commits of 2000 changes, 200 ms
  pause): SF100 fold 0.1: 354 queries compared, 20 commits, 0 mismatches, 0 errors (14 s); SF300 fold 0.1: 218
  queries, 20 commits, 0 / 0 (27 s); SF300 fold 0.0005: 220 queries, 20 commits, one fold under the comparison, 0 / 0
  (28 s). With the SF10 run (4584 queries, 190 commits, 0 / 0) the claim holds at every scale; the SF300 runs compare
  few queries because the build route takes 3.9 s per query under 16 readers (a longer run is a matter of --batches).
  (2) Row-id-keyed index (knows_rowid: both routes number vertices by row order) against the id-keyed index on copies
  of the sweep databases, medians of 3: SF100 65536 pairs 3.97 s against 3.28 s (sweep build route 4.13 s, index
  3.25 s), 2048 pairs 147 against 129 ms (283 / 135); SF300 65536 pairs 12.07 against 9.80 s (12.81 / 10.01), 2048
  pairs 407 against 343 ms (714 / 345). The gap at 65536 closes to the build cost: build route minus row-id index =
  0.16 s at SF100 and 0.74 s at SF300, the per-query CSR build (0.13 / 0.35-0.5 s) plus noise; the rest of the gap,
  0.7 s at SF100 and 2.3 s at SF300, is the vertex numbering (traversal locality of row-id order against sorted keys).
  (3) Index load on first use after a restart, fresh process, first query minus warm query (dd iflag=nocache evicts
  the file; drop_caches is not permitted, sudo forbids shells): warm (page cache) SF10 17 ms, SF100 60 ms, SF300
  117 ms, cit-Patents 55 ms, datagen-8_4-fb 0.86 s, graph500-24 0.94 s; cold (from EBS, about 270 MB/s) SF10 24 ms,
  SF100 0.17-0.63 s, SF300 1.9-2.1 s, cit-Patents 0.76-0.85 s, datagen 23.1-23.3 s, graph500-24 24.4 s. Table 4
  should carry the warm numbers with the cold ones as the disk bound (index bytes / 270 MB/s). (4) Single pair at
  SF300 on the index (22 ms): the sampled pair is 5 hops long; a 1-hop pair from the same source takes 2-9 ms and a
  self pair 1-2 ms, so the fixed cost (snapshot, 14 MB of per-source arrays, output) is 2-4 ms and the five BFS levels
  are 18-20 ms. perf over 60 warm queries: Relax 25%, ExplorePartition 25%, frontier emplace_back 7%, ExpandVertex and
  AdvanceLevel 2%; the array fills (_M_fill_assign of the uint32 and int64 vectors, page clearing) 4-5% = about 1 ms.
  6.1's "13 bytes per vertex filled before the first level" is not the 12 ms: the time is the traversal of five levels
  that touch most of the graph. (5) High-diameter graph, feasibility: the DIMACS challenge-9 USA-road-d files are
  offline (404 on every host), SuiteSparse's DIMACS10 copies (road_usa, road_central, germany_osm, asia_osm) answer
  403 from the desk (may work from the Mac), SNAP's roadNet-CA / TX / PA download (1.97M / 1.38M / 1.09M vertices,
  5.5M / 3.8M / 3.1M directed edges, diameters 500-850; below the 10-30M target). Loading: a Matrix Market or edge
  list to parquet is a 30-line DuckDB script, then the Graphalytics loader path (vertices with edges, edge-aware
  pairs) applies unchanged; the Kuzu load needs var_length_extend_max_depth at the diameter. Harness: the pair
  sampling works (one giant component, nearly every pair reachable; sources need an outgoing edge). Operator caveats
  before running: (a) the dense reach form holds distances up to 254, so a lane past 254 levels falls back to 8-byte
  entries; 1024 sources x all on a graph of V vertices then needs 8 x 1024 x V bytes against the 73.7 GB budget:
  roadNet-CA 16 GB fine, germany_osm (11.5M V) 94 GB would fail with the out-of-memory error, as would road_usa (24M
  V); a 16-bit dense form (2 B/vertex) is the fix, not in rc13; (b) thousands of BFS levels cost a phase pair each
  (0.1-0.3 ms of scheduling), so a 1000-level search carries 0.2-0.6 s of overhead per wave and the per-source
  kernel's early termination matters for random pairs. Expected machine time for roadNet-CA: index build about 1 s,
  Kuzu load a minute, DuckPGQ sweep 10-20 min per repeat set, Kuzu random pairs and sources x all mostly timeouts (one
  BFS per source over 850 levels), about 2-3 h in all; implementation 2-3 h. Verdict to decide: feasible with a SNAP
  road graph within an afternoon; a 10-30M-edge road graph needs a download route that works and the 16-bit dense
  form for the 1024-source point.
- 9 Nov (3): for the setup section (requested 9 Nov; this desk does not write paper/, text for the paper agent).
  Memory configuration as measured in the sweep: the machine has 123 GB of RAM; the Neo4j container (pf-neo4j,
  5.26.32 Enterprise with GDS 2.13.14) ran with a 16 GB heap (initial and max) and a 16 GB page cache, and its
  largest store is 2.3 GB (SF300; cit-Patents 0.88 GB), so the whole store sat in Neo4j's page cache at every scale
  and GDS's in-memory projections sat in the heap; Memgraph and FalkorDB are in-memory engines; Kuzu's 9.2 GB store
  and DuckDB's 10.7 GB file at the largest graph are held by the OS page cache after their load, and DuckDB's
  memory_limit was the default 80% of RAM. Hence no system read from disk during a timed query after its load; a
  first repeat can include a cold read (Kuzu's first single pair on graph500-24 took 9.9 s against 0.38 s warm), and
  the medians of three exclude it. The index-load numbers of 9 Nov (2) are the one place where disk shows: a cold
  first query after a restart pays the index bytes at the volume's 270 MB/s. Neo4j check with a 31 GB heap and a
  64 GB page cache at SF300 (BI19, 16384 and 65536 random pairs, one source; sweep numbers 47.0 s, 248 s, timeout,
  timeout): running 9 Nov 14:12 UTC, result appended below.
  Result (9 Nov 15:25 UTC, container pf-neo4j-big on the sweep's data volume, 31 GB heap, 64 GB page cache, load
  835 s): BI19 per parameter set 51.6-52.1 / 50.0-50.2 / 26.3-26.4 s against the sweep's 52.0-52.9 / 50.7-51.1 /
  26.8-27.0 s; 16384 random pairs 250.5 / 250.8 / 248.0 s against 248 s; 65536 pairs timed out (601 s) as in the
  sweep; one source timed out (600 s) as in the sweep. Within 2% everywhere: Neo4j's time on these queries is the
  per-pair shortestPath work, not memory; the configuration stays as measured (16 GB heap, 16 GB page cache) and the
  setup says so in one clause. Files under repro/results/sf300/neo4j_bigmem (kept out of the table printers' globs).
  Containers restored to the sweep configuration afterwards (pf-neo4j, pf-memgraph, pf-falkordb started;
  pf-neo4j-big stopped, kept).
- 18 Nov: one pair searched from both ends (my-beans-zlnm, Peter Boncz's request relayed 17 Nov; branch
  `bidirectional-single-pair`, not merged, not in a frozen build). On the per-source kernel a source group with
  exactly one destination runs `BidirectionalPairSearch`: a forward side from the source and a backward side from
  the destination over the index's reverse side (`WITH (reverse = true)`, or an undirected index, whose forward
  partitions serve both sides), the smaller frontier expanded first, by row lookups while it is small and by a
  sweep over the partitions from 1/64 of the vertices; it stops at the first vertex both sides have seen, which
  closes a path of exactly depth(forward) + depth(backward) + 1 edges because both sides are complete to their
  depth and disjoint until then. Paths log each discovery and look up the few path vertices in the log; the
  backward half's edge row ids come from the forward partitions (a stored reverse side has none). Where it sits in
  the choice of traversal: one pair, or at most `few_sources_limit` (16) distinct sources with one destination
  each; more sources stay on the lane waves, a source with several destinations on the search from the source.
  Switch `bidirectional_pair` (default true), strategy key `bidirectional_searches`. The frozen sweep's index has no
  reverse side, so its numbers do not change unless the sweep's index is created `WITH (reverse = true)`.
  Measured (32 threads, index route, private copies of the databases, quiet machine; README and files under
  repro/results/probes_18nov_bidirectional): the sweep's one pair 3 -> 1 ms at SF10, 15 -> 3 ms at SF100 (an
  unreachable pair), 23 -> 3 ms at SF300 (7.7 times faster; 8866 vertices discovered in 5 levels), against the
  frozen run's Neo4j 12 / 15 / 4 ms and Kuzu 7 / 36 / 52 ms (not rerun). 200 single pairs each as its own query,
  median: SF10 2.45 -> 1.53 ms, SF100 8.30 -> 2.39 ms, SF300 14.07 -> 2.48 ms (5.7 times faster); paths at SF300
  29.4 -> 3.2 ms; the lengths of both searches agree on all 200 pairs at each scale. 16 pairs with distinct
  sources: 8 -> 4, 56 -> 17, 146 -> 61 ms. Weak case: an unreachable pair whose forward and backward sides are
  both large is explored from both ends to the end (SF300 unreachable median 9.0 against 14.8 ms from the source,
  worst pair 19.0 against 28.0 ms; 4 of 200 pairs slower than from the source). Cost of the reverse side: peak RSS
  of the one-pair query 1241 -> 1569 MiB at SF300. Open: whether the sweep's index gets the reverse side (new
  freeze: index size, CREATE INDEX and fold times change with it), Neo4j and Kuzu on the probe's 200 pairs, the
  text (Sections 3.3 or 3.4, 5.1, 7). Side finding, not changed: the microbench configuration `sparse_frontier`
  (divisor 2 000 000 000) sweeps every level by the code (`frontier x divisor < vertices` is never true), the
  opposite of its name and of the note in MICROBENCHMARK_SWITCHES.md; divisor 1 is the setting that never sweeps.
- 18 Nov (afternoon): the author decided that the sweep's index gets the reverse side for the next freeze. The
  harness creates the benchmark's directed index `WITH (reverse = true)` everywhere (`CSR_INDEX_OPTIONS`: the sweep's
  and the microbenchmark's system class, the update workload's rebuild, the fixed-costs step, the concurrent
  driver) and replaces an index of that name that was created without it (`drop_index_without_options`; the
  prepared databases hold the old one). Microbench: `baseline` now has the reverse side, `no_reverse_index` is the
  index of rc13 (`reverse = false`), `one_end` switches the search from both ends off; group `bidirectional` =
  baseline, one_end, no_reverse_index. What the next freeze must rerun and restate because of it: every index-route
  number (one pair and few-source shapes go to the search from both ends, many sources to one destination to the
  reverse orientation), index bytes and bytes per edge, CREATE INDEX and fold times, peak RSS, the update workload
  (the change log maintains both sides), IC13 and BI20 on the undirected index (their single pairs are searched
  from both ends too); `repro/package/queries.tex` names the old CREATE INDEX and must be revised with it.
- 18 Nov (late afternoon): the microbench configuration `sparse_frontier` is fixed on the author's word: divisor 1
  (never sweeps) instead of 2 000 000 000 (which swept every level, as `dense_frontier` does); the switches document
  and the switches test say the same. Ablation A4 (row lookup against partition sweep) up to rc13 compared sweep
  with sweep: its rows must be rerun at the next freeze and any sentence that rests on it waits for that. First
  indication from the probe of 18 Nov (search from the source, 200 single pairs, 32 threads, one run): never
  sweeping against the default 64 at SF300 9.6 against 14.9 ms on unreachable pairs and 15.1 against 14.8 ms on
  4-hop pairs, at SF100 5.3 against 9.3 ms and 7.1 against 10.0 ms; many concurrent searches not measured for the
  search from the source (from both ends, 16 pairs at SF300: 191 ms without sweeps against 58 ms with the default).
- 18 Nov: first write transaction of the concurrent update driver (my-beans-kzlq; branch `first-txn-index-load`,
  not merged). It took 15.4 s at SF300 and 13 s at SF100 because a write to a table loads every CSR index of that
  table that is not resident yet, inside the commit (`CSRIndex::Append` and `TryDelete` call `EnsureLoadedLocked`),
  and the shared databases carry other CSR indexes on `person_knows_person` (the microbenchmark's row-bucket
  variants `_rb<N>`, the sweep's `_undirected`: 5 at SF300, 15 at SF100), which the driver's copy inherits. One
  connection at SF300 on rc13: COMMIT 14.16 s as it is, 14 ms with all six indexes touched first, 6 ms with the
  five others dropped; the first DELETE's 1.3 s is the first scan of the table. The driver now drops every other
  CSR index on the edge table before its clock starts (updates mode; its database must be a private copy, as the
  harness makes). Driver runs with 16 readers (README and files under repro/results/probes_18nov_first_txn): first
  commit at SF300 15.45 s as it is, 1.39 s with the others dropped (rc13), 0.08 s with the patched driver; at SF100
  13.48 s as it is, 0.04 s with the patched driver. The frozen run has the effect at SF100 (first commit 9.25 s;
  run_all.sh runs the microbenchmark before the concurrent step there) and not at SF300 (1.03 s). On rc13 at SF300
  the other indexes change the query median little (84 against 85 ms), the commit median from 115 to 152 ms and
  the peak RSS from 2378 to 5996 MiB, so the concurrent rows' peak RSS at SF10 and SF100 in the frozen tables
  includes indexes the workload does not use; the next freeze reruns the concurrent points with this driver. Not
  changed: the extension still loads an index on the first write to its table (a write could be logged without
  loading the epoch); the sequential update workload (`update-run`) copies the same databases and was not checked.
- 19 Nov: shape-aware choice between the two kernels for many sources (my-beans-83ld, asked for by the author
  after the Nav-Index probe; branch `shape-aware-traversal`). Before the lanes are chosen, a bounded serial search
  from 3 of the query's sources (`GraphShapeProbe`) tells whether the graph around them is deep: still expanding
  after `deep_graph_levels` levels (16, 0 off) without having discovered 4096 vertices (a quarter of the vertices
  on a smaller graph) or scanned 16 edges per vertex of that budget; two that agree decide, and a deep graph gets
  one single-source search per source. Measured on one build, probe on against off (README and files under
  repro/results/probes_19nov_shape_probe): OSM Oberbayern, index route, lengths, 1000 pairs 0.597 s against
  4.044 s (6.8 times faster; single-source forced 0.588 s), 100 pairs 0.076 s against 1.217 s, 2000 pairs 1.132 s
  against 7.110 s; Twitter keeps the lanes, 1000 pairs 0.0224 s against 0.0221 s. No misfire on the six graphs of
  Section 5 (LDBC SF10/100/300, cit-Patents, datagen-8_4-fb, graph500-24; 64, 1024 and at LDBC 65536 random
  pairs): all not deep, same answers, time with the probe 0.93 to 1.02 times the time without, probe 0.08 to
  0.58 ms. For the paper: the forced setting on the road graph is no longer needed, so the Nav-Index comparison
  can run with defaults; its operator numbers (rc13) must be rerun at the next freeze, also because single-source
  searches are faster on this branch than on rc13 (Oberbayern 1000 pairs 0.59 s against 1.58 s). Limits: the
  thresholds come from one road graph (its largest deep search had discovered 750 vertices, a factor of 5 below
  the budget); Germany and Europe are not measured. `csr_index_fold_parallel_scan.test` fails in about one run
  of five with or without this change (its epochs=1 assertion races with an automatic fold since dd49fac8).
- 19 Nov (later): the shape-aware choice on Germany and Europe, the Nav-Index comparison with defaults, and a
  partition limit for the rule (my-beans-83ld; files under repro/results/probes_19nov_navindex_rerun and
  probes_19nov_shape_probe, README section 3). (1) Nav-Index again with this branch and default settings, Umbra in
  the same run: Oberbayern, 1000 pairs, lengths, operator 0.596 s (1.609 s without the search from both ends,
  4.025 s without the shape probe), Umbra table index 0.0130 s (46 times faster; 121 times on rc13 with the forced
  setting), Umbra adaptive 2.128 s, Dijkstra 5.081 s; the operator is faster than Umbra without a stored index at
  every pair count (2000 pairs 1.145 s against 2.242 s). Twitter, 1000 pairs: operator 0.0225 s, with paths
  0.0589 s, Umbra table index 0.0157 s after a build of 200 s. The difference to rc13 on Oberbayern is the search
  from both ends (my-beans-zlnm), which needs the index's reverse side: the build route is unchanged. (2) Germany
  (9.8 M nodes, 150 partitions), 100 pairs: per source from both ends 67.6 s, lanes 47.0 s, per source from one end
  99.6 s; Umbra Dijkstra 35.7 s, Umbra table index 0.0197 s after a build of 59 s. Europe (87 M nodes, 1,328
  partitions): one pair of 3,045 hops 68.6 s, 17 pairs not finished in 20 minutes. (3) Cause: a single-source
  search looks every frontier vertex up in every partition. Oberbayern on the build route with 121 partitions
  instead of 8: per source 13.40 s instead of 1.44 s for 1000 pairs, lanes 3.65 s and 4.10 s. (4) The deep-graph
  rule therefore stops at `deep_graph_partitions` partitions (32): Germany's default is on lanes again (46.2 s). For
  the paper: Oberbayern can be reported with defaults; the limit to state is that searches per source grow with the
  partition count, so large road graphs (Germany upwards) are out of reach of the operator as it is (follow-up
  my-beans-tvir, not planned).
- 19 Nov (decisions by the author, after the probes above): (1) large road graphs (Germany, Europe) are out of
  scope: they likely need a fundamentally different index structure; my-beans-tvir is scrapped and the paper states
  the limit. (2) OSM Oberbayern joins the sweep of the next freeze (my-beans-w2ec), so that the other systems are
  measured on it as well. (3) Framing for Sections 5 and 6: on a road network, which the design is not favoured on,
  the operator closes part of the gap to Umbra's Nav-Index (46 times slower than its table index at 1000 pairs,
  faster than Umbra without a stored index), with an index that is updatable and faster to create (0.33 s against
  2.16 s on Oberbayern, 0.55 s against 200 s on Twitter). The author's reading: Umbra's paper picked a dataset that
  suits a contraction hierarchy.
- 19 Nov (freeze preparation, decision by the author): Umbra with its Nav-Index is a system of the road subset of
  the sweep, not a separate probe, so that it answers the same pairs and sources as every other system on OSM
  Oberbayern. Harness systems `umbra` (no stored index, Umbra's default mode) and `umbra_navindex` (CREATE INDEX ...
  USING navigational after the load); `fixed_costs_osm_oberbayern` records Umbra's table load and the index creation
  (three repeats, each in a new process); `sweep_pairs_osm_oberbayern` runs both on random pairs 1..65536 and
  sources x all, timed at the client like the other baselines, one bin/sql process of the artifact's binary for
  the whole step (`DUCKPGQ_UMBRA_ROOT`, default `~/navindex/artifact/umbra`). A pair count is one statement over a
  pair table. Sources x all is one statement per source, `shortest_path` per (source, vertex) row: Umbra has no
  single-source form, so that shape measures 495,357 point-to-point searches per source, and `shortest_path` returns
  the path, so one statement over 16 sources held 20 GiB of paths (the first dry run of the step was stopped there;
  the harness now stops the Umbra process above 32 GiB, `DUCKPGQ_UMBRA_MEMORY_LIMIT_GIB`). The probes of 18 and
  19 Nov (the artifact's own 1000 queries, Umbra's reported execution time) stay as they are.
- 23 Nov (frozen run on eval-freeze-rc14 complete; archive in repro/results, logs and notes in repro/logs_rc14,
  figures and LaTeX tables outside the repository in ~/sweep/rc14 on the desk). The run was made on a dedicated
  machine of the same instance type (m7a.8xlarge, kernel 6.18), 20 to 23 Nov, 95 steps, 56.7 h, all exit 0, 0
  disagreements, 0 mismatches; the data was regenerated there and equals the desk's. The flat explore variants of
  the CSR ablation crashed at process exit on the tag and were run again on 39181a6d (teardown fix); the author
  counts this as the same run, and the sweep is not repeated. Against rc13 (other machine: build route and baselines
  1 to 10% slower there, so smaller differences are noise): index route, 65,536 random pairs 0.395 -> 0.325 s (SF10),
  3.33 -> 2.50 s (SF100), 10.0 -> 6.52 s (SF300); one pair at SF300 22 -> 3 ms, on graph500-24 207 -> 3 ms; IC13 at
  SF300 29 -> 2 ms; single-pair throughput at 32 clients 928 -> 2,658 q/s (SF100) and 329 -> 822 q/s (SF300); 16
  readers under the writer at SF100: reader median 63.7 -> 26.8 ms, commit median 214 -> 52.6 ms. Worse: BI19 on the
  index route 0.83 -> 1.25 s at SF300 and 0.138 -> 0.171 s at SF100 (build route +7 to 9%; not investigated), index
  size 11.1 -> 14.25 B/edge at SF300 (reverse side). New: OSM Oberbayern with Umbra (1024 pairs: index route 0.504 s,
  Umbra with its navigational index 0.016 s, Umbra without a stored index 2.21 s; index creation 0.086 s against
  2.3 to 2.7 s) and the CSR ablation (graph500-24, 2048 pairs, 32 threads: partitioned 6.14 s, flat variants 12.1 to
  28.7 s).
- 1 to 2 Dec (alternatives to the deep-graph probe, my-beans-yz5j; numbers and method in
  repro/results/probes_1dec_traversal_choice/README.txt; desk machine, rc14 binary against the branch in one
  session; not matrix results). Kept (author, 2 Dec): (1) the sparse check of the lane kernel: the check phase of a
  level expanded by row lookup touches only what the level wrote (`sparse_check`, default true). Lanes forced, probe
  off: OSM Oberbayern 1024 pairs 1.63 s against 3.33 s, Germany 100 pairs 18.9 s against 46.3 s, SF300 65,536 pairs
  5.47 s against 6.63 s, cit-Patents 128 sources x all 0.089 s against 0.188 s, the dense graphs level. (2) Three
  few-sources limits by query shape in place of 16 for all: pairs searched from both ends 512, other lengths 8,
  reach 8 (`few_sources_limit` -1 by default, overrides when set). Against rc14 on the sweep's points: 128 pairs 65
  times faster on graph500-24 and 22 times on datagen-8_4-fb, 16 sources x all 4.7 and 4.6 times, LDBC pairs from
  1024 on 1.1 to 1.4 times, SF10 16 sources x all 1.4 times slower (10 to 14 ms), graph500-24 pairs from 1024 on 2
  to 4% slower (cause not established), the LDBC queries within 2%, the same answers on every point. Known limit of
  (2): no fixed pairs limit fits every graph (dense graphs: single-source at every count, 65,536 pairs on
  graph500-24 1.49 s against 144.9 s on the lanes; LDBC: lanes from 256 to 1024; Germany: lanes at 100, where the
  limit of 512 now costs 66.8 s against 18.9 s). Discarded: the shape statistic of the index epoch (same verdicts as
  the per-query probe on eight graphs, but the probe costs under half a millisecond). The deep-graph probe stays:
  on Oberbayern the rule's single-source searches remain 1.45 to 4.5 times faster than the lanes with the sparse
  check. The gap to Umbra's navigational index on a road network (about 30 to 50 times on pairs) is not a goal of
  this index. Every DuckPGQ number of the rc14 sweep predates these two changes.
- 2 Dec (follow-ups of the kernel-choice audit, my-beans-jwcx; branch kernel-choice-followups, not merged; numbers
  and method in repro/results/probes_2dec_kernel_choice_followups/README.txt; desk machine, not matrix results).
  (1) BI19's loss against rc13 (0.93 -> 1.24 s at SF300) was the per-group hash containers of destinations and
  found distances (a node per destination, 4.5 M for BI19 at SF300), not the order of the source groups: flat
  arrays (7031545d). BI19 1.78 times faster at SF100 and 2.46 times at SF300 against dd619a45 (sum of five sets
  5.46 s -> 2.21 s), k sources x 200 destinations 1.07 to 1.38 times faster from 256 sources on LDBC, the other
  points within 6%, the same answers on 37 points and 30 parameter sets. The order by source id stays for every
  shape (random pairs 65,536 at SF300: 5.55 s against 8.77 s in arrival order). (2) The harness ends a run with
  exit status 3 on an error row and 4 on a disagreement (f5d6c193); `--expected-errors` names the known ones in
  run_all.sh; microbench labels the points after an error `skipped_after_error`. (3) Exploration, off by default
  (`pairs_trial`): a pairs query above 512 pairs times 64 of its searches per source, runs one wave of lanes under
  that time as budget, and continues on the kernel that won. Random pairs 1024 to 65,536 on seven graphs: the
  faster kernel chosen on all 35 points, the same answers; against the fixed rule 19 to 91 times faster on
  graph500-24, 8 to 27 times on datagen-8_4-fb, 2.5 to 6.7 times on cit-Patents; 1.9 to 2.8 times slower on LDBC at
  1024 to 2048 pairs (a fixed 20 to 220 ms: the sample and a wave running alone) and within 5% at 65,536; 1.43
  times slower on Oberbayern at 1024 and 1.04 times at 65,536. A sample of 16 misjudges (half the threads idle).
  Open: whether to enable it, and from which pair count.
- 2 Dec, later (my-beans-1r1w): the two changes meant to precede switching the trial on. Kept: the trial wave
  prepares its working set in pieces and can be abandoned there (graph500-24 at 1024 pairs 0.108 s against 0.168 s).
  Rejected: a budget in thread time (with the wave judged by wall time the trial abandons the lanes on SF100 at
  every count, 10.5 s against 1.94 s at 65,536 pairs; with the wave charged its thread time it is wrong on SF10 at
  2048 and 4096 pairs, because a wave alone spends five times the thread time of a wave among 32). Wall time on
  both sides and a sample of two full rounds (64) is right on all 35 points again; one round (32) misjudges
  cit-Patents. In one session with the fixed rule the trial costs LDBC what it did: 1.8 to 2.6 times at 1024 pairs,
  1.3 to 1.6 at 4096, 1.10 to 1.15 at 16,384, 1.03 to 1.06 at 65,536. The default stays false; the author decides.
- 3 Dec (lanes searched from both ends, after the author's question whether the trial and the limits are fitted to
  the evaluation graphs; README of probes_2dec_kernel_choice_followups, third part). Prototype behind
  `both_ends_lanes` (default false): a wave is two lane waves, from the sources and from the destinations, a level
  at a time on the smaller side. Same answers on 35 points. Against today's lanes 1.03 to 2.08 times faster on
  graph500-24 and datagen-8_4-fb, 1.3 to 2.2 times slower on LDBC, 1.8 times on cit-Patents; against the per-source
  kernel still 15 to 97 times slower on the dense graphs; up to twice the memory. Not the direction but the
  level-synchronous wave is what costs: a wave runs every level in full, a per-source search stops at the first
  shared vertex. The kernels follow different cost laws (waves x graph size against pairs x search size), so a
  choice stays; it should rest on those two quantities. Not kept as a default; the code stays as an experiment.
- 3 Dec, later (pairs cost rule; README of probes_2dec_kernel_choice_followups, fourth part). `pairs_cost_rule`
  (default false): a pairs query above the pairs limit runs 32 of its groups per source, each search counting what
  it read and its levels, and compares 256 x mean work with (edges + vertices) x min(mean levels, 256); no wave is
  run to decide and no time is measured; the ratio between the two sides was fixed at 1 beforehand. Faster kernel
  chosen on all 13 points of the seven known graphs and on all 23 points of six graphs nothing was set on
  (wiki-Talk, kgs, dota-league, datagen-7_7-zf, graph500-22: per source, 5 to 39 times faster than the lanes; LDBC
  SF30: lanes, 2.2 to 5.1 times faster). The two classes are a factor of five apart in the rule's quantity. Cost
  where the lanes win: the sample, 1.4 to 1.6 times at 1024 to 2048 pairs on LDBC, 1.02 to 1.09 at 65,536. Lanes
  are faster for pairs on LDBC only; the fixed rule is wrong on every other graph above 512 pairs. Open: default
  on or not; sources with a few destinations (dota-league at 65,536 pairs falls to the lanes, 7 times slower).
- 3 Dec, evening (author: the cost rule is the default for pairs, its trigger made firm; README of
  probes_2dec_kernel_choice_followups, fifth part). `pairs_cost_rule` defaults to true. The shape is decided per
  source group: a lengths query with pairs and with groups of several destinations is split, each kind by its own
  rule (before, one group with two destinations sent the whole query to the lanes above 8 sources). On 13 graphs,
  50 points: the pairs on the faster kernel on all 50, the same answers; up to 97 times faster than the fixed rule
  where per source wins (graph500-24, 65,536 pairs: 1.58 s against 153.7 s), 1.2 to 2.1 times slower than the
  lanes alone at 1024 pairs on LDBC (the sample), level from 16,384. dota-league at 65,536 pairs 0.52 s against
  2.12 s. IC13, BI19, BI20 unchanged. A sample of 8 misjudges SF100 at 1024 pairs; 16 agrees with 32; 32 kept.
  Consequence for the evaluation: every DuckPGQ pairs number of the rc14 sweep above 512 pairs on a non-LDBC
  graph predates this (graph500-24, datagen-8_4-fb, cit-Patents ran on the lanes there). Open: the lengths limit
  of 8 for groups with several destinations is still a fixed threshold.
- 3 Dec, night (the next sweep; author: needed, without rerunning the other systems where their numbers exist, and
  with the new graphs; README of probes_2dec_kernel_choice_followups, sixth part). `REUSE_BASELINES=1` now covers
  the pair sweeps (DuckPGQ only on LDBC, the three Graphalytics graphs and the road network); new subset
  `validation` (wiki-Talk, kgs, dota-league, datagen-7_7-zf, every system); `microbench_pairs_rule_*` on every graph;
  the merged tables fail when systems disagree. 115 steps with reuse. Dry run of wiki-Talk with every system on the
  desk: a timed-out Memgraph query whose thread still held the session broke the close (crash, then a hang); fixed
  in the harness; third attempt passed. Preview only: Neo4j level with the index route on wiki-Talk pairs at 65,536.
  Not tagged, not started; the rule is frozen as it stands (ratio 1, sample 32) before the validation graphs are
  measured with the other systems.
- 3 Dec, late (the per-source kernel's setup, and thread counts; README of probes_2dec_kernel_choice_followups,
  seventh part). With the cost rule the per-source kernel runs the pairs on most graphs; on wiki-Talk only 22% of
  its CPU time was the search, the rest zeroing two seen bitmaps per search, copying the lists of partitions per
  search and per group, and the allocator. Now the bitmaps come from a pool and a search clears the bits it set,
  and the graph sides are one object per query. 13 graphs, 50 points, same answers: cit-Patents 1.7 to 3.0 times
  faster, wiki-Talk and the graph500 graphs 1.3 to 2.0 times, kgs, dota-league and datagen-7_7-zf 1.2 to 1.6
  times, LDBC level, Oberbayern 2 to 7% slower below 65,536 pairs. graph500-24 at 65,536 pairs: 0.81 s (rc14 sweep
  158.5 s). LDBC queries unchanged. Thread counts 4, 8, 16: the same choices as at 32 on 30 points, all on the
  faster kernel; the sample costs 1.05 to 1.75 times on LDBC at 1024 pairs and at most 6% at 16,384.
- 4 Dec (dry runs before the freeze; README of probes_2dec_kernel_choice_followups, eighth and ninth part). The
  validation steps of kgs, dota-league and datagen-7_7-zf with every system, and the whole reuse step list at SF10
  (56 steps besides them): all passed. Harness: FalkorDB and Neo4j keep a loaded graph (FalkorDB loads 21,000
  edges per second and every step reloaded: 27, 75 and 56 minutes on the three graphs), and a Bolt close gets 30 s
  (a third form of the cancelled-Memgraph-query problem blocked a step for half an hour). Sweep script: the nine
  ablation steps of the lane kernel switch the cost rule off, because with it the pairs of graph500-24 run per
  source and every variant measured 0.055 s. The merged tables of reused baselines and new DuckPGQ rows pass for
  the pair sweeps; for the LDBC queries the check fails on the desk, correctly: desk and sweep machine have their
  own LDBC data and parameter sets, so reuse is valid only on the machine the baselines ran on. Seen in the dry
  runs, to be confirmed by the sweep: Neo4j is the one system near the index route on random pairs of the new
  graphs and ahead on datagen-7_7-zf from 16,384 pairs (3.0 s against 4.3 s at 65,536).
- 8 Dec (author: keep the pin of the lane ablations, look into datagen-7_7-zf, then merge; the next sweep is a full
  one on the sweep machine of rc14; README of probes_2dec_kernel_choice_followups, tenth part). A per-source search
  asked every partition for the row of each vertex it expands: 201 lookups for about five edges on datagen-7_7-zf,
  69% of its CPU time. The index now has a directory of the partitions that hold edges of each vertex, per direction
  (2 B per vertex and partition with a row, 4 B per vertex), built with every epoch (author: part of building the
  index), in memory, the stored format unchanged. 13 graphs, 50 points, same answers: datagen-7_7-zf 1.7 to 2.4
  times faster (65,536 pairs 4.42 s -> 1.87 s), OSM Oberbayern 2.0 times at every count (35.4 s -> 17.7 s),
  cit-Patents and wiki-Talk 1.1 to 1.3 times below 65,536 pairs, the rest within 11%. Cost: index memory +4% (SF300)
  to +30% (Oberbayern), build time +0.2 s of 10 s on datagen-7_7-zf. Suite 8798 assertions in 126 test cases.
- 8 Dec, later (author: LadybugDB joins the sweep; README of probes_2dec_kernel_choice_followups, eleventh part).
  The fork's package is `ladybug` now, 0.23.1 of 29 Nov 2026 (the 0.15.3 of the November probe was the last
  `real-ladybug`). Subset `ladybug` of run_all.sh: every step that measures Kuzu, once more on the fork, under a
  Python 3.11 virtualenv; 158 steps in the full matrix. Dry run at SF10 and on the eight other graphs: all 29 steps
  passed. Preview (one repeat, 60 s): on random pairs faster than Kuzu 0.11.3 on the validation graphs (2 to 3.5
  times on kgs and dota-league, 72 times on wiki-Talk at 128 pairs), 1.7 to 2.9 times slower on sources x all, and
  87 to 900 times behind the index route at 1024 pairs.
- 8 Dec, evening (author: "more than 512 pairs" is a brittle rule; README of probes_2dec_kernel_choice_followups,
  twelfth part). The cost rule now starts where it can run: its sample and one batch of lanes, 288 pairs; fewer
  pairs run per source. The 512 applies only with the rule off. The sample counts while it runs and stops once the
  running sums say lanes; the abandoned searches' pairs join the lanes. 320 to 512 pairs on 13 graphs: worst case
  against the faster kernel 1.38 times (before: 5.12 times, SF300 at 512 pairs per source); the slower kernel at 4
  of 48 points, by 2 to 3 ms on SF10. 1024 pairs on LDBC: SF300 0.267 s -> 0.157 s (the lanes alone 0.137 s), level
  from 16,384; the other nine graphs within 5%; same answers on all 104 points. Suite 8802 assertions in 126 test
  cases. Paper: section 3.3's "more than 512 pairs" becomes "at least 288 (a sample of 32 and one batch of 256)".
  Open: sources with several destinations (next).
- 8 Dec, night (author: the one-destination requirement; README of probes_2dec_kernel_choice_followups, thirteenth
  part). k sources x 200 destinations on 13 graphs. A cost rule with a sample for these groups was tried in three
  forms and rejected: a search from its source costs a large part of a batch, so the sample is dear exactly where
  the lanes win (slower kernel at 19 of 91 points, up to 3.8 times; 1.1 to 1.8 times over the lanes alone where it
  chose them). The lanes alone are within 1.2 times of the faster kernel at 86 of 91 points from two sources on
  (worst 1.81 times, 21 ms), where the limit of 8 was up to 4.3 times off at 8 sources. Kept:
  `few_sources_limit_lengths` = 1, the lanes from two sources on unless the probe finds a deep graph. LDBC queries
  within 6%. A lane wave with a source id outside the graph no longer fails. Sweep: `microbench_lengths_crossover_*`
  for the eight non-LDBC graphs, 166 steps. Paper, section 3.4: "sources with several destinations run on the
  multi-source traversal from two sources on; a deep graph (probe) keeps them single-source".
- 8 Dec, night (author: the directory for single-source searches too; README fourteenth part). The sparse levels of
  a search from its source ask only the partitions the index's directory lists for a vertex. Per-source kernel
  forced, on against off: OSM Oberbayern 1.3 times faster on every point, datagen-7_7-zf 1.07 to 1.41 times, the
  other four graphs level. Suite 8851 assertions in 127 test cases. Paper, section 3.3: "looked up in every
  partition" holds for the multi-source traversal and for the build route; over the index both single-source
  searches use the directory.
- 8 Dec, late (author: a source with several destinations may be worth searches from both ends; README fifteenth
  and sixteenth part). Measured first: the same pairs regrouped as sources with 2 to 16 destinations ran 4 to 100
  times slower than as pairs on the non-LDBC graphs. The pairs cost rule now decides for these groups too
  (`pairs_cost_split`, on): its sample is taken over the query's destinations, and a group with d destinations runs
  as d searches from both ends when the groups of a batch would together read less than half of what the graph
  holds. Regrouped lists: graph500-24 23 to 124 times faster, the other dense graphs 3.9 to 46 times, LDBC on the
  lanes with 0 to 19% for the sample; k sources x 200 destinations: 1.4 to 15 times faster up to 64 sources on eight
  graphs. Known misses: cit-Patents with tens of thousands of searches (1.8 and 4.2 times slower), road graphs at 2
  to 4 destinations not split. The margin of 2 was read off these graphs and no graph was held out. Harness shape
  `grouped`, configuration `no_pairs_cost_split`; sweep steps `microbench_pairs_split_*`, 177 steps. Suite 8936
  assertions in 128 test cases. Paper, section 3.4: three cases (pairs; sources with several destinations: split or
  lanes; deep graph).
- 9 to 10 Dec (author: price and prove a foreign-key requirement for the index route; then: flip the switch and
  report those numbers; branch fk-requirement-probe, README of repro/results/probes_9dec_foreign_key). An edge whose
  vertex row is missing is a hop on the index route and is dropped by the build route's join. Setting
  `duckpgq_csr_index_requires_foreign_key`, on by default since 10 Dec: CREATE INDEX ... USING CSR fails with a
  descriptive error unless each key column has a FOREIGN KEY, and the route choice takes the index only when the
  keys reference the graph's vertex tables (otherwise the query builds its CSR). With the keys DuckDB rejects both
  changes; the correctness oracle has 0 mismatches. Cost, the desk: queries unchanged (65,536 pairs at SF100 1.900 s
  against 1.911 s); commits of 2000 operations 1.5 to 1.9 times slower (9.0 -> 15.0 ms at SF10, 14.0 -> 24.0 ms at
  SF100 in the stream); bulk load 63 to 78 times slower (0.45 -> 35.3 s at SF100), because DuckDB has no ALTER TABLE
  ... ADD FOREIGN KEY and checks every row against the key; used blocks 1.4 to 1.7 times. Still ahead of the other
  systems' commit times at SF10 in the rc14 sweep (Memgraph 28.6 ms, Neo4j 68.5 ms, FalkorDB 109 ms, Kuzu 347 ms).
  Tests of the index's mechanics switch the requirement off; the harness switches it off for the key-less benchmark
  databases. Sweep: the matrix of 8 Dec keeps running on c98aa632; subset `foreign_key` (13 steps) runs after it on
  the same binary and gives the update numbers for the paper. Paper, section 4.1: "creating the index requires a
  foreign key from the source and the destination column of the edge table to the key of the vertex table, and
  CREATE INDEX fails without one, so every edge in the index has both of its vertices".
- 10 Dec (author: keys are the better answer for the vertices of a path; branch fk-requirement-probe). Found while
  the tests were given their foreign keys: `vertices(p)` and `element_id(p)` named a vertex by its key over a CSR
  index and by its row id on the build route and in the SQL translation (keys 30, 10, 20, 40 in that row order:
  [10, 20, 30, 40] against [1, 2, 0, 3]). Unnoticed because nearly every test and benchmark has keys equal to row
  positions. Now keys on every route: `duckpgq_path_vertex_keys(path, source vertex table, destination vertex
  table, interleaved)` fetches the key column by row id; the build route's result and the SQL translation's path go
  through it. Edges stay row ids (an edge table has no key). Limits, stated in the code: an integer key that fits a
  BIGINT (as the index requires; other key types later, the row ids stay for them), and a path over one edge table
  whose two ends are the same vertex table (otherwise the row ids stay). Test path_vertices_are_keys.test (three
  routes, keys not in row order); complex_matching, edgeless_graph and kleene_star now expect keys. The cost of the
  look-up on the build route was not measured. Suite 9158 assertions in 130 test cases. The sweep of 8 Dec is not
  affected: no measured number depends on what vertices(p) lists.
- 9 Dec (author: a finding from reading, a delete reverted after a late commit failure; the sweep of 8 Dec runs on
  c98aa632 without this fix). Confirmed by running it. DuckDB reverts the delete of a commit that fails inside the
  undo-buffer commit by appending the row to the index again (IndexRemovalType::REVERT_MAIN_INDEX*); the CSR index
  logged that as a new edge beside the epoch's. While the row lived, readers saw the edge twice (no effect on
  lengths). A merge fold, the default, then wrote both into the next epoch (4 edges for a table of 3), and a later
  committed delete of the row removed one: the deleted edge stayed traversable. A fold that scans the table was not
  affected, and without a fold the stale tombstone of the failed commit hid the edge by accident. Fix: an append of
  a row the newest epoch holds (its keys and row id are looked up in the epoch; rows above the epoch's largest row
  id are new without a look-up) logs no edge and cancels the tombstones of the reverted delete (dead tombstones:
  never applied, dropped at compaction, not persisted); a delta row an epoch has taken in is undeleted. Test
  csr_index_failed_commit_delete.test (merge fold and scan fold; an edge of the epoch, one a fold took in, one
  still in the log). Cost: one pass over the epoch's row ids at the first append after each fold, on all threads;
  not measured. Suite 9035 assertions in 129 test cases. Paper: the index's claim about failed commits covers
  reverted inserts and, with this commit, reverted deletes; the sweep's numbers do not exercise either.
- 14 Dec (the sweep of 8 Dec on c98aa632, dedicated machine). The matrix stopped on 11 Dec 04:21 UTC at step 63 of
  177, `sweep_pairs_datagen_7_7_zf_client32`: Memgraph with 32 clients ran out of memory at 128 random pairs (87 GB
  resident on a 123 GB machine with Neo4j and FalkorDB beside it; killed by the kernel at 01:32 and, after a
  rerun, at 03:07 UTC). The machine then sat idle for three days: the watcher reported new failures only, not a
  run that had stopped. Author, 14 Dec: the out-of-memory is accepted as Memgraph's result on that graph. The
  step passes `--expected-errors memgraph` for datagen-7_7-zf (run_all.sh; the same edit was made on the machine,
  whose checkout stays c98aa632 otherwise; the original is kept as `~/sweep/rc15/run_all.sh.c98aa632`), the two
  failed attempts' files were moved to `~/sweep/rc15/failed_attempts/`, and the matrix was resumed at 09:13 UTC:
  first the rest of the validation subset (the step kills Memgraph a third time, by design), then the containers
  are started again and the whole matrix continues. For the tables: Memgraph with 32 clients on datagen-7_7-zf has
  measurements at 1 and 16 random pairs (about 34 s and 37 s); from 128 pairs on, and for sources x all, the
  harness writes `timed_out` / `timed_out_inferred` after the error row, and those are out of memory, not timeouts.
  Harness weakness to fix after the sweep: once a server has died, its later points should be recorded as skipped
  after an error, not as timeouts.
- 16 Dec (author's check of the archive). The four update-run steps of the matrix ran with 16 CSR indexes on
  person_knows_person at SF10 and SF100: the microbenchmarks create their variants in the benchmark database with
  CREATE INDEX IF NOT EXISTS and leave them, update-run copies that database and re-creates only the benchmark
  index. Mean update 21.8 ms where one index takes 9.2 ms (SF10), 205 ms against 33.2 ms (SF100); queries
  unchanged. The concurrent driver drops the other indexes of its copy itself (dropped_other_indexes=15 in the
  matrix's logs), so those steps were not affected. On the sweep machine the four steps were rerun after
  refresh-indexes (first runs kept); in the harness update-run now drops the variants from its working copy
  (drop_index_variants) and records their number per row (index_variants_dropped), so the step does not depend on
  what an earlier step left in the database. Checked on a private SF10 database with two variants: both dropped
  from the copy, the base untouched, all steps agree.
- 16 Dec (author: the samples). (1) The one-pair point of the sweep is now the first pair of the random sample that
  has a path (`ensure_first_reachable_pair`: the first 256 rows searched over the benchmark index; table
  `benchmark_pairs_1_reachable`, a name of its own so that no earlier export is taken for it; the choice is kept
  in `benchmark_pair_choice` and printed). In the sweep of 8 Dec the sample's first pair had no path at SF100 and
  on wiki-Talk, so the point timed a search that ends empty; on the other graphs the first pair has a path and
  stays the pair. Desk: wiki-Talk takes row 1 of the sample (2 -> 1396271, length 4), SF10 row 0. (2) cit-Patents is
  taken out of `microbench_lengths_crossover` and `microbench_pairs_split`: all 15 points reached 0 pairs (the
  samples' sources are the oldest patents of a DAG), and a sample with paths would be built from reachability
  itself; the sweep on cit-Patents is sources x all and is not affected. The matrix has 174 steps.
- 16 Dec (author: the plot script). `scripts/plot_sweep_results.py` selects every input by sweep step, through the
  `Wrote` line of the step's log (`DUCKPGQ_LOGS_DIR`), and no longer by "newest file of a pattern": in the sweep of
  8 Dec the LadybugDB steps wrote later files of the same patterns, so the fixed-cost table lost the other systems,
  the update table took the run with the keys and the concurrency pattern matched the `_fk_` files. Rule: a figure
  or table that compares systems takes the sweep step's file; an ablation compares configurations inside one
  step's file, and a step that runs with the pairs cost rule off is never pooled with another step's default.
  Every output prints the files it used (`uses <step>: <file>`), notes, and `MISSING` for cells without input.
  New: `explore_scaling.pdf` (SF300, seconds against 1 to 32 threads, five explore variants, 2,048 random pairs and
  1,024 sources x all, from microbench_explore_scaling_sf300 only: the variants step measured 65,536 pairs),
  `graphalytics.tex` over eight graphs (1,024 sources x all; 65,536 random pairs with the rule and with it off,
  from the pairs-cost-rule step; the fastest other system by name; cit-Patents without pairs columns),
  `update_stream.tex` with two DuckPGQ rows (index with the keys, index without) and `fixed_costs.tex` with
  LadybugDB and columns for load after a restart and bulk load with and without the keys (empty until those runs
  are in). Removed: the numbering table and the crossover figures. Memgraph's out-of-memory rows with 32 clients on
  datagen-7_7-zf are shown as such, not as timeouts. Checked against the raw files: the update table's DuckPGQ
  cells, the LDBC index cells, the explore figure's 180 rows. Outputs of this run are in `~/sweep/rc16_out` on the
  desk, nothing under paper/.
- 16 Dec (author: Umbra on SNB). Run on the sweep machine with the sweep's binary, the matrix's pair sweep at SF10
  and SF100, Umbra without a stored index and with its navigational index, each beside DuckPGQ's index route (all
  completed points agree). Seconds per query, median of three, 32 threads. SF10 random pairs, 1 / 1,024 / 65,536:
  Umbra 0.313 / 1.15 / 52.6; with the navigational index 0.021 / 0.164 / 8.58; DuckPGQ index 0.002 / 0.018 / 0.281.
  SF100 random pairs, 1 / 1,024 / 16,384: Umbra 2.55 / 14.3 / 177, over 600 s at 65,536; DuckPGQ 0.003 / 0.104 /
  0.566. The navigational index (a contraction hierarchy) was not built at SF100 within the step's two hours (32
  cores, 8 GB): no rows. Sources x all, numbers only (one shortest_path call per destination is not a single-source
  search): SF10 Umbra 31.7 s for 1 source, 356 s for 16, over 600 s from 128; with the navigational index 8.5 s and
  85.6 s, over 600 s from 128; SF100 over 600 s for 1 source; DuckPGQ 0.003 to 0.080 s at SF10. Decided (author):
  the random-pairs rows go in beside the other systems, sources x all stays out of the figures. The plot script
  reads the steps `sweep_pairs_sf<N>_umbra[_navindex]` from a top-up folder after the matrix's steps, draws them in
  the random-pairs panels only, and reports a step that was stopped at its time limit. Results: bucket
  `rc15/rc15_umbra_snb.tar.gz` (sha256 de6905ba...).
- 16 Dec (author: the follow-up runs on the sweep machine, all steps exit 0, all answers agree). The instance had
  been stopped and started; the sweep's binary is slower in today's runs than in the matrix's rows (BI19 SF300
  0.456 -> 0.54 s, 65,536 pairs SF100 1.94 -> 2.2-2.3 s), cause not found, so each run is compared with the
  DuckPGQ rows of the same run. (1) Control, sweep binary c98aa632 against merged e10f1dd5, back to back in two
  alternating rounds: within 8 % on BI19/BI20 SF300, 65,536 pairs and 1,024 sources x all at SF100 and the update
  stream; the merged binary is about 10 % slower at 2,048 pairs (0.119 against 0.103-0.111 s) and in the 16-reader
  commit median (56 against 50-51 ms). The earlier "merged is slower everywhere" compared across days and is
  withdrawn. (2) Keys on the build route, mean commit without -> with: SF10 8.1 -> 17.9 ms, random pairs 8.6 ->
  18.2, one thread 29.4 -> 38.0, SF100 21.9 -> 82.5 ms; queries unchanged. The cost is DuckDB's key checks, the same
  as on the index route. Concurrency, commit median / p99 without -> with: SF10 4 readers unpaced 15.5 / 24.9 ->
  27.8 / 43.5 ms; both routes checked 18.5 / 32.9 -> 30.8 / 46.5; SF300 16 readers, fold ratio 0.0005, 97.8 / 184
  -> 168 / 343 ms. (3) Fixed costs at SF10 / SF100 / SF300, median of three: INSERT ... SELECT of the stored rows
  into the re-created edge table 0.018 / 0.10 / 0.32 s without the keys, 2.58 / 36.9 / 134 s with them; CREATE
  INDEX unchanged (0.16-0.18 / 1.5 / 4.0-4.1 s); used size of a fresh copy 80 -> 130, 664 -> 1,148, 1,936 -> 3,378
  MiB; the index's load on the first query after a restart 26 / 90 / 178 ms, the same without the keys. (4) The
  four update-run steps with the harness fix (c6537285): the step drops the variants itself (2 at SF10, 1 at
  SF100); mean commit over the index 9.9 ms at SF10, 38.7 ms at SF100. (5) One-pair point with the first pair of
  the sample that has a path (54826e7f): SF100 and wiki-Talk take row 1 (length 4 both); DuckPGQ index and build,
  Neo4j, Kuzu, FalkorDB, Memgraph, Neo4j GDS and LadybugDB measured; not measured with the new pair: the
  32-connection rows, the recursive CTE and 2023 UDF baselines, Umbra, and the one-pair column of the SF100
  microbenchmarks (ablation table). The plot script reads `one_pair_<graph>` steps before the sweep's. Archive:
  bucket `rc15/rc15_followups_16dec.tar.gz` (sha256 370b4378...), with probes_9dec_foreign_key.
- 17 Dec (author: the rest of the one-pair points; "do this indeed"). Sweep machine started for it and stopped
  again; seven steps, all exit 0, all answers agree, the pair is row 1 of the sample at SF100 and on wiki-Talk as
  on 16 Dec. SF100, one pair with a path of length 4, first repeat: DuckPGQ index 0.002 s, DuckDB recursive CTE
  0.464 s, DuckPGQ 2023 UDFs 0.376 s, Umbra 2.40 s, with 32 connections Memgraph 1.30 s, FalkorDB 0.057 s, Kuzu
  0.101 s, LadybugDB 0.155 s; wiki-Talk with 32 connections measured too. The SF100 microbenchmark's one-pair
  column was measured for all 39 configurations (step `microbench_one_pair_sf100`): the ablation table takes the
  whole column from that step, checking that each configuration ran with the settings of the main run; every
  configuration takes 0.002 s (0.001 s with one thread), so one pair does not separate the mechanisms. No one-pair
  cell is missing in the outputs any more. Bucket: `rc15/rc15_one_pair2_17dec.tar.gz` (sha256 17675aa6...).
- 17 Dec (author: "we go for 2.0.0"; control on the DuckDB release, records, three checks; no sweep). The measured
  binary is on DuckDB 45f4fdf3 (12 Oct, a development commit); v2.0.0 is d54cbbe3 (20 Oct). Branch
  `pathfinding-duckdb-2.0.0` (410e829e) moves the submodule and `.github/duckdb-version` to v2.0.0 with no source
  change: 740 targets build, the suite passes (9,257 assertions in 131 test cases), stored databases and CSR
  indexes of the earlier build open. Control on the sweep machine, three sides alternating in two rounds (sweep
  binary; release = eval-freeze-rc16 on v2.0.0 with its own shell; merged = e10f1dd5's extension in the sweep's
  shell, so that release / merged is DuckDB alone), nine steps each, all 54 exit 0, all answers the same. Ratios
  release / sweep per round: BI19 SF300 0.98 / 0.99; 65,536 pairs SF100 index 1.01 / 1.00, build route 1.01 / 1.00;
  1,024 sources x all 1.09 / 1.02 (1.00 / 0.99 against merged); update stream SF100 mean commit 0.99 / 0.99; SF10
  with keys 1.03 / 1.03; CREATE INDEX SF100 0.97 / 0.97; load with keys 0.99 / 0.98, without 1.01 / 1.02;
  recursive CTE SF10 2,048 pairs 1.00 / 0.99 (125.7 s). Outside 0.90 to 1.10, none with the same sign beyond 10 % in
  both rounds: one source x all SF100 (index 1.06 / 1.12 at 17-19 ms, build 0.97 / 1.17), 128 pairs (1.06 / 0.83),
  16-reader commit median (1.12 / 0.84) and p99 (0.81 / 0.70, release faster). The paper can name DuckDB 2.0.0 for
  the measured numbers on this evidence; the numbers stay those of the sweep. Records: `repro/ENVIRONMENT.txt` is
  new (instance m7a.8xlarge, gp3 1,000 GiB with 16,000 IOPS and 1,000 MiB/s, GDS 2.13.14, LadybugDB 0.23.1, Umbra
  v0.2-1423-g7c87fba6e, -O3 -march=x86-64-v3 for DuckDB and the extension, shell v2.0.0-dev87387, vertices and edges
  of the eleven graphs); `repro/environment.sh` asks the metadata service with a token and waits for GDS. One pair
  at microsecond resolution, Neo4j with more memory and the fold threshold: numbers and method in
  `repro/results/probes_17dec_release_control/README.txt`. Two statements of the text to check against them: Neo4j
  with heap 31G and page cache 64G is 4 to 7 % slower than with 16G and 16G at SF300 on BI19, 1,024 and 16,384
  pairs (not "within two percent"), and at SF10 LadybugDB's one pair (1.23 ms) is level with the index (1.33 ms
  including a 0.29 ms stamp statement). Archive: bucket `rc15/rc15_release_control_17dec.tar.gz`.
