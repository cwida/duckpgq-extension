# Microbenchmark switches (W19)

Terminology: the paper calls these microbenchmarks (decided 26 Oct); earlier notes say microbenchmark.

26 October 2026. An inventory of every mechanism in the path-finding operator and the CSR index that changes
measured query time, whether it can be switched at runtime, and the sweep that measures each one. The harness
side is `scripts/pathfinding_benchmark.py microbench` (section 4); the results feed the microbenchmark subsection of the
evaluation. File references are to the tree at the time of writing.

## 0. Terms

Query shapes are named by their counts and the kernel they run on:

- **many-pair lists**: 16384 or 65536 random pairs, 8 or 32 MS-BFS batches of up to 512 lanes per wave (the lane
  kernel);
- **one-batch lane queries**: 128 to 2048 random pairs, a single MS-BFS batch;
- **sources x all**: k sources, every reachable vertex (reach mode, the per-source kernel), k = 1, 128, 1024;
- **single searches**: 1 pair or 1 source (the per-source kernel), IC13 and BI20 in the LDBC set;
- **same destination**: N sources to one destination (reverse orientation over the reverse side of the index).

Every ratio in this document and in the plan states its direction, "1.5x faster" or "1.3x slower", relative to the
named baseline.

## 1. The microbenchmarks the paper needs

The evaluation claims rest on a handful of design decisions. Each needs one row in a microbenchmark table showing
what the decision is worth, measured on the shapes where it applies (SF10 and SF100, 32 threads, 3 repeats,
600 s timeout, both routes unless stated).

| # | Decision | Switch (config name in the harness) | Shapes where it shows |
|---|---|---|---|
| A1 | Lengths group by source (29 Oct): per-source frontier kernel for few sources, MS-BFS waves of one lane per source otherwise; `no_source_grouping` runs the former one-lane-per-pair batches | `no_source_grouping`, `no_few_sources_rule`, `no_lane_waves` | many-pair lists (lanes win), same destination and sources x all (per-source wins) |
| A2 | Batch scheduling: min(batches, threads) worker groups with task_edges-sized level tasks vs one event per batch, fixed shapes G x W, edges per task | `scheduling` group: `no_grouped_batches`, `sched_g<G>_w<W>`; `task_edges` group: `task_edges_<N>` | random pairs 2048 / 16384 / 65536 at SF10, SF100, SF300 (the crossover figure) |
| A3 | Stop a source's search once its destinations are found | `no_early_termination` | random pairs with few sources, same destination |
| A4 | Sparse expansion by row lookup vs partition sweep | `dense_frontier`, `sparse_frontier` | sources x all (frontier grows to the whole graph), same destination (small frontiers) |
| A5 | Reverse side of the index (the benchmark index has it since 18 Nov): reverse orientation for many sources to few destinations, search from both ends for a source with one destination | `no_reverse_orientation`, `no_reverse_index` (the index of rc13), `one_end` (group `bidirectional`); `reverse_index*` create their own index with the same options as the baseline's | same destination, index route; directed graph needs the reverse side |
| A6 | Reach mode instead of a pair list for sources x all | `pair_mode` | sources x all |
| A7 | Snapshot cache over the index | `no_snapshot_cache` | every shape on the index route; the difference is the overlay packing per query, visible once the change log is non-empty (combine with the update workload) |
| A8 | Pair deduplication | `dedupe_pairs` | random pairs (no duplicates: pure overhead) and a duplicated pair table (to add) |
| A9 | Partition count | `light_partitions_4` | all shapes; index route rebuilds the index with the new count |
| A10 | Thread scaling | `threads_1/2/4/8/16` | random pairs 65536, sources x all 1024 |
| A11 | MS-BFS lane width | build-time `cmake -DDUCKPGQ_LANE_LIMIT=64|128|256|1024` (separate builds, section 3; `DUCKPGQ_EXTENSION` picks the build) | random pairs; 256 lanes measured 27 Oct: same time and misses as 512 at SF10 and SF100 |
| A12 | Fold ratio and overlay size | `update-run --fold-ratio`, configs `index_auto` vs `index_nofold` (existing) | update workload |
| A14 | Partition geometry (W32): vertices per partition instead of 2 x threads partitions | `partitions` group: `partitions_4096 .. 65535` (one index per geometry) | random pairs 2048 / 65536 and sources x all 1024 at SF10, SF100 |
| A13 | Explore-phase memory traffic (W31 step 3): frontier summary bitmap, per-source bitmap test on dense levels, row-lookup expansion on sparse levels, visit-line prefetch | `memory` group: `plain_explore`, `no_frontier_bitmap`, `bitmap_filter_on/off`, `no_sparse_levels`, `sparse_levels_8/64`, `visit_prefetch_8` | random pairs 2048 / 16384 / 65536 at SF10, SF100, SF300; measured 27 Oct: plain -> default 1.14x (SF10), 1.37x (SF100), 1.68x (SF300) on the index at 65536 pairs |

## 2. Inventory

Options are `SET experimental_path_finding_operator_<name>` unless written in full. "Always on" means the code path
has no switch; the right-hand column says what a microbenchmark would need.

### 2.1 Switchable today

| Mechanism | Control | Default | Notes |
|---|---|---|---|
| Source grouping | `source_group_ratio` | 4 (<= 0 off) | lengths always group by source since 29 Oct (the ratio threshold is gone); <= 0 runs the former MS-BFS batches of one lane per pair, the microbenchmark baseline; SHORTEST_PATH and REACH always group |
| Few-sources rule | `few_sources_limit` (new, 26 Oct) | 16 (0 off) | at most this many distinct sources always uses the per-source kernel |
| Few-sources limit by query shape (1 Dec) | `few_sources_limit_pairs`, `few_sources_limit_lengths`, `few_sources_limit_reach` | 512, 1 (8 up to 8 Dec), 8 | apply when `few_sources_limit` is -1 (its default; 16 for every shape up to rc14): pairs whose groups are all searched from both ends (only with `pairs_cost_rule` off since 8 Dec; with it the limit is the rule's sample + 255 = 287), other lengths queries, reach. An explicit `few_sources_limit` overrides the three (`single_source_kernel` = 1000000, `multi_source_dedup` = 0); the strategy string reports `few_sources_shape` and `few_sources_limit` |
| Deep-graph rule (new, 19 Nov) | `deep_graph_levels` | 16 (0 off) | more sources than `few_sources_limit` still use the per-source kernel when the graph around them is deep and sparse: a bounded serial search from 3 of the sources (`GraphShapeProbe`) is still expanding after this many levels without having discovered 4096 vertices or scanned 65536 edges; the majority decides (two that agree end the probe). A probe that runs out of vertices or reaches a budget is not deep. Strategy keys `shape_probe`, `shape_probe_outcomes`, `shape_probe_max_levels`, `shape_probe_us` |
| Deep-graph rule: partition limit (19 Nov) | `deep_graph_partitions` | 32 (0 no limit) | the deep-graph rule applies to at most this many CSR partitions: a single-source search looks every frontier vertex up in every partition, so on a large deep graph the lanes are faster again (Oberbayern in 121 partitions: per source 13.40 s, lanes 3.65 s for 1000 pairs; Germany, 150 partitions, 100 pairs: 67.6 s against 47.0 s). Above the limit the strategy reports `shape_probe=too_many_partitions` and the source count decides |
| Order of the source groups (19 Nov) | `sort_source_groups` | true | the groups are ordered by the vertex id of their source before the waves take them 256 at a time, so a wave's sources are neighbours in the id space; false keeps the order of first appearance in the pairs (config `arrival_group_order`). Shows on many distinct sources where the ids follow the graph's structure (LDBC knows, edges from the smaller to the larger person id: 65,536 random pairs at SF300 1.50 times faster with the pairs sorted below the operator, rc13, probe of 18 Nov); no difference on the undirected index or graph500-24 |
| Per-source searches in rounds (29 Oct) | `source_search_rounds` | true | paths, reach and few-source lengths run at most budget / (vertices x 13 or 25 B) searches at once (at least 1, at most the threads), threads divided over them, arrays allocated at start and freed at the end after the pairs' results are extracted; false starts every search at once (the former behaviour) |
| Target early termination | `target_early_termination` (new) | true | a group stops once every destination is reached; `SourceGroupTargets` set/bitmap switch at 64 x expected > V stays hard-coded |
| Search from both ends (18 Nov, my-beans-zlnm) | `bidirectional_pair` (new) | true | per-source kernel: a source group with exactly one destination runs `BidirectionalPairSearch` (forward from the source, backward from the destination, the smaller frontier first, stops at the first vertex both sides have seen); needs a reverse side with row lookup (index `WITH (reverse = true)`, an undirected index, or reverse orientation) and `target_early_termination`; strategy key `bidirectional_searches` = groups searched this way; false searches from the source only |
| Sparse vs dense frontier expansion | `sparse_frontier_divisor` (new) | 64 (0 always sweeps; 1 always looks up rows) | per-source kernel only; needs row lookup (not on streaming segments). A level is looked up when frontier x divisor < vertices, so a larger divisor sweeps earlier: the configuration `sparse_frontier` set 2 000 000 000 until 18 Nov 2026 and swept every level like `dense_frontier`; ablation A4 up to rc13 therefore compared sweep with sweep and must be rerun |
| Frontier summary bitmap (lane kernel) | `frontier_bitmap` | true | one bit per vertex in the working set, built in the check phase; lists the frontier of sparse levels |
| Bitmap test per source on dense levels | `frontier_bitmap_filter` | -1 (on when one working set > `bitmap_filter_working_set` = 32 MiB) | SF100: 1.2-1.6x; SF10: 10% overhead, hence off there |
| Sparse levels of the lane kernel | `sparse_level_divisor` | 16 (0 sweeps every level) | active vertices x divisor < V: row lookup of the active list per partition instead of the sweep |
| Sparse check of the lane kernel (1 Dec) | `sparse_check` | true | on a level expanded by row lookup the check phase visits only the vertices the level wrote, clears the frontier's lane words only and hands the next level its frontier as a list; false passes over every vertex after every level, as up to rc14 (`no_sparse_check`) |
| Directory of partitions by vertex (8 Dec) | `pair_search_directory` | true | (since 8 Dec also the sparse levels of a search from its source; `source_search_directory` in the strategy string) a search from both ends asks only the partitions that hold edges of the vertex it expands, listed by a directory the CSR index builds with every epoch; false asks every partition (the directory is still built) |
| Pairs cost rule (3 Dec) | `pairs_cost_rule`, `pairs_cost_sample`, `pairs_cost_ratio_percent` | true, 32, 100 | the source groups of a lengths query with one destination (its pairs; a query that also has groups with several destinations is split by group), when there are at least sample + 256 of them (288; fewer run per source; 8 Dec, before: more than `few_sources_limit_pairs`), run a sample per source; each search counts what it read and its levels; the remaining groups run per source when 256 x mean work is below (edges + vertices) x min(mean levels, 256) x ratio, on the lanes otherwise. The comparison is made on the running sums after every level, and the sample stops once it says lanes: its unfinished groups join the lanes (`pairs_cost_sample_stopped` in the strategy string). Replaces the deep-graph probe for the pairs; false is the fixed rule before it (`no_pairs_cost_rule`) |
| Lanes from both ends (3 Dec, experiment) | `both_ends_lanes` | false | a pairs query on the lanes runs every wave as two lane waves, from the sources and from the destinations over the other side of the graph, a level at a time on the side with the smaller frontier; two working sets per running wave. Measured and not adopted (`both_ends_lanes`) |
| Split of a source's destinations (8 Dec) | `pairs_cost_split` | true | with `pairs_cost_rule`: a query with source groups of several destinations takes the rule's sample over its destinations; a group with d destinations runs as d searches from both ends when 2 x d x mean work x min(groups, 256) is at most edges + vertices, otherwise as one search from its source (a lane from two sources on, per source on a deep graph). false: always one search from the source (`no_pairs_cost_split`). Shape `grouped` of the microbenchmarks (`--group-destinations`) |
| Foreign-key requirement of the CSR index (10 Dec) | `duckpgq_csr_index_requires_foreign_key` | true | CREATE INDEX ... USING CSR fails unless each key column of the edge table has a FOREIGN KEY, and a path query takes the index only when the keys reference the graph's vertex tables (otherwise it builds its CSR). false: the index is created and used without keys, as before; the harness sets it for the benchmark databases, which declare none, and `--knows-schema fk` of `update-run` and `update-concurrent` declares the keys on the working copy |
| Pairs trial (2 Dec, experiment) | `pairs_trial`, `pairs_trial_sample`, `pairs_trial_margin_percent` | false, 64, 100 | a lengths query of more pairs than `few_sources_limit_pairs`, every group searched from both ends, runs a sample of its groups per source (rounded up to full rounds of one search per thread) and times them, then one wave of lanes whose budget is that time scaled to the wave's groups; within the budget the remaining groups run as lanes, over it the wave is abandoned and the unfinished groups run per source. Replaces the fixed limit's verdict and the deep-graph probe for this shape (`pairs_trial`) |
| Destination sub-range tasks (lane kernel) | `sub_range_tasks` | true | when batches x partitions < threads, each partition's destination range is split; rows are sorted by destination so a task reads only its slice |
| Visit-line prefetch | `visit_prefetch` | 0 (off) | rows ahead in the partition's source list; neutral within 3% at every scale factor |
| Snapshot cache | `snapshot_cache` (new) | true | `CSRIndex::BuildSnapshot` skips both the hit test and the store when false |
| Grouped batches | `grouped_batches` | true | The grouped batch scheduler (W31, simplified 3 Nov): min(batches, threads) worker groups, bounded by `working_set_cap`, each running one batch at a time on a reusable working set; a group's level runs on its share of the threads (threads / groups), each split into one task per `task_edges` edges of the graph (at most the threads in all), so a large graph pools the tasks of all groups and a small one (SF10) keeps one task per group. False runs one event per batch. `max_concurrent_batches` / `threads_per_batch` fix the shape for the `sched_g<G>_w<W>` configurations. The `run` subcommand's `--grouped-batches` flag defaulted to false until 26 Oct, so the 21 Oct DuckDB-only sweep (`summary_*_comparison` files) ran without grouped batches |
| Workers per batch / concurrent batches | `threads_per_batch`, `max_concurrent_batches` | 0 (derive) | |
| Edges per level task of a worker group | `task_edges` | 4194304 | `task_edges` group, 3 Nov sweep (SF10 needs one task per group, SF100/SF300 are flat from 65536 to 4M and lose 5-28% at 16M / 0); 0 = the thread share only |
| Reverse orientation | `reverse_orientation_ratio` | 4 (<= 0 off) | ITERATIVE_LENGTH only; feasible with symmetric edges, an index `WITH (reverse = true)`, or the legacy CSR |
| Reverse side of the index | `CREATE INDEX ... WITH (reverse = true)` | off | storage format 2 |
| Undirected aliasing | `CREATE INDEX ... WITH (undirected = true)`, `-[]-` in MATCH, cache key suffix `|undirected` | off | reverse search over forward partitions |
| Pair deduplication | `deduplicate_pairs` | false | ITERATIVE_LENGTH without an index snapshot |
| Reach mode planning | `reach`, `reach_filtered` | true, false | MATCH only; the harness calls `reachoperator` directly |
| Partition count | `partition_vertices` (new, 27 Oct), else `light_partition_multiplier` and `SET threads` | 65535 (floor 8 partitions) | partition_vertices > 0 sets ceil(V / partition_vertices) partitions, otherwise threads x (1 + max(1, multiplier)); width <= 65535 vertices; the index freezes the count at CREATE INDEX, so the harness builds one index per geometry |
| Fold ratio | `duckpgq_csr_index_fold_ratio` | 0.1 (0 off) | manual `duckpgq_csr_index_fold(table, index)` |
| Push/pull, bidirectional kernels | marker function name (`pushpulliterativelengthoperator`, `bidirectionaliterativelengthoperator`), `push_pull_frontier_gate` (2), `build_reverse_csr` | legacy global-CSR input only | not reachable from MATCH; harness modes `pushpull_operator`, `bidirectional_operator` |
| Heavy/light partition split | `heavy_partition_fraction` (0.75), `light_partition_multiplier` | legacy CSR build only | not exercised by the buffered or index paths |
| Thread count | `SET threads` | | feeds partition count, worker counts, Finalize parallelism |
| Instrumentation | `benchmark`, `benchmark_lane_activity`, `benchmark_prefix` | false | keep off in microbenchmarks |

### 2.2 Hard-coded, kept that way

These are structural constants whose microbenchmark would not inform a design decision in the paper, or whose effect is
covered by a switch above. They stay as they are, listed here so the inventory is complete.

| Constant | Value | Where |
|---|---|---|
| MS-BFS lane width `LANE_LIMIT` | 512 | `utils/duckpgq_utils.hpp`; overridable at build time since 26 Oct (`-DDUCKPGQ_LANE_LIMIT`) |
| Pair batch | one vector, `STANDARD_VECTOR_SIZE` = 2048 pairs (four lane waves) | operator sink |
| `EDGES_PER_WORKER` | 65536 | minimum work per worker in `ChooseWorkerCount` |
| `FRONTIER_SLICE` | 256 | work unit of the sparse expansion |
| `SourceGroupTargets` set-to-bitmap switch | 64 x expected targets > V | |
| Single-source zero-copy path | always when every pair has the same source | `TryGetExactSingleSearchSource` |
| Row-bucket index for sparse row lookup | always built, about two rows per bucket | `compressed_sparse_row.hpp` |
| Dictionary form (dense bitmap / identity / sorted keys) | dense when range <= 16 x edges + 4096 | `CSRIndex::BuildDictionary` |
| `MAX_RETAINED_EPOCHS` | 2 | memory after a fold, not query time |
| Change groups, delta id pre-resolution | always | snapshot visibility |
| `REACH_SLICE` | 65536 vertices per output slice | reach source |
| `EDGE_SLICE_SIZE` (index build and companion packing) | 65536 | CREATE INDEX time |
| Partition build order (largest first), `RADIX_BITS` = 11 | | per-query build only |
| Parallel Finalize (pair analysis) | threads = `SET threads` | no serial switch; `threads_1` covers it |
| Dead option `task_size` | registered, never read | to be removed before the freeze |

### 2.3 Switches that could still be added

Only if the writing needs the number. Each is a one-line gate.

- `bidirectional` over the index (W28 step 4) if the random-pairs microbenchmark wants a second kernel to compare with.
- A lengths-only index (no row ids, about 8 B/edge less) for the storage discussion; today the index always keeps
  row ids for path reconstruction.
- A serial pair-analysis switch, if the Finalize share at 65536 pairs needs isolating beyond `threads_1`.
- Moving the snapshot-cache hit test before the visibility pass (an optimisation, not a switch): today a hit
  still pays the per-delta and per-tombstone `CanFetch` loops.

## 3. Lane width builds

`LANE_LIMIT` is a compile-time constant (the bitsets are `std::bitset<LANE_LIMIT>`). The CMake option
`DUCKPGQ_LANE_LIMIT` passes it as a define:

```
GEN=ninja EXT_FLAGS="-DDUCKPGQ_LANE_LIMIT=256" make release
```

builds into the same `build/release` directory, so lane-width variants are separate builds run one after another
(copy `build/release/extension/duckpgq/duckpgq.duckdb_extension` aside and point `DUCKPGQ_EXTENSION` at it, or run
the microbenchmark between builds). The legacy scalar UDFs share the constant.

## 4. The harness

```
python3 scripts/pathfinding_benchmark.py microbench --scale-factor 10 --threads 32 --repeats 3 --timeout-s 600 \
    [--routes build index] [--configs all | kernel | index | reach | threads | <names>] \
    [--shapes random same_dst multi_source] [--pair-counts 1 128 1024 65536] [--source-counts 1 128 1024]
python3 scripts/pathfinding_benchmark.py microbench-table data/ldbc-pathfinding/results/sf10/microbench_*.csv
```

One configuration is a set of `SET` overrides, an optional `CREATE INDEX WITH` clause (the index route creates and
keeps a separate index per clause, `pathfinding_benchmark_csr_reverse_true`), and the pair-list form of the
sources x all shape (`pair_mode`). Every point runs in a fresh process with the timeout; a timed-out point skips
the larger points of its shape for that configuration. Rows carry `config` and `settings`, the result CSV is
`microbench_<sf>_threads<t>_<ns>.csv`, and the table prints each configuration as mean seconds with its ratio to
the baseline. The driver checks that every configuration returns the same reachable count and length sum per
point.

Configurations (groups in `MICROBENCH_GROUPS`): `kernel` = baseline, no_grouped_batches, dedupe_pairs,
threads_per_batch_4, no_source_grouping, no_few_sources_rule,
no_early_termination, dense_frontier, sparse_frontier, light_partitions_4; `index` = baseline, no_snapshot_cache,
reverse_index, reverse_index_forward_only, no_reverse_orientation; `reach` = baseline, pair_mode; `threads` =
baseline, threads_1/2/4/8/16.

## 5. Plan

1. Smoke at SF10 (1 repeat, pair counts 1/128/1024, sources 1/128) to check every configuration runs and agrees.
2. Full microbenchmark at SF10 and SF100 on the current build, 3 repeats: `all` configurations, all three shapes.
3. Lane-width builds (64, 128, 256, 1024) on random pairs at SF10.
4. Freeze (tag `eval-freeze-rc1`), then the frozen rerun includes the microbenchmark as a `run_all.sh microbench` step.
