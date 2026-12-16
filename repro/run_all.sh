#!/usr/bin/env bash
# The full measurement matrix of the paper, in the order it was run. Every step is resumable:
# a finished step leaves logs/<name>.done and is skipped on rerun. Total wall time on the paper
# machine was roughly 3.5 days, dominated by the baselines at SF300 (10 minute timeouts) and the
# FalkorDB/Neo4j update workloads (about 30 minutes each).
#
# Subsets:  ./run_all.sh fixed | sweep | graphalytics | road | validation | ladybug | ldbc | client | native | microbench | throughput | updates | all   (default all); foreign_key is run on its own
set -euo pipefail
source "$(dirname "$0")/common.sh"
cd "${REPO_ROOT}"
what="${1:-all}"
COMMON=(--threads "${THREADS}" --repeats "${REPEATS}" --timeout-s "${TIMEOUT_S}")
NOTE="repro $(git rev-parse --short HEAD) $(hostname)"
# Steps written for one scale factor run only when SCALE_FACTORS lists it (SCALE_FACTORS=10 is the dry run of the matrix)
has_sf() { [[ " ${SCALE_FACTORS} " == *" $1 "* ]]; }
# REUSE_BASELINES=1: the other systems are not run again on the graphs they were measured on. Their software, data,
# pair and source samples and parameter sets are those of the earlier run (the samples are tables of the databases,
# unchanged since 29 Oct), so only DuckPGQ's numbers can differ. The steps with baselines run DuckPGQ only, under
# step names with a _duckpgq suffix; the baseline-only steps (the client-thread passes) are skipped; the table
# printers take the newest file per system and shape, so the baselines' earlier rows stand, and they fail when the
# systems of a point then disagree on the answer. The validation graphs are new and always run every system.
REUSE_BASELINES="${REUSE_BASELINES:-}"
if [ -n "${REUSE_BASELINES}" ]; then
  FIXED_SYSTEMS=(--systems none); LDBC_SYSTEMS=(--systems duckpgq_build duckpgq_index); REUSE_SUFFIX="_duckpgq"
  SWEEP_SYSTEMS=(--systems duckpgq_build duckpgq_index)
else
  FIXED_SYSTEMS=(); LDBC_SYSTEMS=(); REUSE_SUFFIX=""; SWEEP_SYSTEMS=()
fi

# The ablations of the lane kernel itself (explore variants and scaling, scheduling, memory traffic, partition
# geometry) compare variants of the lanes on random pairs. Since 3 Dec the pairs of a query above the pairs limit
# choose their kernel by the cost rule: on graph500-24 they run per source, where every variant takes the same 0.055
# s (dry run of 4 Dec), and on LDBC every variant carries the rule's 32 sampled searches. These steps switch the
# rule off, which is the kernel choice they were measured with up to rc14: the lanes above the pairs limit.
LANE_ABLATION=(--set pairs_cost_rule=false)

# Stored CSR indexes in the format of this build, before anything is measured (every subset): an index stored by
# another build of the extension is rebuilt from the table by its first reader, in every read-only process, and
# CREATE INDEX IF NOT EXISTS keeps it. Each database loses all its CSR indexes and gets the benchmark index from this
# build; the step fails when a new read-only process cannot load it. Once per freeze: the markers live in logs/.
for sf in ${SCALE_FACTORS}; do
  step "refresh_indexes_sf${sf}" ${HARNESS} refresh-indexes --scale-factor "$sf" --threads "${THREADS}"
done
if [ "$what" = all ] || [ "$what" = graphalytics ]; then
  for ds in ${GRAPHALYTICS_DATASETS}; do
    step "refresh_indexes_${ds//-/_}" ${HARNESS} refresh-indexes --dataset "$ds" --threads "${THREADS}"
  done
fi
if [ "$what" = all ] || [ "$what" = road ]; then
  for ds in ${ROAD_DATASETS}; do
    step "refresh_indexes_${ds//-/_}" ${HARNESS} refresh-indexes --dataset "$ds" --threads "${THREADS}"
  done
fi
if [ "$what" = all ] || [ "$what" = validation ]; then
  for ds in ${VALIDATION_DATASETS}; do
    step "refresh_indexes_${ds//-/_}" ${HARNESS} refresh-indexes --dataset "$ds" --threads "${THREADS}"
  done
fi

if [ "$what" = all ] || [ "$what" = fixed ]; then
  # Fixed costs: database size, CSR index build time and bytes per edge, every baseline's fresh load and store size
  for sf in ${SCALE_FACTORS}; do
    step "fixed_costs_sf${sf}${REUSE_SUFFIX}" ${HARNESS} fixed-costs --scale-factor "$sf" --threads "${THREADS}" --repeats "${REPEATS}" "${FIXED_SYSTEMS[@]}" --notes "fixed costs SF${sf} ${NOTE}"
  done
fi

if [ "$what" = all ] || [ "$what" = sweep ]; then
  # W27: random pairs 1..65536 and sources x all persons (1, 16, 128, 1024) on every system.
  # Baselines run one client thread here; Kuzu/Memgraph/FalkorDB get the 32-client pass below.
  for sf in ${SCALE_FACTORS}; do
    step "sweep_pairs_sf${sf}${REUSE_SUFFIX}" ${HARNESS} sweep-pairs --scale-factor "$sf" "${COMMON[@]}" "${SWEEP_SYSTEMS[@]}" --notes "W27 sweep SF${sf} ${NOTE}"
  done
fi

if [ "$what" = all ] || [ "$what" = graphalytics ]; then
  # W30: three Graphalytics graphs next to LDBC. cit-Patents (3.8M vertices, 16.5M edges, directed, long tail of BFS
  # levels) is small enough for every baseline; graph500-24 (8.9M, 260M, heavy hubs) and datagen-8_4-fb (3.8M, 269M,
  # dense LDBC family) run DuckPGQ and Kuzu only. Pairs and sources are sampled from vertices with edges; the Cypher
  # systems run without the ..30 hop bound and Kuzu with var_length_extend_max_depth raised.
  step "fixed_costs_cit_patents${REUSE_SUFFIX}" ${HARNESS} fixed-costs --dataset cit-Patents --threads "${THREADS}" --repeats "${REPEATS}" "${FIXED_SYSTEMS[@]}" --notes "fixed costs cit-Patents ${NOTE}"
  # cit-Patents runs sources x all only (4 Nov): a random pair on the citation DAG is unreachable by construction, so
  # random pairs would measure each system's cost of finding no path, at hours of baseline timeouts
  step "sweep_pairs_cit_patents${REUSE_SUFFIX}" ${HARNESS} sweep-pairs --dataset cit-Patents "${COMMON[@]}" --pair-counts "${SWEEP_SYSTEMS[@]}" --notes "W30 sweep cit-Patents ${NOTE}"
  [ -n "${REUSE_BASELINES}" ] || step "sweep_pairs_cit_patents_client${CLIENT_THREADS}" ${HARNESS} sweep-pairs --dataset cit-Patents "${COMMON[@]}" --pair-counts \
    --client-threads "${CLIENT_THREADS}" --systems memgraph falkordb kuzu --notes "W30 cit-Patents client threads ${CLIENT_THREADS} ${NOTE}"
  for ds in graph500-24 datagen-8_4-fb; do
    name="${ds//-/_}"
    if [ -n "${REUSE_BASELINES}" ]; then
      step "fixed_costs_${name}${REUSE_SUFFIX}" ${HARNESS} fixed-costs --dataset "$ds" --threads "${THREADS}" --repeats "${REPEATS}" --systems none --notes "fixed costs ${ds} ${NOTE}"
      step "sweep_pairs_${name}${REUSE_SUFFIX}" ${HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" --systems duckpgq_build duckpgq_index --notes "W30 sweep ${ds} ${NOTE}"
    else
      step "fixed_costs_${name}" ${HARNESS} fixed-costs --dataset "$ds" --threads "${THREADS}" --repeats "${REPEATS}" --systems kuzu --notes "fixed costs ${ds} ${NOTE}"
      step "sweep_pairs_${name}" ${HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" --systems duckpgq_build duckpgq_index kuzu --notes "W30 sweep ${ds} ${NOTE}"
    fi
    # The kernel of the pairs (3 Dec): the default (the cost rule), the fixed rule before it (the lanes above 512
    # pairs: 150 s per query at 65,536 pairs on graph500-24), the per-source kernel at every count. Index route.
    step "microbench_pairs_rule_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline no_pairs_cost_rule single_source_kernel --routes index --shapes random --pair-counts 1024 4096 16384 65536 --notes "pairs cost rule ${ds} ${NOTE}"
    # A source's few destinations as searches from both ends (8 Dec): n pairs over n / d sources with d
    # destinations of their own, the default against no_pairs_cost_split (one search from the source). Index route.
    step "microbench_pairs_split_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline no_pairs_cost_split --routes index --shapes grouped --pair-counts 1024 16384 --group-destinations 2 4 8 16 --notes "pairs split ${ds} ${NOTE}"
    # Sources with several destinations (8 Dec): the default (the lanes from two sources on, unless the probe
    # finds a deep graph), the per-source kernel and the lanes at every count. Index route.
    step "microbench_lengths_crossover_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline single_source_kernel multi_source_dedup --routes index --shapes all_pairs --source-count 2 4 8 16 32 64 256 --target-count 200 --notes "lengths crossover ${ds} ${NOTE}"
  done
  step "microbench_lengths_crossover_cit_patents" ${HARNESS} microbench --dataset cit-Patents "${COMMON[@]}" --configs baseline single_source_kernel multi_source_dedup --routes index --shapes all_pairs --source-count 2 4 8 16 32 64 256 --target-count 200 --notes "lengths crossover cit-Patents ${NOTE}"
  # A source's few destinations as searches from both ends (8 Dec): n pairs over n / d sources with d
  # destinations of their own, the default against no_pairs_cost_split (one search from the source). Index route.
  step "microbench_pairs_split_cit_patents" ${HARNESS} microbench --dataset cit-Patents "${COMMON[@]}" --configs baseline no_pairs_cost_split --routes index --shapes grouped --pair-counts 1024 16384 --group-destinations 2 4 8 16 --notes "pairs split cit-Patents ${NOTE}"
  # The batch scheduler on a graph whose multi-source working set (192 B per vertex, 1.7 GB per wave) exceeds the
  # 512 MiB budget: the memory-bound regime of the adaptive scheduler, index route
  # Ablation of the partitioned CSR on the dense graph (see the microbench block): the ten variants at the run's
  # thread count, and the partitioned explore and the four flat variants from 1 thread up. No 65,536-pair point (152 s
  # per query on the partitioned explore) and no thread counts for the widths (one index of 260M edges each is built
  # for the first step; their single-thread points alone would take hours)
  step "microbench_explore_variants_graph500_24" ${HARNESS} microbench --dataset graph500-24 "${COMMON[@]}" "${LANE_ABLATION[@]}" --configs explore_variants --routes index --shapes random multi_source --pair-counts 2048 --source-counts 256 1024 --notes "CSR ablation variants graph500-24 ${NOTE}"
  step "microbench_explore_scaling_graph500_24" ${HARNESS} microbench --dataset graph500-24 "${COMMON[@]}" "${LANE_ABLATION[@]}" --configs explore_threads --routes index --shapes random multi_source --pair-counts 2048 --source-counts 256 --notes "CSR ablation scaling graph500-24 ${NOTE}"
  step "microbench_scheduling_graph500_24" ${HARNESS} microbench --dataset graph500-24 "${COMMON[@]}" "${LANE_ABLATION[@]}" --configs scheduling --shapes random --pair-counts 2048 16384 65536 --routes index --expected-errors no_grouped_batches --notes "W31 scheduling graph500-24 ${NOTE}"
fi

if [ "$what" = all ] || [ "$what" = road ]; then
  # A road network next to the social and synthetic graphs (19 Nov): OSM Oberbayern as the Nav-Index system comparison
  # loads it (495,357 vertices, 805,743 directed edges), a sparse graph whose shortest paths have hundreds of hops
  # (longest 740 among its queries), which level-synchronous BFS is not favoured on. Small enough for every system:
  # the same points as on LDBC, random pairs 1..65536 and sources x all (1, 16, 128, 1024); a system that times out on
  # a count is not run on the larger ones. The Cypher systems run without the ..30 hop bound and Kuzu with
  # var_length_extend_max_depth at 1000, as on the Graphalytics graphs.
  # Umbra with its navigational index (Nav-Index, the system that paper measures on this graph) runs here and on no
  # other graph (19 Nov): umbra is the system without a stored index, umbra_navindex the one with CREATE INDEX ...
  # USING navigational, whose creation time is a fixed cost next to the CSR index's. Both answer the same pairs and
  # sources as every other system, each count as one statement, from the binary of that paper's artifact
  # (DUCKPGQ_UMBRA_ROOT, see README.md).
  for ds in ${ROAD_DATASETS}; do
    name="${ds//-/_}"
    if [ -n "${REUSE_BASELINES}" ]; then
      step "fixed_costs_${name}${REUSE_SUFFIX}" ${HARNESS} fixed-costs --dataset "$ds" --threads "${THREADS}" --repeats "${REPEATS}" \
        --systems none --notes "fixed costs ${ds} ${NOTE}"
      step "sweep_pairs_${name}${REUSE_SUFFIX}" ${HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" \
        --systems duckpgq_build duckpgq_index --notes "road sweep ${ds} ${NOTE}"
    else
      step "fixed_costs_${name}" ${HARNESS} fixed-costs --dataset "$ds" --threads "${THREADS}" --repeats "${REPEATS}" \
        --systems kuzu memgraph falkordb neo4j umbra_navindex --notes "fixed costs ${ds} ${NOTE}"
      step "sweep_pairs_${name}" ${HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" \
        --systems duckpgq_build duckpgq_index umbra umbra_navindex kuzu memgraph falkordb neo4j neo4j_gds --notes "road sweep ${ds} ${NOTE}"
      step "sweep_pairs_${name}_client${CLIENT_THREADS}" ${HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" \
        --client-threads "${CLIENT_THREADS}" --systems memgraph falkordb kuzu --notes "road ${ds} client threads ${CLIENT_THREADS} ${NOTE}"
    fi
    # The kernel of the pairs (3 Dec): the default (the cost rule), the fixed rule before it, the per-source kernel
    # at every count. Index route.
    step "microbench_pairs_rule_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline no_pairs_cost_rule single_source_kernel --routes index --shapes random --pair-counts 1024 4096 16384 65536 --notes "pairs cost rule ${ds} ${NOTE}"
    # A source's few destinations as searches from both ends (8 Dec): n pairs over n / d sources with d
    # destinations of their own, the default against no_pairs_cost_split (one search from the source). Index route.
    step "microbench_pairs_split_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline no_pairs_cost_split --routes index --shapes grouped --pair-counts 1024 16384 --group-destinations 2 4 8 16 --notes "pairs split ${ds} ${NOTE}"
    # Sources with several destinations (8 Dec): the default (the lanes from two sources on, unless the probe
    # finds a deep graph), the per-source kernel and the lanes at every count. Index route.
    step "microbench_lengths_crossover_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline single_source_kernel multi_source_dedup --routes index --shapes all_pairs --source-count 2 4 8 16 32 64 256 --target-count 200 --notes "lengths crossover ${ds} ${NOTE}"
    # The deep-graph rule (graph shape probe, 19 Nov): many sources on a deep, sparse graph run one single-source
    # search each instead of MS-BFS lanes; no_shape_probe switches the rule off. Index route.
    step "microbench_shape_probe_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline no_shape_probe --routes index --shapes random --pair-counts 128 1024 2048 --notes "deep-graph rule ${ds} ${NOTE}"
  done
fi

if [ "$what" = all ] || [ "$what" = validation ]; then
  # Validation graphs (3 Dec): four Graphalytics graphs that nothing in the operator was set on (VALIDATION_DATASETS
  # in common.sh), the same points as on LDBC, random pairs 1..65536 and sources x all (1, 16, 128, 1024), on every
  # system, never with reused baselines: fixed costs, the sweep with one client thread, the 32-client pass of the
  # per-query baselines, and the kernel of the pairs (the cost rule, the fixed rule before it, the per-source kernel
  # at every count). The Cypher systems run without the ..30 hop bound and Kuzu with its depth cap raised, as on the
  # other Graphalytics graphs.
  for ds in ${VALIDATION_DATASETS}; do
    name="${ds//-/_}"
    step "fixed_costs_${name}" ${HARNESS} fixed-costs --dataset "$ds" --threads "${THREADS}" --repeats "${REPEATS}" --notes "fixed costs ${ds} ${NOTE}"
    step "sweep_pairs_${name}" ${HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" --notes "validation sweep ${ds} ${NOTE}"
    # Memgraph with 32 clients runs out of memory on datagen-7_7-zf at 128 random pairs (87 GB resident on a 123 GB
    # machine, killed by the kernel on 11 Dec 2026, twice): accepted as its result there (author, 14 Dec), so the
    # error row is an expected one. Its later points on this graph are recorded as timeouts by the harness and are
    # out of memory as well.
    known_errors=()
    [ "$ds" = "datagen-7_7-zf" ] && known_errors=(--expected-errors memgraph)
    step "sweep_pairs_${name}_client${CLIENT_THREADS}" ${HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" \
      --client-threads "${CLIENT_THREADS}" --systems memgraph falkordb kuzu --notes "validation ${ds} client threads ${CLIENT_THREADS} ${NOTE}" "${known_errors[@]}"
    step "microbench_pairs_rule_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline no_pairs_cost_rule single_source_kernel --routes index --shapes random --pair-counts 1024 4096 16384 65536 --notes "pairs cost rule ${ds} ${NOTE}"
    # A source's few destinations as searches from both ends (8 Dec): n pairs over n / d sources with d
    # destinations of their own, the default against no_pairs_cost_split (one search from the source). Index route.
    step "microbench_pairs_split_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline no_pairs_cost_split --routes index --shapes grouped --pair-counts 1024 16384 --group-destinations 2 4 8 16 --notes "pairs split ${ds} ${NOTE}"
    # Sources with several destinations (8 Dec): the default (the lanes from two sources on, unless the probe
    # finds a deep graph), the per-source kernel and the lanes at every count. Index route.
    step "microbench_lengths_crossover_${name}" ${HARNESS} microbench --dataset "$ds" "${COMMON[@]}" --configs baseline single_source_kernel multi_source_dedup --routes index --shapes all_pairs --source-count 2 4 8 16 32 64 256 --target-count 200 --notes "lengths crossover ${ds} ${NOTE}"
  done
fi

if [ "$what" = all ] || [ "$what" = ldbc ]; then
  # W17: LDBC IC13, BI19, BI20 (hop-count variants) on every system.
  for sf in ${SCALE_FACTORS}; do
    step "ldbc_queries_sf${sf}${REUSE_SUFFIX}" ${HARNESS} ldbc-queries --scale-factor "$sf" "${COMMON[@]}" "${LDBC_SYSTEMS[@]}" --notes "W17 SF${sf} ${NOTE}"
  done
fi

if [ "$what" = all ] || [ "$what" = client ]; then
  # Client-side concurrency for the per-query baselines (SF10 and SF100 only; SF300 times out).
  for sf in 10 100; do
    has_sf "$sf" || continue
    [ -n "${REUSE_BASELINES}" ] && continue
    step "sweep_pairs_sf${sf}_client${CLIENT_THREADS}" ${HARNESS} sweep-pairs --scale-factor "$sf" "${COMMON[@]}" \
      --client-threads "${CLIENT_THREADS}" --systems memgraph falkordb kuzu --notes "W27 SF${sf} client threads ${CLIENT_THREADS} ${NOTE}"
    step "ldbc_queries_sf${sf}_client${CLIENT_THREADS}" ${HARNESS} ldbc-queries --scale-factor "$sf" "${COMMON[@]}" \
      --client-threads "${CLIENT_THREADS}" --systems memgraph falkordb kuzu --notes "W17 SF${sf} client threads ${CLIENT_THREADS} ${NOTE}"
  done
fi

if [ "$what" = all ] || [ "$what" = native ]; then
  # DuckDB-native baselines: WITH RECURSIVE ... USING KEY and the CIDR 2023 scalar UDF route, next to the index route
  # for the agreement check (SF10 and SF100; both time out early on the large points)
  for sf in 10 100; do
    has_sf "$sf" || continue
    # The recursive CTE is DuckDB's and the scalar route's code did not change: with reused baselines only the index route
    if [ -n "${REUSE_BASELINES}" ]; then
      step "native_baselines_sf${sf}${REUSE_SUFFIX}" ${HARNESS} sweep-pairs --scale-factor "$sf" "${COMMON[@]}" --systems duckpgq_index --notes "native baselines SF${sf} ${NOTE}"
    else
      step "native_baselines_sf${sf}" ${HARNESS} sweep-pairs --scale-factor "$sf" "${COMMON[@]}" --systems duckpgq_index duckpgq_recursive duckpgq_scalar --expected-errors duckpgq_recursive --notes "native baselines SF${sf} ${NOTE}"
    fi
  done
fi

if [ "$what" = all ] || [ "$what" = microbench ]; then
  # W19: one mechanism switched off at a time on the DuckPGQ routes (docs/MICROBENCHMARK_SWITCHES.md)
  for sf in 10 100; do
    has_sf "$sf" || continue
    step "microbench_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" --configs all --notes "W19 microbenchmark SF${sf} ${NOTE}"
    step "microbench_memory_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" "${LANE_ABLATION[@]}" --configs memory --shapes random --pair-counts 2048 16384 65536 --notes "W31 explore memory traffic SF${sf} ${NOTE}"
    step "microbench_partitions_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" "${LANE_ABLATION[@]}" --configs partitions --shapes random multi_source --pair-counts 128 2048 16384 65536 --source-counts 1 1024 --notes "W32 partition geometry SF${sf} ${NOTE}"
    step "microbench_pairs_rule_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" --configs baseline no_pairs_cost_rule single_source_kernel --routes index --shapes random --pair-counts 1024 4096 16384 65536 --notes "pairs cost rule SF${sf} ${NOTE}"
    # A source's few destinations as searches from both ends (8 Dec): n pairs over n / d sources with d
    # destinations of their own, the default against no_pairs_cost_split (one search from the source). Index route.
    step "microbench_pairs_split_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" --configs baseline no_pairs_cost_split --routes index --shapes grouped --pair-counts 1024 16384 --group-destinations 2 4 8 16 --notes "pairs split SF${sf} ${NOTE}"
    step "microbench_scheduling_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" "${LANE_ABLATION[@]}" --configs scheduling --shapes random --pair-counts 2048 16384 65536 --notes "W31 scheduling SF${sf} ${NOTE}"
  done
  # Section 3 of the paper: one pair on the lane kernel vs the per-source kernel (1 pair, no_source_grouping),
  # 20 sources x 200 destinations with and without source grouping, paths against lengths
  for sf in 10 100; do
    has_sf "$sf" || continue
    step "microbench_section3_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" --configs section3 --shapes random all_pairs --pair-counts 1 2048 65536 --source-count 20 --target-count 200 --notes "Section 3 switches SF${sf} ${NOTE}"
    # Section 3 crossover (2 Nov): where the single-source traversal stops winning, by k distinct sources, for k
    # random pairs and for k sources x 200 destinations, the three kernels forced (index route; median and the
    # kernel's working set per point from the strategy string, process peak RSS per point)
    step "microbench_crossover_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" --configs crossover --shapes random all_pairs --pair-counts 1 2 4 8 16 32 64 128 256 512 1024 4096 --source-count 1 2 4 8 16 32 64 128 256 512 1024 4096 --target-count 200 --routes index --notes "Section 3 crossover SF${sf} ${NOTE}"
  done
  # Ablation of the partitioned CSR (17 Nov, supervisor's feedback): what the destination-range partitions buy. Ten
  # variants on the index route: the partitioned explore (width 65535), the explore phase on one unpartitioned CSR
  # with one owner, with owned destination ranges, with atomics and with striped locks
  # (experimental_path_finding_operator_explore_variant), the partition widths 4096 to 32768 (one index each), and the
  # widest partitions without sub-range tasks. "scaling": every variant at 1, 2, 4, 8, 16 threads and at the run's
  # thread count, on 2048 random pairs (8 waves), 1024 sources x all (4 waves) and 256 sources x all (one wave).
  # "variants": the many-wave point, 65,536 random pairs, at the run's thread count only (flat_atomic takes 75 s there
  # at SF300 on 32 threads; lower thread counts would run into the timeout).
  for sf in ${SCALE_FACTORS}; do
    step "microbench_explore_scaling_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" "${LANE_ABLATION[@]}" --configs explore_scaling --routes index --shapes random multi_source --pair-counts 2048 --source-counts 256 1024 --notes "CSR ablation scaling SF${sf} ${NOTE}"
    step "microbench_explore_variants_sf${sf}" ${HARNESS} microbench --scale-factor "$sf" "${COMMON[@]}" "${LANE_ABLATION[@]}" --configs explore_variants --routes index --shapes random --pair-counts 65536 --notes "CSR ablation variants SF${sf} ${NOTE}"
  done
  # The scheduling crossover figure needs SF300 as well; index route only
  has_sf 300 && step "microbench_pairs_rule_sf300" ${HARNESS} microbench --scale-factor 300 "${COMMON[@]}" --configs baseline no_pairs_cost_rule single_source_kernel --routes index --shapes random --pair-counts 1024 4096 16384 65536 --notes "pairs cost rule SF300 ${NOTE}"
  # A source's few destinations as searches from both ends (8 Dec): n pairs over n / d sources with d
  # destinations of their own, the default against no_pairs_cost_split (one search from the source). Index route.
  has_sf 300 && step "microbench_pairs_split_sf300" ${HARNESS} microbench --scale-factor 300 "${COMMON[@]}" --configs baseline no_pairs_cost_split --routes index --shapes grouped --pair-counts 1024 16384 --group-destinations 2 4 8 16 --notes "pairs split SF300 ${NOTE}"
  has_sf 300 && step "microbench_scheduling_sf300" ${HARNESS} microbench --scale-factor 300 "${COMMON[@]}" "${LANE_ABLATION[@]}" --configs scheduling --shapes random --pair-counts 2048 16384 65536 --routes index --notes "W31 scheduling SF300 ${NOTE}"
fi

if [ "$what" = all ] || [ "$what" = throughput ]; then
  # W35 (29 Oct): single-pair queries per second from 1 to 32 clients, index route against build-per-query route;
  # the index's natural workload (many short queries from many clients)
  for sf in ${SCALE_FACTORS}; do
    step "throughput_sf${sf}" ${HARNESS} throughput --scale-factor "$sf" --threads "${THREADS}" --clients 1 2 4 8 16 32 --duration-s 20 --notes "W35 throughput SF${sf} ${NOTE}"
  done
fi

if [ "$what" = all ] || [ "$what" = updates ]; then
  # W16: a stream of 190 commits of 2000 knows insert/delete operations, one query per commit.
  UPD=(--scale-factor 10 --threads "${THREADS}" --batch-size 2000 --batches 190)
  step "update_sf10_sssp"           ${HARNESS} update-run "${UPD[@]}" --query-pattern sssp           --notes "W16 ${NOTE}"
  step "update_sf10_p2p"            ${HARNESS} update-run "${UPD[@]}" --query-pattern point_to_point --notes "W16 ${NOTE}"
  step "update_sf10_sssp_t1"        ${HARNESS} update-run --scale-factor 10 --threads 1 --batch-size 2000 --batches 190 --query-pattern sssp --notes "W16 ${NOTE}"
  has_sf 100 && step "update_sf100_sssp"          ${HARNESS} update-run --scale-factor 100 --threads "${THREADS}" --batch-size 10000 --batches 150 --query-pattern sssp --notes "W16 ${NOTE}"
  # The runs below are at the extension's default fold ratio, a thousandth since 18 Nov (the harness's --fold-ratio
  # default follows it; a tenth before, so rc13 and earlier archives have _fold0.1_ in their file names). With the merge
  # fold a commit of 2000 operations crosses the threshold at every commit at SF10 (1.84M edges) and about every 28
  # commits at SF300 (55.6M edges), so folds are part of the timed runs.
  # One route per run (2 Nov): with both routes in one driver run every reader alternates an index and a build
  # query, so the index latency is measured while the other readers saturate the cores with per-query builds and the
  # writer's commit latency mixes both routes (SF300, 16 readers: index 142 ms per query in a shared run against
  # 68 ms alone; commits 846 ms shared, 126 ms with index readers, 883 ms with build readers)
  for readers in 1 4 8 16; do
    for route in index build; do
      step "concurrent_sf10_r${readers}_${route}" ${HARNESS} update-concurrent "${UPD[@]}" --readers "$readers" --writer-pause-ms 200 --routes "$route" --notes "W16 concurrent ${route} ${NOTE}"
    done
  done
  # The unpaced writer: commits as fast as it can while 4 readers query
  for route in index build; do
    step "concurrent_sf10_r4_unpaced_${route}" ${HARNESS} update-concurrent "${UPD[@]}" --readers 4 --writer-pause-ms 0 --routes "$route" --notes "W16 concurrent unpaced ${route} ${NOTE}"
  done
  # Where the index matters (29 Oct): the same concurrent readers at SF100 and SF300, where building the graph inside
  # the query costs 128 ms and 264 ms instead of SF10's 22 ms (the SF300 log is staged from the generator's batches)
  for readers in 1 4 16; do
    for route in index build; do
      has_sf 100 && step "concurrent_sf100_r${readers}_${route}" ${HARNESS} update-concurrent --scale-factor 100 --threads "${THREADS}" --batch-size 2000 --batches 100 --readers "$readers" --writer-pause-ms 200 --routes "$route" --notes "W16 concurrent SF100 ${route} ${NOTE}"
      has_sf 300 && step "concurrent_sf300_r${readers}_${route}" ${HARNESS} update-concurrent --scale-factor 300 --threads "${THREADS}" --batch-size 2000 --batches 60 --readers "$readers" --writer-pause-ms 200 --routes "$route" --notes "W16 concurrent SF300 ${route} ${NOTE}"
    done
  done
  # Correctness oracle (2 Nov): one run with both routes in the same process, so the driver compares every index
  # answer with the build route's answer ("mismatches" must be 0; the harness fails the step otherwise). The fold
  # ratio of 0.01 makes a fold happen about every 9 commits at SF10, so the readers also query between folds, over a
  # log of several commits (at the default ratio every commit folds). Not a timing step.
  step "concurrent_sf10_r4_check" ${HARNESS} update-concurrent "${UPD[@]}" --readers 4 --writer-pause-ms 200 --fold-ratio 0.01 --notes "W16 correctness check, both routes ${NOTE}"
  # Fold latency at SF300 (W36 item e, 2 Nov): the 60 commits above add 120k log entries against 55.6M edges, two
  # folds at the default ratio. This step halves the ratio so a fold runs under 16 index readers about every 14 commits;
  # duckpgq_csr_index_fold_stats in the stats column gives its latency (the fold timeline figure reads this step)
  has_sf 300 && step "concurrent_sf300_r16_fold" ${HARNESS} update-concurrent --scale-factor 300 --threads "${THREADS}" --batch-size 2000 --batches 60 --readers 16 --writer-pause-ms 200 --routes index --fold-ratio 0.0005 --notes "W36 fold latency SF300 ${NOTE}"
  step "update_kuzu_sf10_sssp"      ${HARNESS} update-kuzu     "${UPD[@]}" --query-pattern sssp --notes "W16 ${NOTE}"
  step "update_memgraph_sf10_sssp"  ${HARNESS} update-memgraph "${UPD[@]}" --query-pattern sssp --notes "W16 ${NOTE}"
  step "update_falkordb_sf10_sssp"  ${HARNESS} update-falkordb "${UPD[@]}" --query-pattern sssp --notes "W16 ${NOTE}"
  step "update_neo4j_sf10_sssp"     ${HARNESS} update-neo4j    "${UPD[@]}" --query-pattern sssp --notes "W16 ${NOTE}"
  step "update_neo4j_sf10_p2p"      ${HARNESS} update-neo4j    "${UPD[@]}" --query-pattern point_to_point --notes "W16 ${NOTE}"
  for sys in kuzu memgraph falkordb; do
    step "update_${sys}_sf10_p2p"   ${HARNESS} "update-${sys}" --scale-factor 10 --threads "${THREADS}" --batch-size 2000 --batches 20 --query-pattern point_to_point --notes "W16 ${NOTE}"
  done
fi

if [ "$what" = all ] || [ "$what" = ladybug ]; then
  # LadybugDB next to Kuzu (8 Dec): every step that measures Kuzu, once more on the fork (LADYBUG_HARNESS in
  # common.sh; rows labelled "ladybug", "ladybug@32" with client threads; step names end in _ladybug). Kuzu's last
  # release is 0.11.3 and the project is archived; Ladybug continues it with the same Python API and its own store
  # format, so each graph is loaded once more. At the end of the matrix: its store of a graph is built by its first
  # step, and nothing else waits for it.
  LB=(--systems kuzu)
  for sf in ${SCALE_FACTORS}; do
    step "fixed_costs_sf${sf}_ladybug" ${LADYBUG_HARNESS} fixed-costs --scale-factor "$sf" --threads "${THREADS}" --repeats "${REPEATS}" "${LB[@]}" --notes "fixed costs SF${sf} Ladybug ${NOTE}"
    step "sweep_pairs_sf${sf}_ladybug" ${LADYBUG_HARNESS} sweep-pairs --scale-factor "$sf" "${COMMON[@]}" "${LB[@]}" --notes "W27 sweep SF${sf} Ladybug ${NOTE}"
    step "ldbc_queries_sf${sf}_ladybug" ${LADYBUG_HARNESS} ldbc-queries --scale-factor "$sf" "${COMMON[@]}" "${LB[@]}" --notes "W17 SF${sf} Ladybug ${NOTE}"
  done
  for sf in 10 100; do
    has_sf "$sf" || continue
    step "sweep_pairs_sf${sf}_client${CLIENT_THREADS}_ladybug" ${LADYBUG_HARNESS} sweep-pairs --scale-factor "$sf" "${COMMON[@]}" \
      --client-threads "${CLIENT_THREADS}" "${LB[@]}" --notes "W27 SF${sf} client threads ${CLIENT_THREADS} Ladybug ${NOTE}"
    step "ldbc_queries_sf${sf}_client${CLIENT_THREADS}_ladybug" ${LADYBUG_HARNESS} ldbc-queries --scale-factor "$sf" "${COMMON[@]}" \
      --client-threads "${CLIENT_THREADS}" "${LB[@]}" --notes "W17 SF${sf} client threads ${CLIENT_THREADS} Ladybug ${NOTE}"
  done
  # cit-Patents: sources x all only, as for every system (a random pair on the citation DAG has no path)
  step "fixed_costs_cit_patents_ladybug" ${LADYBUG_HARNESS} fixed-costs --dataset cit-Patents --threads "${THREADS}" --repeats "${REPEATS}" "${LB[@]}" --notes "fixed costs cit-Patents Ladybug ${NOTE}"
  step "sweep_pairs_cit_patents_ladybug" ${LADYBUG_HARNESS} sweep-pairs --dataset cit-Patents "${COMMON[@]}" --pair-counts "${LB[@]}" --notes "W30 sweep cit-Patents Ladybug ${NOTE}"
  step "sweep_pairs_cit_patents_client${CLIENT_THREADS}_ladybug" ${LADYBUG_HARNESS} sweep-pairs --dataset cit-Patents "${COMMON[@]}" --pair-counts \
    --client-threads "${CLIENT_THREADS}" "${LB[@]}" --notes "W30 cit-Patents client threads ${CLIENT_THREADS} Ladybug ${NOTE}"
  for ds in graph500-24 datagen-8_4-fb; do
    name="${ds//-/_}"
    step "fixed_costs_${name}_ladybug" ${LADYBUG_HARNESS} fixed-costs --dataset "$ds" --threads "${THREADS}" --repeats "${REPEATS}" "${LB[@]}" --notes "fixed costs ${ds} Ladybug ${NOTE}"
    step "sweep_pairs_${name}_ladybug" ${LADYBUG_HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" "${LB[@]}" --notes "W30 sweep ${ds} Ladybug ${NOTE}"
  done
  for ds in ${ROAD_DATASETS} ${VALIDATION_DATASETS}; do
    name="${ds//-/_}"
    step "fixed_costs_${name}_ladybug" ${LADYBUG_HARNESS} fixed-costs --dataset "$ds" --threads "${THREADS}" --repeats "${REPEATS}" "${LB[@]}" --notes "fixed costs ${ds} Ladybug ${NOTE}"
    step "sweep_pairs_${name}_ladybug" ${LADYBUG_HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" "${LB[@]}" --notes "sweep ${ds} Ladybug ${NOTE}"
    step "sweep_pairs_${name}_client${CLIENT_THREADS}_ladybug" ${LADYBUG_HARNESS} sweep-pairs --dataset "$ds" "${COMMON[@]}" \
      --client-threads "${CLIENT_THREADS}" "${LB[@]}" --notes "${ds} client threads ${CLIENT_THREADS} Ladybug ${NOTE}"
  done
  # The update workload on the fork (W16), as on Kuzu
  if has_sf 10; then
    step "update_ladybug_sf10_sssp" ${LADYBUG_HARNESS} update-kuzu --scale-factor 10 --threads "${THREADS}" --batch-size 2000 --batches 190 --query-pattern sssp --notes "W16 Ladybug ${NOTE}"
    step "update_ladybug_sf10_p2p" ${LADYBUG_HARNESS} update-kuzu --scale-factor 10 --threads "${THREADS}" --batch-size 2000 --batches 20 --query-pattern point_to_point --notes "W16 Ladybug ${NOTE}"
  fi
fi

if [ "$what" = foreign_key ]; then
  # 9 Dec: the update workloads on an edge table with FOREIGN KEY REFERENCES person(id) on both keys (fk) and on the
  # same table re-created without constraints (plain); see probes_9dec_foreign_key. Not part of `all`: run after the
  # matrix, on the matrix's build (./run_all.sh foreign_key). Index route only; the parameters of the matrix's steps.
  for schema in plain fk; do
    step "update_sf10_sssp_${schema}" ${HARNESS} update-run --scale-factor 10 --threads "${THREADS}" --batch-size 2000 --batches 190 --query-pattern sssp --configs index_auto --knows-schema "${schema}" --notes "W16 foreign key ${schema} ${NOTE}"
    has_sf 100 && step "update_sf100_sssp_${schema}" ${HARNESS} update-run --scale-factor 100 --threads "${THREADS}" --batch-size 10000 --batches 150 --query-pattern sssp --configs index_auto --knows-schema "${schema}" --notes "W16 foreign key ${schema} ${NOTE}"
    for readers in 4 16; do
      step "concurrent_sf10_r${readers}_index_${schema}" ${HARNESS} update-concurrent --scale-factor 10 --threads "${THREADS}" --batch-size 2000 --batches 190 --readers "$readers" --writer-pause-ms 200 --routes index --knows-schema "${schema}" --tag "fk_${schema}" --notes "W16 concurrent foreign key ${schema} ${NOTE}"
    done
    has_sf 100 && step "concurrent_sf100_r16_index_${schema}" ${HARNESS} update-concurrent --scale-factor 100 --threads "${THREADS}" --batch-size 2000 --batches 100 --readers 16 --writer-pause-ms 200 --routes index --knows-schema "${schema}" --tag "fk_${schema}" --notes "W16 concurrent SF100 foreign key ${schema} ${NOTE}"
    has_sf 300 && step "concurrent_sf300_r16_index_${schema}" ${HARNESS} update-concurrent --scale-factor 300 --threads "${THREADS}" --batch-size 2000 --batches 60 --readers 16 --writer-pause-ms 200 --routes index --knows-schema "${schema}" --tag "fk_${schema}" --notes "W16 concurrent SF300 foreign key ${schema} ${NOTE}"
  done
  # The correctness check of the matrix (both routes in one read transaction) with the keys declared
  step "concurrent_sf10_r4_check_fk" ${HARNESS} update-concurrent --scale-factor 10 --threads "${THREADS}" --batch-size 2000 --batches 190 --readers 4 --writer-pause-ms 200 --fold-ratio 0.01 --knows-schema fk --notes "W16 correctness check, both routes, foreign key ${NOTE}"
fi

echo "matrix finished; next: ./collect.sh"
