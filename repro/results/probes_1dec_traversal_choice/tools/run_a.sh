#!/usr/bin/env bash
# Measurement A: where the lanes overtake the single-source traversal, per graph and query shape, on the rc14 binary
# (data/ldbc-pathfinding/builds/rc14, 3025ab1b) with the deep-graph probe off. The three kernels forced (group
# crossover: single_source_kernel, multi_source_dedup, lane_per_pair) over random pairs, k sources x 200 destinations
# and sources x all; index route, 32 threads, three repeats, 600 s timeout, a series stops at its first timeout.
# Usage, from the worktree root: repro/results/probes_1dec_traversal_choice/tools/run_a.sh [graph ...]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
export DUCKPGQ_EXTENSION="${ROOT}/data/ldbc-pathfinding/builds/rc14/duckpgq.duckdb_extension"
LOG="${HERE}/logs/run.log"
GRAPHS="${*:-sf10 osm-oberbayern cit-Patents sf100 sf300 datagen-8_4-fb graph500-24}"
for graph in ${GRAPHS}; do
    case "${graph}" in sf*) target="--scale-factor ${graph#sf}" ;; *) target="--dataset ${graph}" ;; esac
    echo "$(date -u +%FT%TZ) A ${graph} start extension=$(sha256sum "${DUCKPGQ_EXTENSION}" | cut -c1-16) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
    # shellcheck disable=SC2086
    python3 scripts/pathfinding_benchmark.py microbench ${target} --threads 32 --repeats 3 --timeout-s 600 \
        --routes index --configs crossover --set deep_graph_levels=0 --shapes random all_pairs multi_source \
        --pair-counts 16 64 256 1024 4096 16384 65536 --source-count 2 4 8 16 32 64 256 1024 --target-count 200 \
        --source-counts 2 4 8 16 32 128 1024 \
        --notes "A crossover ${graph} rc14 3025ab1b probe off" > "${HERE}/logs/A_${graph}.out" 2>&1
    status=$?
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/microbench_*.csv | sort)); do
        mv "${f}" "${HERE}/A/A_${graph}_$(basename "${f}")"
    done
    echo "$(date -u +%FT%TZ) A ${graph} end exit=${status} load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
done
echo "$(date -u +%FT%TZ) A_DONE" >> "${LOG}"
