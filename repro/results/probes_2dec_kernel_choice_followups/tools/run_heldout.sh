#!/usr/bin/env bash
# The pairs cost rule on graphs that no rule or constant of the kernel choice was set on: Graphalytics wiki-Talk,
# kgs, dota-league, datagen-7_7-zf, graph500-22 and LDBC SF30. Per graph: the benchmark index is created
# (refresh-indexes), then random pairs on the index route, 32 threads, three repeats, 300 s timeout, this worktree's
# build: the fixed rule (baseline), the per-source kernel at every count (single_source_kernel), the cost rule
# with its ratio at the default; then the lanes at every count (multi_source_dedup with the deep-graph probe off).
# Usage, from the worktree root: tools/run_heldout.sh [graph ...]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/heldout" "${HERE}/logs"
EXTENSION="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
H="python3 scripts/pathfinding_benchmark.py"
COUNTS="${HELDOUT_COUNTS:-1024 4096 16384 65536}"

collect() { # tag, graph, before-listing
    for f in $(comm -13 <(echo "$3") <(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)); do
        mv "${f}" "${HERE}/heldout/$1_$2_$(basename "${f}")"
    done
}

for graph in ${*:-wiki-Talk kgs dota-league datagen-7_7-zf graph500-22 sf30}; do
    case "${graph}" in sf*) target="--scale-factor ${graph#sf}" ;; *) target="--dataset ${graph}" ;; esac
    echo "$(date -u +%FT%TZ) heldout ${graph} start commit=$(git rev-parse --short HEAD) extension=$(sha256sum "${EXTENSION}" | cut -c1-16) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    # shellcheck disable=SC2086
    DUCKPGQ_EXTENSION="${EXTENSION}" $H refresh-indexes ${target} --threads 32 > "${HERE}/logs/heldout_${graph}_index.out" 2>&1
    echo "$(date -u +%FT%TZ) heldout ${graph} index exit=$?" >> "${LOG}"
    before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
    # shellcheck disable=SC2086
    DUCKPGQ_EXTENSION="${EXTENSION}" $H microbench ${target} --threads 32 --repeats 3 --timeout-s 300 --routes index \
        --configs baseline single_source_kernel pairs_cost_rule --shapes random --pair-counts ${COUNTS} \
        --notes "followups, cost rule on held-out graphs, ${graph}" > "${HERE}/logs/heldout_${graph}.out" 2>&1
    status=$?
    collect rule "${graph}" "${before}"
    before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
    # shellcheck disable=SC2086
    DUCKPGQ_EXTENSION="${EXTENSION}" $H microbench ${target} --threads 32 --repeats 3 --timeout-s 300 --routes index \
        --configs multi_source_dedup --set deep_graph_levels=0 --shapes random --pair-counts ${COUNTS} \
        --notes "followups, lanes at every count on held-out graphs, ${graph}" > "${HERE}/logs/heldout_${graph}_lanes.out" 2>&1
    collect lanes "${graph}" "${before}"
    echo "$(date -u +%FT%TZ) heldout ${graph} end exit=${status}/$? load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
done
echo "$(date -u +%FT%TZ) HELDOUT_DONE" >> "${LOG}"
