#!/usr/bin/env bash
# Measurement B: the sparse check on (baseline of this branch) against off (no_sparse_check), with the lanes forced
# (few_sources_limit = 0) and the deep-graph probe off, on the branch's build. Index route, 32 threads, three
# repeats, 600 s timeout. Then one run per graph with the benchmark switch for the level counts per batch.
# Usage, from the worktree root: repro/results/probes_1dec_traversal_choice/tools/run_b.sh [part ...]
#   parts: osm-oberbayern sf10 sf100 sf300 graph500-24 levels
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
unset DUCKPGQ_EXTENSION
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/B"
EXT="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
H="python3 scripts/pathfinding_benchmark.py microbench --threads 32 --timeout-s 600 --routes index"
FORCED="--set few_sources_limit=0 --set deep_graph_levels=0"

run() { # name, harness arguments
    local name="$1"; shift
    echo "$(date -u +%FT%TZ) B ${name} start commit=$(git rev-parse --short HEAD) extension=$(sha256sum "${EXT}" | cut -c1-16) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    local before; before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
    "$@" > "${HERE}/logs/B_${name}.out" 2>&1
    local status=$?
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/microbench_*.csv | sort)); do
        mv "${f}" "${HERE}/B/B_${name}_$(basename "${f}")"
    done
    echo "$(date -u +%FT%TZ) B ${name} end exit=${status} load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
}

for part in ${*:-osm-oberbayern sf10 sf100 sf300 graph500-24 levels}; do
    case "${part}" in
    osm-oberbayern)
        # shellcheck disable=SC2086
        run "${part}" $H --dataset osm-oberbayern --repeats 3 --configs baseline no_sparse_check ${FORCED} \
            --shapes random multi_source --pair-counts 128 1024 2048 --source-counts 16 128 1024 \
            --notes "B sparse check on/off, lanes forced, probe off, ${part}" ;;
    sf10 | sf100 | sf300)
        # shellcheck disable=SC2086
        run "${part}" $H --scale-factor "${part#sf}" --repeats 3 --configs baseline no_sparse_check ${FORCED} \
            --shapes random multi_source --pair-counts 2048 16384 65536 --source-counts 1024 \
            --notes "B sparse check on/off, lanes forced, probe off, ${part}" ;;
    graph500-24)
        # shellcheck disable=SC2086
        run "${part}" $H --dataset graph500-24 --repeats 3 --configs baseline no_sparse_check ${FORCED} \
            --shapes random multi_source --pair-counts 2048 --source-counts 1024 \
            --notes "B sparse check on/off, lanes forced, probe off, ${part}" ;;
    levels)
        # Level counts per batch (benchmark switch): one run per point, not a timing
        for graph in osm-oberbayern sf300; do
            case "${graph}" in sf*) target="--scale-factor ${graph#sf}"; points="--pair-counts 2048 65536 --source-counts 1024" ;;
                               *) target="--dataset ${graph}"; points="--pair-counts 128 1024 2048 --source-counts 16 128 1024" ;; esac
            prefix="${HERE}/B/levels_${graph}"
            rm -f "${prefix}"_*.csv
            # shellcheck disable=SC2086
            run "levels_${graph}" $H ${target} --repeats 1 --configs baseline ${FORCED} --shapes random multi_source ${points} \
                --set benchmark=true --set "benchmark_prefix='${prefix}'" \
                --notes "B level counts (benchmark switch, not a timing), ${graph}"
        done ;;
    *) echo "unknown part ${part}" >&2; exit 2 ;;
    esac
done
echo "$(date -u +%FT%TZ) B_DONE" >> "${LOG}"
