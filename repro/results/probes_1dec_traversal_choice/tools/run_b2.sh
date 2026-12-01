#!/usr/bin/env bash
# Measurement B again after the bound on the sparse check (a level that wrote a quarter of the vertices or more is
# folded by the pass over every vertex): sparse check on against off, lanes forced, probe off, on the dense graphs
# that were 3 to 7% slower in C and on the graphs that gained. Index route, 32 threads, three repeats.
# Usage, from the worktree root: tools/run_b2.sh [graph ...]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
unset DUCKPGQ_EXTENSION
LOG="${HERE}/logs/run.log"
EXT="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
for graph in ${*:-graph500-24 datagen-8_4-fb osm-oberbayern cit-Patents sf300}; do
    case "${graph}" in
        graph500-24 | datagen-8_4-fb) target="--dataset ${graph}"; points="--shapes random multi_source --pair-counts 2048 16384 --source-counts 1024" ;;
        osm-oberbayern) target="--dataset ${graph}"; points="--shapes random multi_source --pair-counts 1024 --source-counts 16 128" ;;
        cit-Patents) target="--dataset ${graph}"; points="--shapes multi_source --source-counts 16 128 1024" ;;
        *) target="--scale-factor ${graph#sf}"; points="--shapes random multi_source --pair-counts 2048 65536 --source-counts 1024" ;;
    esac
    echo "$(date -u +%FT%TZ) B2 ${graph} start commit=$(git rev-parse --short HEAD) extension=$(sha256sum "${EXT}" | cut -c1-16) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
    # shellcheck disable=SC2086
    python3 scripts/pathfinding_benchmark.py microbench ${target} --threads 32 --timeout-s 600 --routes index --repeats 3 \
        --configs baseline no_sparse_check --set few_sources_limit=0 --set deep_graph_levels=0 ${points} \
        --notes "B2 sparse check (bounded) on/off, lanes forced, probe off, ${graph}" > "${HERE}/logs/B2_${graph}.out" 2>&1
    echo "$(date -u +%FT%TZ) B2 ${graph} end exit=$? load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/microbench_*.csv | sort)); do
        mv "${f}" "${HERE}/B/B2_${graph}_$(basename "${f}")"
    done
done
echo "$(date -u +%FT%TZ) B2_DONE" >> "${LOG}"
