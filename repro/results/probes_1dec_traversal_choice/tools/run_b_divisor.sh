#!/usr/bin/env bash
# Measurement B, follow-up: with the sparse check a sparse level costs its frontier, so the level threshold
# (sparse_level_divisor: a level is sparse when frontier x divisor < V; 16 since 27 Oct, measured with the full
# check) is tried at 16, 8, 4, 2 and 1. Lanes forced, probe off, index route, 32 threads, three repeats.
# Usage, from the worktree root: tools/run_b_divisor.sh [graph ...]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
unset DUCKPGQ_EXTENSION
LOG="${HERE}/logs/run.log"
for graph in ${*:-osm-oberbayern sf300 sf10 graph500-24}; do
    case "${graph}" in
        osm-oberbayern) target="--dataset ${graph}"; points="--pair-counts 128 1024 --source-counts 128" ;;
        graph500-24) target="--dataset ${graph}"; points="--pair-counts 2048 --source-counts 1024" ;;
        *) target="--scale-factor ${graph#sf}"; points="--pair-counts 2048 65536 --source-counts 1024" ;;
    esac
    for divisor in 16 8 4 2 1; do
        echo "$(date -u +%FT%TZ) B divisor ${divisor} ${graph} start commit=$(git rev-parse --short HEAD) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
        before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
        # shellcheck disable=SC2086
        python3 scripts/pathfinding_benchmark.py microbench ${target} --threads 32 --timeout-s 600 --routes index --repeats 3 \
            --configs baseline --set few_sources_limit=0 --set deep_graph_levels=0 --set sparse_level_divisor=${divisor} \
            --shapes random multi_source ${points} --notes "B sparse level divisor ${divisor}, lanes forced, probe off, ${graph}" \
            > "${HERE}/logs/B_divisor${divisor}_${graph}.out" 2>&1
        for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/microbench_*.csv | sort)); do
            mv "${f}" "${HERE}/B/B_divisor${divisor}_${graph}_$(basename "${f}")"
        done
    done
done
echo "$(date -u +%FT%TZ) B_DIVISOR_DONE" >> "${LOG}"
