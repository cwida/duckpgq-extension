#!/usr/bin/env bash
# The index's directory in the sparse levels of a search from the source (8 Dec): the per-source kernel forced
# (single_source_kernel), with the directory (tag sdir_on) and without (sdir_off: pair_search_directory = false),
# k sources x 200 destinations and k sources x all vertices, index route, 32 threads, three repeats.
# Usage, from the worktree root: tools/run_single_directory.sh [graph ...]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
OUT="${HERE}/lengths"
mkdir -p "${OUT}"
EXTENSION="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
until [ "$(cut -d. -f1 /proc/loadavg)" -lt 2 ]; do sleep 10; done
for graph in ${*:-osm-oberbayern datagen-7_7-zf cit-Patents wiki-Talk sf100 graph500-22}; do
    case "${graph}" in sf*) target="--scale-factor ${graph#sf}" ;; *) target="--dataset ${graph}" ;; esac
    for tag in sdir_on sdir_off; do
        settings=""
        [ "${tag}" = sdir_off ] && settings="--set pair_search_directory=false"
        echo "$(date -u +%FT%TZ) ${tag} ${graph} start commit=$(git rev-parse --short HEAD) extension=$(sha256sum "${EXTENSION}" | cut -c1-16)" >> "${LOG}"
        before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
        # shellcheck disable=SC2086
        DUCKPGQ_EXTENSION="${EXTENSION}" python3 scripts/pathfinding_benchmark.py microbench ${target} --threads 32 --repeats 3 --timeout-s 600 \
            --routes index --configs single_source_kernel --shapes all_pairs multi_source --source-count 1 4 16 --target-count 200 \
            --source-counts 1 4 16 ${settings} --notes "single-source directory, ${graph} ${tag}" > "${HERE}/logs/${tag}_${graph}.out" 2>&1
        status=$?
        for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)); do
            mv "${f}" "${OUT}/${tag}_${graph}_$(basename "${f}")"
        done
        echo "$(date -u +%FT%TZ) ${tag} ${graph} end exit=${status}" >> "${LOG}"
    done
done
echo "$(date -u +%FT%TZ) sdir_DONE" >> "${LOG}"
