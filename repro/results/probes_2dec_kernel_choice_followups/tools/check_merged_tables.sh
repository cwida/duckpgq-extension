#!/usr/bin/env bash
# What collect.sh does for the tables, on the rc14 archive (repro/results) together with the DuckPGQ rows of the
# full dry run (dryrun/full/results): sweep-pairs-table and ldbc-queries-table per graph, the archive's files first
# and the dry run's after them, so that the dry run's DuckPGQ rows replace the archive's and the other systems' rows
# stand. Each printer exits with status 4 when the systems of a point disagree on the answer. Output to
# dryrun/full/tables/. Nothing is written to the archive or to the paper.
# Usage, from the worktree root: tools/check_merged_tables.sh
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
H="python3 scripts/pathfinding_benchmark.py"
NEW="${HERE}/dryrun/full/results"
OUT="${HERE}/dryrun/full/tables"
mkdir -p "${OUT}"
status=0
check() { # name, printer, files...
    local name="$1" printer="$2"; shift 2
    $H "${printer}" "$@" > "${OUT}/${name}.txt" 2>&1
    local code=$?
    echo "${name}: ${printer} over $# files, exit ${code}"
    [ "${code}" -ne 0 ] && { status=1; tail -6 "${OUT}/${name}.txt" | cut -c1-200; }
}
check sweep_sf10 sweep-pairs-table $(ls repro/results/sf10/sweep_pairs_sf10_threads32_*.csv | sort -t_ -k5,5n) "${NEW}"/sf10/sweep_pairs_sf10_threads32_*.csv
check ldbc_sf10 ldbc-queries-table $(ls repro/results/sf10/ldbc_queries_sf10_threads32_*.csv | sort -t_ -k5,5n) "${NEW}"/sf10/ldbc_queries_sf10_threads32_*.csv
for dir in graphalytics_cit_Patents graphalytics_graph500_24 graphalytics_datagen_8_4_fb graphalytics_osm_oberbayern; do
    check "sweep_${dir}" sweep-pairs-table repro/results/${dir}/sweep_pairs_*.csv "${NEW}"/${dir}/sweep_pairs_*.csv
done
exit ${status}
