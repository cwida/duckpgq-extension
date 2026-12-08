#!/usr/bin/env bash
# Dry run of the ladybug subset of repro/run_all.sh on the desk: every step that measures Kuzu, on LadybugDB, at SF10
# and on the Graphalytics, road and validation graphs, one repeat, a 60 s timeout. Not a measurement. The step logs,
# markers and result files go to dryrun/ladybug/.
# Usage, from the worktree root: tools/dry_run_ladybug.sh
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
OUT="${HERE}/dryrun/ladybug"
mkdir -p "${OUT}/results" "${HERE}/logs"
rm -f repro/logs/*
echo "$(date -u +%FT%TZ) ladydry start commit=$(git rev-parse --short HEAD)" >> "${LOG}"
before=$(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)
SCALE_FACTORS=10 TIMEOUT_S=60 REPEATS=1 repro/run_all.sh ladybug 2>&1 | while read -r line; do
    echo "$(date -u +%FT%TZ) ladydry ${line}" >> "${LOG}"
done
for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)); do
    mkdir -p "${OUT}/results/$(basename "$(dirname "${f}")")"
    mv "${f}" "${OUT}/results/$(basename "$(dirname "${f}")")/"
done
mv repro/logs/* "${OUT}/" 2>/dev/null
echo "$(date -u +%FT%TZ) LADYDRY_DONE steps_done=$(ls "${OUT}"/*_ladybug.done 2>/dev/null | wc -l)" >> "${LOG}"
