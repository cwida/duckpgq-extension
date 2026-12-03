#!/usr/bin/env bash
# Dry run of the validation subset of repro/run_all.sh on the desk: every system on one of the new graphs, one
# repeat, a 60 s timeout, to see that every loader and query runs on a graph the harness has not seen and what the
# steps report. Not a measurement. The baseline containers are started for the run and stopped after it; the step
# markers and logs go to dryrun/ so that repro/logs stays as it was.
# Usage, from the worktree root: tools/dry_run_validation.sh [graph ...]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/dryrun" "${HERE}/logs"
graphs="${*:-wiki-Talk}"
echo "$(date -u +%FT%TZ) dryrun start graphs=${graphs} commit=$(git rev-parse --short HEAD)" >> "${LOG}"
repro/containers.sh start > "${HERE}/logs/dryrun_containers.out" 2>&1
echo "$(date -u +%FT%TZ) dryrun containers exit=$?" >> "${LOG}"
before=$(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)
VALIDATION_DATASETS="${graphs}" TIMEOUT_S=60 REPEATS=1 repro/run_all.sh validation 2>&1 | while read -r line; do
    echo "$(date -u +%FT%TZ) dryrun ${line}" >> "${LOG}"
done
for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)); do
    mv "${f}" "${HERE}/dryrun/$(basename "${f}")"
done
for name in ${graphs}; do
    for f in repro/logs/*"${name//-/_}"*; do
        [ -e "${f}" ] && mv "${f}" "${HERE}/dryrun/"
    done
done
repro/containers.sh stop > /dev/null 2>&1
echo "$(date -u +%FT%TZ) DRYRUN_DONE" >> "${LOG}"
