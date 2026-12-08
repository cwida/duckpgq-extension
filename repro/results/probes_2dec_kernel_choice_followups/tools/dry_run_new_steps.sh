#!/usr/bin/env bash
# Dry run of the sweep steps added on 8 Dec (microbench_lengths_crossover_*, microbench_pairs_split_*) through
# repro/run_all.sh on the desk: SF10 and the eight other graphs, one repeat, a 60 s timeout. Every other step is
# marked done beforehand so that only the new ones run. Not a measurement. Logs, markers and result files go to
# dryrun/new_steps/.
# Usage, from the worktree root: tools/dry_run_new_steps.sh
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
OUT="${HERE}/dryrun/new_steps"
mkdir -p "${OUT}/results" "${HERE}/logs" repro/logs
rm -f repro/logs/*
for name in $(STEP_LIST_ONLY=1 SCALE_FACTORS=10 repro/run_all.sh 2>/dev/null | grep -v "lengths_crossover\|pairs_split"); do
    echo "marked for the dry run of the new steps" > "repro/logs/${name}.done"
done
echo "$(date -u +%FT%TZ) newdry start commit=$(git rev-parse --short HEAD)" >> "${LOG}"
before=$(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)
SCALE_FACTORS=10 TIMEOUT_S=60 REPEATS=1 repro/run_all.sh 2>&1 | grep -v "^\[skip\]" | while read -r line; do
    echo "$(date -u +%FT%TZ) newdry ${line}" >> "${LOG}"
done
for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)); do
    mkdir -p "${OUT}/results/$(basename "$(dirname "${f}")")"
    mv "${f}" "${OUT}/results/$(basename "$(dirname "${f}")")/"
done
grep -L "marked for the dry run" repro/logs/*.done 2>/dev/null | while read -r f; do mv "${f}" "${f%.done}.out" "${OUT}/" 2>/dev/null; done
mv repro/logs/*.out "${OUT}/" 2>/dev/null
rm -f repro/logs/*.done
echo "$(date -u +%FT%TZ) NEWDRY_DONE steps_done=$(ls "${OUT}"/*.done 2>/dev/null | wc -l)" >> "${LOG}"
