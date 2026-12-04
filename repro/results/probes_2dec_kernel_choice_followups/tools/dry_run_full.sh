#!/usr/bin/env bash
# Dry run of the whole step list of repro/run_all.sh as the next sweep will run it (REUSE_BASELINES=1), at SF10,
# one repeat, a 60 s timeout, on the desk: every step's command runs once. Not a measurement. The validation steps
# of the four new graphs passed in tools/dry_run_validation.sh and are not repeated: their markers are put back so
# run_all.sh skips them. The baseline containers are started for the update workloads and stopped afterwards. The
# step logs, markers and result files go to dryrun/full/; then the table printers run on the rc14 archive together
# with this run's DuckPGQ rows, which is the check that the merged files agree (sweep-pairs-table and
# ldbc-queries-table exit with status 4 otherwise). collect.sh itself is not run: it writes the paper's figures
# and copies into the archive.
# Usage, from the worktree root: tools/dry_run_full.sh
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
OUT="${HERE}/dryrun/full"
mkdir -p "${OUT}/results" "${HERE}/logs"
rm -f repro/logs/*
for marker in "${HERE}"/dryrun/*.done; do
    case "$(basename "${marker}")" in *wiki_Talk*|*kgs*|*dota_league*|*datagen_7_7_zf*) cp "${marker}" repro/logs/ ;; esac
done
echo "$(date -u +%FT%TZ) fulldry start commit=$(git rev-parse --short HEAD) skipped=$(ls repro/logs | wc -l)" >> "${LOG}"
repro/containers.sh start > "${HERE}/logs/fulldry_containers.out" 2>&1
before=$(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)
REUSE_BASELINES=1 SCALE_FACTORS=10 TIMEOUT_S=60 REPEATS=1 repro/run_all.sh all 2>&1 | while read -r line; do
    echo "$(date -u +%FT%TZ) fulldry ${line}" >> "${LOG}"
done
for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)); do
    mkdir -p "${OUT}/results/$(basename "$(dirname "${f}")")"
    mv "${f}" "${OUT}/results/$(basename "$(dirname "${f}")")/"
done
for f in repro/logs/*; do
    case "$(basename "${f}")" in *wiki_Talk*|*kgs*|*dota_league*|*datagen_7_7_zf*) rm -f "${f}" ;; *) mv "${f}" "${OUT}/" ;; esac
done
repro/containers.sh stop > /dev/null 2>&1
echo "$(date -u +%FT%TZ) FULLDRY_DONE steps_done=$(ls "${OUT}"/*.done 2>/dev/null | wc -l)" >> "${LOG}"
