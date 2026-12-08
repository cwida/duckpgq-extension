#!/usr/bin/env bash
# Item 3 of the follow-ups (my-beans-jwcx): the pairs trial against the fixed rule and against the per-source kernel
# at every count. Random pairs on seven graphs, index route, 32 threads, three repeats, 600 s timeout, this
# worktree's build in one session per graph. Configurations: baseline (the rule in the code: per source to 512
# pairs, lanes above unless the probe finds a deep graph), pairs_trial, single_source_kernel (few_sources_limit =
# 1000000). The lanes at every count are the baseline's rows wherever its strategy says lane_waves.
# TRIAL_CONFIGS, TRIAL_COUNTS, TRIAL_TAG, TRIAL_SET, TRIAL_THREADS (32) and TRIAL_TIMEOUT (600) vary the run for the
# later parts (the files of a run carry its tag).
# Usage, from the worktree root: tools/run_trial.sh [graph ...]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/trial" "${HERE}/logs"
EXTENSION="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
H="python3 scripts/pathfinding_benchmark.py"
CONFIGS="${TRIAL_CONFIGS:-baseline pairs_trial single_source_kernel}"
COUNTS="${TRIAL_COUNTS:-1024 2048 4096 16384 65536}"
TAG="${TRIAL_TAG:-trial}"

for graph in ${*:-sf10 sf100 sf300 cit-Patents datagen-8_4-fb graph500-24 osm-oberbayern}; do
    case "${graph}" in sf*) target="--scale-factor ${graph#sf}" ;; *) target="--dataset ${graph}" ;; esac
    echo "$(date -u +%FT%TZ) ${TAG} ${graph} start commit=$(git rev-parse --short HEAD) extension=$(sha256sum "${EXTENSION}" | cut -c1-16) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
    # shellcheck disable=SC2086
    DUCKPGQ_EXTENSION="${EXTENSION}" $H microbench ${target} --threads ${TRIAL_THREADS:-32} --repeats 3 --timeout-s ${TRIAL_TIMEOUT:-600} --routes index \
        --configs ${CONFIGS} --shapes random --pair-counts ${COUNTS} ${TRIAL_SET:-} \
        --notes "followups item 3, pairs trial, ${graph} ${TAG}" > "${HERE}/logs/${TAG}_${graph}.out" 2>&1
    status=$?
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)); do
        mv "${f}" "${HERE}/trial/${TAG}_${graph}_$(basename "${f}")"
    done
    echo "$(date -u +%FT%TZ) ${TAG} ${graph} end exit=${status} load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
done
echo "$(date -u +%FT%TZ) ${TAG}_DONE" >> "${LOG}"
