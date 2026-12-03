#!/usr/bin/env bash
# After the setup fix of the per-source kernel: (1) IC13, BI19 and BI20 at SF100 and SF300 on this build; (2) the
# kernel of the pairs at other thread counts: 4, 8 and 16 threads (32 is the run of tag setup), the default (the
# cost rule), the fixed rule before it and the per-source kernel at every count, random pairs 1024 and 16,384, on
# two graphs where the lanes win (SF100, SF300) and three where the per-source kernel does (graph500-22, wiki-Talk,
# cit-Patents). 300 s timeout.
# Usage, from the worktree root: tools/run_threads.sh
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/default" "${HERE}/logs"
EXTENSION="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
H="python3 scripts/pathfinding_benchmark.py"
until [ "$(cut -d. -f1 /proc/loadavg)" -lt 2 ]; do sleep 10; done
for sf in 100 300; do
    before=$(ls data/ldbc-pathfinding/results/*/ldbc_queries_*.csv 2>/dev/null | sort)
    DUCKPGQ_EXTENSION="${EXTENSION}" $H ldbc-queries --scale-factor ${sf} --threads 32 --repeats 3 --timeout-s 600 \
        --systems duckpgq_index --notes "followups, LDBC queries SF${sf}, setup fix" > "${HERE}/logs/setup_ldbc_sf${sf}.out" 2>&1
    status=$?
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/ldbc_queries_*.csv 2>/dev/null | sort)); do
        mv "${f}" "${HERE}/default/setup_ldbc_sf${sf}_$(basename "${f}")"
    done
    echo "$(date -u +%FT%TZ) threads ldbc sf${sf} end exit=${status}" >> "${LOG}"
done
for threads in 4 8 16; do
    TRIAL_CONFIGS="baseline no_pairs_cost_rule single_source_kernel" TRIAL_TAG="threads${threads}" TRIAL_COUNTS="1024 16384" \
        TRIAL_THREADS="${threads}" TRIAL_TIMEOUT=300 "${HERE}/tools/run_trial.sh" sf100 sf300 graph500-22 wiki-Talk cit-Patents
    echo "$(date -u +%FT%TZ) threads count ${threads} end" >> "${LOG}"
done
echo "$(date -u +%FT%TZ) THREADS_DONE" >> "${LOG}"
