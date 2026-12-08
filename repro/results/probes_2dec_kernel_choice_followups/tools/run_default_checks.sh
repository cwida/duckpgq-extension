#!/usr/bin/env bash
# After the cost rule became the default: (1) IC13, BI19 and BI20 at SF100 and SF300 on this build, to compare with
# storage/ (the build before the rule); (2) the sample size of the rule: 8 and 16 searches against the default 32,
# the default configuration on the 13 graphs at 1024 and 16,384 random pairs.
# Usage, from the worktree root: tools/run_default_checks.sh
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/default" "${HERE}/logs"
EXTENSION="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
H="python3 scripts/pathfinding_benchmark.py"
for sf in 100 300; do
    before=$(ls data/ldbc-pathfinding/results/*/ldbc_queries_*.csv 2>/dev/null | sort)
    DUCKPGQ_EXTENSION="${EXTENSION}" $H ldbc-queries --scale-factor ${sf} --threads 32 --repeats 3 --timeout-s 600 \
        --systems duckpgq_index --notes "followups, LDBC queries SF${sf}, cost rule default" > "${HERE}/logs/default_ldbc_sf${sf}.out" 2>&1
    status=$?
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/ldbc_queries_*.csv 2>/dev/null | sort)); do
        mv "${f}" "${HERE}/default/ldbc_sf${sf}_$(basename "${f}")"
    done
    echo "$(date -u +%FT%TZ) checks ldbc sf${sf} end exit=${status}" >> "${LOG}"
done
for sample in 8 16; do
    TRIAL_CONFIGS="baseline" TRIAL_TAG="sample${sample}rule" TRIAL_COUNTS="1024 16384" TRIAL_SET="--set pairs_cost_sample=${sample}" \
        "${HERE}/tools/run_trial.sh" sf10 sf30 sf100 sf300 cit-Patents wiki-Talk kgs dota-league datagen-7_7-zf graph500-22 datagen-8_4-fb graph500-24 osm-oberbayern
    echo "$(date -u +%FT%TZ) checks sample ${sample} end" >> "${LOG}"
done
echo "$(date -u +%FT%TZ) CHECKS_DONE" >> "${LOG}"
