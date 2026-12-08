#!/usr/bin/env bash
# Where the pairs cost rule starts. It needs a sample (32) and one full batch (256), 288 source groups; the pairs
# limit of 512 keeps it off below that count. Random pairs at 320, 384, 448 and 512 on the 13 graphs, index route,
# 32 threads, three repeats: the default (per source up to 512 pairs: tag low_ref, configuration baseline), the
# lanes at these counts (low_ref, multi_source_dedup), and the rule from 288 groups (tag low_rule: baseline with
# few_sources_limit_pairs = 287).
# Usage, from the worktree root: tools/run_low_counts.sh
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
GRAPHS="sf10 sf30 sf100 sf300 cit-Patents wiki-Talk kgs dota-league datagen-7_7-zf graph500-22 datagen-8_4-fb graph500-24 osm-oberbayern"
until [ "$(cut -d. -f1 /proc/loadavg)" -lt 2 ]; do sleep 10; done
# shellcheck disable=SC2086
TRIAL_CONFIGS="baseline multi_source_dedup" TRIAL_TAG=low_ref TRIAL_COUNTS="320 384 448 512" "${HERE}/tools/run_trial.sh" ${GRAPHS}
# shellcheck disable=SC2086
TRIAL_CONFIGS="baseline" TRIAL_TAG=low_rule TRIAL_COUNTS="320 384 448 512" TRIAL_SET="--set few_sources_limit_pairs=287" "${HERE}/tools/run_trial.sh" ${GRAPHS}
echo "$(date -u +%FT%TZ) LOWCOUNTS_DONE" >> "${HERE}/logs/run.log"
