#!/usr/bin/env bash
# The lengths cost rule (thirteenth part): k sources with LEN_TARGETS destinations each (200), index route, 32
# threads, three repeats, this worktree's build.
#   <tag>ref   the default (per source up to 8 sources, lanes above unless the probe finds a deep graph), the
#              per-source kernel alone (single_source_kernel) and the lanes alone (multi_source_dedup), k = 2 to 256
#   <tag>rule  lengths_cost_rule = true under the default, and the lanes alone, k = 2 to 1024
# LEN_TAG (len_), LEN_TARGETS (200), LEN_SET (further settings of the rule's run), LEN_PASSES (ref rule),
# LEN_REF_CONFIGS, LEN_REF_COUNTS, LEN_REF_SET (the reference pass with other configurations, counts, settings).
# The rule's pass needs the build with tools/lengths_cost_rule.patch applied (the rule was not kept).
# Usage, from the worktree root: tools/run_lengths.sh [graph ...]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
OUT="${HERE}/lengths"
mkdir -p "${OUT}" "${HERE}/logs"
EXTENSION="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
H="python3 scripts/pathfinding_benchmark.py"
TAG="${LEN_TAG:-len_}"
TARGETS="${LEN_TARGETS:-200}"

run() { # tag graph configs counts settings
    local tag="$1" graph="$2" configs="$3" counts="$4" settings="$5" target
    case "${graph}" in sf*) target="--scale-factor ${graph#sf}" ;; *) target="--dataset ${graph}" ;; esac
    echo "$(date -u +%FT%TZ) ${tag} ${graph} start commit=$(git rev-parse --short HEAD) extension=$(sha256sum "${EXTENSION}" | cut -c1-16) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
    # shellcheck disable=SC2086
    DUCKPGQ_EXTENSION="${EXTENSION}" $H microbench ${target} --threads 32 --repeats 3 --timeout-s ${LEN_TIMEOUT:-600} --routes index \
        --configs ${configs} --shapes all_pairs --source-count ${counts} --target-count ${TARGETS} ${settings} \
        --notes "lengths cost rule, ${graph} ${tag} targets=${TARGETS}" > "${HERE}/logs/${tag}_${graph}.out" 2>&1
    status=$?
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)); do
        mv "${f}" "${OUT}/${tag}_${graph}_$(basename "${f}")"
    done
    echo "$(date -u +%FT%TZ) ${tag} ${graph} end exit=${status} load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
}

until [ "$(cut -d. -f1 /proc/loadavg)" -lt 2 ]; do sleep 10; done
for graph in ${*:-sf10 sf30 sf100 sf300 cit-Patents wiki-Talk kgs dota-league datagen-7_7-zf graph500-22 datagen-8_4-fb graph500-24 osm-oberbayern}; do
    for pass in ${LEN_PASSES:-ref rule}; do
        if [ "${pass}" = ref ]; then
            run "${TAG}ref" "${graph}" "${LEN_REF_CONFIGS:-baseline single_source_kernel multi_source_dedup}" "${LEN_REF_COUNTS:-2 4 8 16 32 64 256}" "${LEN_REF_SET:-}"
        else
            run "${TAG}rule" "${graph}" "baseline multi_source_dedup" "2 4 8 16 32 64 256 1024" "--set lengths_cost_rule=true ${LEN_SET:-}"
        fi
    done
done
echo "$(date -u +%FT%TZ) ${TAG}DONE" >> "${LOG}"
