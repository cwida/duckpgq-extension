#!/usr/bin/env bash
# Item 1 of the follow-ups (my-beans-jwcx): flat result storage of the source groups and the wave order.
# "before" = the main checkout's build (dd619a45), "after" = this worktree's build, in one session; index route,
# 32 threads, three repeats, 600 s timeout. Points: random pairs, k sources x 200 destinations (the shape with a
# destination list per lane), sources x all; then IC13, BI19 and BI20 at SF100 and SF300. On the "after" build also
# the waves in arrival order (arrival_group_order).
# Usage, from the worktree root: tools/run_results_storage.sh [graph ... | ldbc]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/storage" "${HERE}/logs"
BEFORE="/local/home/dwolde/bootstrap/duckpgq-extension/build/release/extension/duckpgq/duckpgq.duckdb_extension"
AFTER="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
H="python3 scripts/pathfinding_benchmark.py"

run() { # name, extension, pattern, harness arguments
    local name="$1" extension="$2" pattern="$3"; shift 3
    echo "$(date -u +%FT%TZ) storage ${name} start commit=$(git rev-parse --short HEAD) extension=$(sha256sum "${extension}" | cut -c1-16) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    local before; before=$(ls data/ldbc-pathfinding/results/*/${pattern} 2>/dev/null | sort)
    DUCKPGQ_EXTENSION="${extension}" "$@" > "${HERE}/logs/storage_${name}.out" 2>&1
    local status=$?
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/${pattern} 2>/dev/null | sort)); do
        mv "${f}" "${HERE}/storage/storage_${name}_$(basename "${f}")"
    done
    echo "$(date -u +%FT%TZ) storage ${name} end exit=${status} load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
}

for graph in ${*:-sf10 sf100 sf300 cit-Patents graph500-24 ldbc}; do
    if [ "${graph}" = ldbc ]; then
        for sf in 100 300; do
            for side in before after; do
                [ "${side}" = before ] && extension="${BEFORE}" || extension="${AFTER}"
                # shellcheck disable=SC2086
                run "ldbc_sf${sf}_${side}" "${extension}" "ldbc_queries_*.csv" $H ldbc-queries --scale-factor ${sf} --threads 32 \
                    --repeats 3 --timeout-s 600 --systems duckpgq_index --notes "followups item 1, LDBC queries SF${sf} ${side}"
            done
        done
        continue
    fi
    case "${graph}" in sf*) target="--scale-factor ${graph#sf}" ;; *) target="--dataset ${graph}" ;; esac
    points="--shapes random all_pairs multi_source --pair-counts 2048 65536 --source-count 16 64 256 1024 --target-count 200 --source-counts 128 1024"
    [ "${graph}" = graph500-24 ] && points="--shapes random all_pairs multi_source --pair-counts 2048 --source-count 16 256 1024 --target-count 200 --source-counts 128"
    # shellcheck disable=SC2086
    run "${graph}_before" "${BEFORE}" "microbench_*.csv" $H microbench ${target} --threads 32 --repeats 3 --timeout-s 600 \
        --routes index --configs baseline ${points} --notes "followups item 1, ${graph}, before (dd619a45)"
    # shellcheck disable=SC2086
    run "${graph}_after" "${AFTER}" "microbench_*.csv" $H microbench ${target} --threads 32 --repeats 3 --timeout-s 600 \
        --routes index --configs baseline arrival_group_order ${points} --notes "followups item 1, ${graph}, after"
done
echo "$(date -u +%FT%TZ) STORAGE_DONE" >> "${LOG}"
