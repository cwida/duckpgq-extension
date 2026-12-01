#!/usr/bin/env bash
# Measurement C: the branch (steps 1 and 2: sparse check, limits by shape) against the rc14 binary in one session,
# on the points of the sweep: random pairs 1 to 65536 and sources x all 1 to 1024 (cit-Patents: sources x all only,
# as in the sweep), index route, 32 threads, three repeats, 600 s timeout. Per graph: rc14 with its defaults, then
# the branch with its defaults (baseline) and with the deep-graph probe off (no_shape_probe). Then IC13, BI19 and
# BI20 at SF100 and SF300 on both binaries (defaults).
# Usage, from the worktree root: tools/run_c.sh [graph ... | ldbc]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/C"
RC14="${ROOT}/data/ldbc-pathfinding/builds/rc14/duckpgq.duckdb_extension"
BRANCH="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
H="python3 scripts/pathfinding_benchmark.py"

run() { # name, extension, pattern of the result files, harness arguments
    local name="$1" extension="$2" pattern="$3"; shift 3
    echo "$(date -u +%FT%TZ) C ${name} start commit=$(git rev-parse --short HEAD) extension=$(sha256sum "${extension}" | cut -c1-16) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    local before; before=$(ls data/ldbc-pathfinding/results/*/${pattern} 2>/dev/null | sort)
    DUCKPGQ_EXTENSION="${extension}" "$@" > "${HERE}/logs/C_${name}.out" 2>&1
    local status=$?
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/${pattern} 2>/dev/null | sort)); do
        mv "${f}" "${HERE}/C/C_${name}_$(basename "${f}")"
    done
    echo "$(date -u +%FT%TZ) C ${name} end exit=${status} load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
}

for graph in ${*:-sf10 osm-oberbayern cit-Patents sf100 sf300 datagen-8_4-fb graph500-24 ldbc}; do
    if [ "${graph}" = ldbc ]; then
        for sf in 100 300; do
            for side in rc14 branch; do
                [ "${side}" = rc14 ] && extension="${RC14}" || extension="${BRANCH}"
                # shellcheck disable=SC2086
                run "ldbc_sf${sf}_${side}" "${extension}" "ldbc_queries_*.csv" $H ldbc-queries --scale-factor ${sf} --threads 32 \
                    --repeats 3 --timeout-s 600 --systems duckpgq_index --notes "C LDBC queries SF${sf} ${side}"
            done
        done
        continue
    fi
    case "${graph}" in sf*) target="--scale-factor ${graph#sf}" ;; *) target="--dataset ${graph}" ;; esac
    if [ "${graph}" = cit-Patents ]; then
        points="--shapes multi_source --source-counts 1 16 128 1024"
    else
        points="--shapes random multi_source --pair-counts 1 16 128 1024 2048 16384 65536 --source-counts 1 16 128 1024"
    fi
    # shellcheck disable=SC2086
    run "${graph}_rc14" "${RC14}" "microbench_*.csv" $H microbench ${target} --threads 32 --repeats 3 --timeout-s 600 \
        --routes index --configs baseline ${points} --notes "C sweep points ${graph} rc14 3025ab1b defaults"
    # shellcheck disable=SC2086
    run "${graph}_branch" "${BRANCH}" "microbench_*.csv" $H microbench ${target} --threads 32 --repeats 3 --timeout-s 600 \
        --routes index --configs baseline no_shape_probe ${points} --notes "C sweep points ${graph} branch defaults and probe off"
done
echo "$(date -u +%FT%TZ) C_DONE" >> "${LOG}"
