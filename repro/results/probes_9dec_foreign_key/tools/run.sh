#!/usr/bin/env bash
# Probes of 9 Dec 2026: what a FOREIGN KEY from the edge table to the vertex table costs on the CSR index route.
# The harness option --knows-schema builds the working copy either way: fk (person(id) PRIMARY KEY, both knows keys
# FOREIGN KEY REFERENCES person(id)) or plain (the table re-created and re-filled the same way without constraints).
# Not matrix steps. Three repeats each; this worktree's build; 32 threads.
#   oracle      the matrix's correctness check (concurrent_sf10_r4_check: both routes in one read transaction) with fk
#   stream      190 commits of 2000 knows operations, a query after each, index route (index_auto), SF10 and SF100
#   concurrent  one writer (190 commits of 2000 at SF10, 100 at SF100, 200 ms pause) beside 4 and 16 readers at SF10
#               and 16 at SF100, index route
#   load        tools/load_and_point.py: bulk load, CREATE INDEX, memory, file size, and 65,536 pairs at SF100
# Usage, from the worktree root: tools/run.sh [part ...]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
export DUCKPGQ_EXTENSION="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/logs" "${HERE}/results"
H="python3 scripts/pathfinding_benchmark.py"

run() { # name, harness arguments...
    local name="$1"; shift
    local before; before=$(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)
    echo "$(date -u +%FT%TZ) ${name} start load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"
    # shellcheck disable=SC2086
    $H "$@" > "${HERE}/logs/${name}.out" 2>&1
    local status=$?
    for f in $(comm -13 <(echo "${before}") <(ls data/ldbc-pathfinding/results/*/*.csv 2>/dev/null | sort)); do
        mv "${f}" "${HERE}/results/${name}__$(basename "${f}")"
    done
    echo "$(date -u +%FT%TZ) ${name} end exit=${status}" >> "${LOG}"
}

until [ "$(cut -d. -f1 /proc/loadavg)" -lt 2 ]; do sleep 10; done
for part in ${*:-oracle stream concurrent load}; do
    case "${part}" in
    oracle)
        run oracle_sf10_r4_fk update-concurrent --scale-factor 10 --threads 32 --batch-size 2000 --batches 190 --readers 4 \
            --writer-pause-ms 200 --fold-ratio 0.01 --knows-schema fk --notes "fk probe, correctness check, both routes"
        ;;
    stream)
        for sf in 10 100; do for rep in 1 2 3; do for schema in plain fk; do
            run "stream_sf${sf}_${schema}_${rep}" update-run --scale-factor "${sf}" --threads 32 --batch-size 2000 --batches 190 \
                --query-pattern sssp --configs index_auto --knows-schema "${schema}" --notes "fk probe, stream, ${schema}"
        done; done; done
        ;;
    concurrent)
        for point in "10 4 190" "10 16 190" "100 16 100"; do
            # shellcheck disable=SC2086
            set -- ${point}
            for rep in 1 2 3; do for schema in plain fk; do
                run "concurrent_sf$1_r$2_${schema}_${rep}" update-concurrent --scale-factor "$1" --threads 32 --batch-size 2000 \
                    --batches "$3" --readers "$2" --writer-pause-ms 200 --routes index --knows-schema "${schema}" \
                    --tag "fk_${schema}" --notes "fk probe, concurrent, ${schema}"
            done; done
        done
        ;;
    load)
        echo "$(date -u +%FT%TZ) load start" >> "${LOG}"
        python3 "${HERE}/tools/load_and_point.py" "${HERE}/results/load_and_point.csv" 10 100 > "${HERE}/logs/load.out" 2>&1
        echo "$(date -u +%FT%TZ) load end exit=$?" >> "${LOG}"
        ;;
    esac
    echo "$(date -u +%FT%TZ) PART_DONE ${part}" >> "${LOG}"
done
echo "$(date -u +%FT%TZ) FKPROBE_DONE" >> "${LOG}"
