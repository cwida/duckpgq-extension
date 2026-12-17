#!/usr/bin/env bash
# 17 Dec 2026, on the sweep machine: control of the paper's numbers on the DuckDB release v2.0.0.
# Three sides, alternating, two rounds, 32 threads, three repeats:
#   sweep    ~/duckpgq-extension: binary c98aa632 on DuckDB 45f4fdf3 (the measured binary), its shell
#   release  ~/duckpgq-release: eval-freeze-rc16 (acd2cee9, C++ of e10f1dd5) on DuckDB v2.0.0 (d54cbbe3), its shell
#   merged   e10f1dd5's extension (~/duckpgq-merged) in the sweep's shell: same C++ as release on the sweep's DuckDB,
#            so that release / merged is the effect of the DuckDB version alone
# One harness for all sides: the sweep checkout's scripts/ are copied over the release checkout's. The release side
# has its own copies of the three LDBC databases (a newer DuckDB writes into them) and refreshes their CSR indexes
# with its build first, as run_all.sh does for a new build. Baseline servers are not running.
set -u
source ~/sweep_env.sh
SWEEP=~/duckpgq-extension; REL=~/duckpgq-release
MERGED_EXT=~/duckpgq-merged/build/release/extension/duckpgq/duckpgq.duckdb_extension
TOOLS=~/duckpgq-merged/repro/results/probes_9dec_foreign_key/tools
LOG=~/sweep/rc15/run_sweep.log
OUT=~/sweep/rc15/release_control
RESULTS=${SWEEP}/data/ldbc-pathfinding/results
until grep -q "RELEASE_BUILD_DONE" ~/sweep/rc15/release_build.log; do sleep 20; done
grep -q "All tests passed" ~/sweep/rc15/release_fulltests.out || { echo "$(date -u +%FT%TZ) release control: test suite did not pass, not measuring; RELEASE_CONTROL_DONE" >> "${LOG}"; exit 1; }
mkdir -p "${OUT}/results"
# release checkout: the sweep's harness, its own databases, shared sources and results
rm -rf "${REL}/scripts.acd2cee9"; cp -r "${REL}/scripts" "${REL}/scripts.acd2cee9"; cp -r "${SWEEP}/scripts/." "${REL}/scripts/"
D=${REL}/data/ldbc-pathfinding; mkdir -p "${D}/db" "${D}/work"
for e in graphalytics graphdb-export sources results; do [ -e "${D}/${e}" ] || ln -s "${SWEEP}/data/ldbc-pathfinding/${e}" "${D}/${e}"; done
for sf in 10 100 300; do cp "${SWEEP}/data/ldbc-pathfinding/db/ldbc_sf${sf}.duckdb" "${D}/db/"; done
echo "$(date -u +%FT%TZ) release control start; sweep ext $(sha256sum ${SWEEP}/build/release/extension/duckpgq/duckpgq.duckdb_extension | cut -c1-16) release ext $(sha256sum ${REL}/build/release/extension/duckpgq/duckpgq.duckdb_extension | cut -c1-16) merged ext $(sha256sum ${MERGED_EXT} | cut -c1-16)" >> "${LOG}"
(cd "${REL}" && for sf in 10 100 300; do python3 scripts/pathfinding_benchmark.py refresh-indexes --scale-factor ${sf} --threads 32; done) > "${OUT}/release_refresh_indexes.out" 2>&1
echo "release refresh-indexes exit=$?" >> "${OUT}/steps.log"

run_step() { # <name> <command...>   (cwd and DUCKPGQ_EXTENSION are set by the caller)
    local name="$1"; shift
    local before; before=$(ls ${RESULTS}/*/*.csv 2>/dev/null | sort)
    local start; start=$(date +%s)
    timeout 3600 "$@" > "${OUT}/${name}.out" 2>&1
    local code=$?
    for f in $(comm -13 <(echo "${before}") <(ls ${RESULTS}/*/*.csv 2>/dev/null | sort)); do
        mv "${f}" "${OUT}/results/${name}__$(basename "${f}")"
    done
    echo "${name} exit=${code} seconds=$(( $(date +%s) - start )) load=$(cut -d' ' -f1 /proc/loadavg)" >> "${OUT}/steps.log"
}
C="--threads 32 --repeats 3 --timeout-s 600"
for round in 1 2; do
    for side in sweep release merged; do
        unset DUCKPGQ_EXTENSION
        case "${side}" in
            sweep) cd "${SWEEP}";;
            release) cd "${REL}";;
            merged) cd "${SWEEP}"; export DUCKPGQ_EXTENSION="${MERGED_EXT}";;
        esac
        H="python3 scripts/pathfinding_benchmark.py"; S="${side}_${round}"; N="release control ${side}"
        run_step "ldbc_queries_sf300_${S}" ${H} ldbc-queries --scale-factor 300 ${C} --systems duckpgq_index --notes "${N}"
        run_step "sweep_pairs_sf100_${S}" ${H} sweep-pairs --scale-factor 100 ${C} --systems duckpgq_index --notes "${N}"
        run_step "update_sf100_sssp_${S}" ${H} update-run --scale-factor 100 --threads 32 --batch-size 10000 --batches 150 --query-pattern sssp --configs index_auto --notes "${N}"
        run_step "concurrent_sf100_r16_index_${S}" ${H} update-concurrent --scale-factor 100 --threads 32 --batch-size 2000 --batches 100 --readers 16 --writer-pause-ms 200 --routes index --tag "relctl_${side}" --notes "${N}"
        run_step "sweep_pairs_sf100_build_${S}" ${H} sweep-pairs --scale-factor 100 ${C} --systems duckpgq_build --notes "${N}"
        run_step "fixed_costs_sf100_${S}" ${H} fixed-costs --scale-factor 100 --threads 32 --repeats 3 --systems none --notes "${N}"
        run_step "update_sf10_sssp_fk_${S}" ${H} update-run --scale-factor 10 --threads 32 --batch-size 2000 --batches 190 --query-pattern sssp --configs index_auto --knows-schema fk --notes "${N}"
        run_step "load_sf100_${S}" python3 "${TOOLS}/load_and_point.py" "${OUT}/load_sf100_${S}.csv" 100
        run_step "recursive_sf10_${S}" ${H} sweep-pairs --scale-factor 10 ${C} --pair-counts 2048 --source-counts --systems duckpgq_index duckpgq_recursive --expected-errors duckpgq_recursive --notes "${N}"
    done
done
unset DUCKPGQ_EXTENSION
echo "$(date -u +%FT%TZ) RELEASE_CONTROL_DONE" >> "${LOG}"
