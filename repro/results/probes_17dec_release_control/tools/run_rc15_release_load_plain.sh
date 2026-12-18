#!/usr/bin/env bash
# 17 Dec 2026: the load without the keys on the three sides of the release control (the probe of 9 Dec left the key
# requirement on, so the plain rows of the release and merged sides were refused at CREATE INDEX). Plain schema
# only, two alternating rounds, after the other parts.
set -u
source ~/sweep_env.sh
SWEEP=~/duckpgq-extension; REL=~/duckpgq-release
MERGED_EXT=~/duckpgq-merged/build/release/extension/duckpgq/duckpgq.duckdb_extension
LOG=~/sweep/rc15/run_sweep.log; OUT=~/sweep/rc15/release_control
until grep -q "RELEASE_PARTS_DONE" "${LOG}"; do sleep 30; done
(cd "${SWEEP}/repro" && ./containers.sh stop > /dev/null 2>&1); sleep 20
for round in 1 2; do
    for side in sweep release merged; do
        unset DUCKPGQ_EXTENSION
        case "${side}" in sweep) cd "${SWEEP}";; release) cd "${REL}";; merged) cd "${SWEEP}"; export DUCKPGQ_EXTENSION="${MERGED_EXT}";; esac
        LOAD_SCHEMAS=plain python3 ~/sweep/load_and_point_17dec.py "${OUT}/load_plain_sf100_${side}_${round}.csv" 100 > "${OUT}/load_plain_sf100_${side}_${round}.out" 2>&1
        echo "load_plain_sf100_${side}_${round} exit=$?" >> "${OUT}/steps.log"
    done
done
unset DUCKPGQ_EXTENSION
echo "$(date -u +%FT%TZ) LOAD_PLAIN_DONE" >> "${LOG}"
