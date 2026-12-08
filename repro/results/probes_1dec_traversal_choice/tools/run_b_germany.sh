#!/usr/bin/env bash
# Measurement B on Germany (maps/germany.tsv of the Nav-Index archive: 9,811,877 nodes, 15,631,438 edges, hop counts),
# 100 pairs of its generated queries, index route, with this branch's build: the lanes with the sparse check, the
# lanes without it, and one search per source from both ends. As on 19 Nov (probes_19nov_shape_probe/large): no
# warm-up, one timed run per process; the driver is probes_18nov_navindex/tools/navprobe.py.
# Usage, from the worktree root: tools/run_b_germany.sh prepare | time
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
DRIVER="${ROOT}/repro/results/probes_18nov_navindex/tools/navprobe.py"
OUT="${HERE}/B/germany"
mkdir -p "${OUT}"
export NAV_OUT="${OUT}" NAV_WORK="${HOME}/navindex/work_head"
export NAV_CLI="${ROOT}/build/release/duckdb" NAV_EXT="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
export NAV_WORKLOADS="w2" NAV_ROUTES="index" NAV_REPEATS=1 NAV_WARMUP=0 NAV_DUMP=0 NAV_PAIR_COUNTS="100" NAV_TIMEOUT=600
LOG="${HERE}/logs/run.log"
stamp() { echo "$(date -u +%FT%TZ) B germany $1 commit=$(git -C "${ROOT}" rev-parse --short HEAD) extension=$(sha256sum "${NAV_EXT}" | cut -c1-16) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"; }
case "${1:-time}" in
prepare)
    stamp "prepare start"
    python3 "${DRIVER}" prepare germany > "${OUT}/prepare_germany.out" 2>&1
    stamp "prepare end exit=$?" ;;
time)
    # The lanes for every source count (few_sources_limit = 0), the probe off; then the sparse check off; then the
    # per-source kernel (few_sources_limit = 1000000), which searches every pair from both ends
    for run in "lanes_sparse_check few_sources_limit=0 sparse_check=true" "lanes_full_check few_sources_limit=0 sparse_check=false" \
               "per_source few_sources_limit=1000000"; do
        name="${run%% *}"
        stamp "${name} start"
        NAV_SYSTEM="traversal-choice-${name}" NAV_CONFIGS="no_shape_probe" NAV_SETTINGS="${run#* }" \
            python3 "${DRIVER}" duckpgq germany > "${OUT}/duckpgq_germany_${name}.out" 2>&1
        stamp "${name} end exit=$?"
    done ;;
*) echo "usage: $0 prepare|time" >&2; exit 2 ;;
esac
