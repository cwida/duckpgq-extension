#!/usr/bin/env bash
# Measurement D: the epoch statistic of the shape probe (step 3).
#   verdicts  per graph, a query with 1024 pairs and one with 128 sources x all, once with the statistic of the
#             index epoch and once with the per-query probe; the partition limit of the rule is off
#             (deep_graph_partitions = 0) and the limit is 16 sources for every shape, so that the rule is asked
#             on every graph. The strategy column of the result files holds the verdict, the outcome counts, the
#             median level count and the time of the statistic's run (shape_probe_epoch_us).
#   germany   the same for Germany, 100 pairs (driver of the Nav-Index probes; single runs)
#   create    CREATE INDEX at SF300 and on graph500-24, three repeats, rc14 against the branch (fixed-costs with
#             --systems none: the index part only)
#   fold      a fold at SF300 and on graph500-24 on a copy of the database: 20,000 edges inserted, then
#             duckpgq_csr_index_fold timed, three repeats, rc14 against the branch
# Usage, from the worktree root: tools/run_d.sh [verdicts germany create fold]
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
ROOT="$(cd "${HERE}/../../.." && pwd)"
cd "${ROOT}" || exit 1
LOG="${HERE}/logs/run.log"
mkdir -p "${HERE}/D"
RC14="${ROOT}/data/ldbc-pathfinding/builds/rc14/duckpgq.duckdb_extension"
BRANCH="${ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension"
CLI="${ROOT}/build/release/duckdb"
H="python3 scripts/pathfinding_benchmark.py"
stamp() { echo "$(date -u +%FT%TZ) D $1 commit=$(git rev-parse --short HEAD) load=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${LOG}"; }
collect() { # name, pattern, list of files before
    for f in $(comm -13 <(echo "$3") <(ls data/ldbc-pathfinding/results/*/$2 2>/dev/null | sort)); do
        mv "${f}" "${HERE}/D/D_$1_$(basename "${f}")"
    done
}

for part in ${*:-verdicts germany create fold}; do
    case "${part}" in
    verdicts)
        for graph in sf10 sf100 sf300 cit-Patents datagen-8_4-fb graph500-24 osm-oberbayern; do
            case "${graph}" in sf*) target="--scale-factor ${graph#sf}" ;; *) target="--dataset ${graph}" ;; esac
            for source in epoch query; do
                [ "${source}" = epoch ] && statistic=true || statistic=false
                stamp "verdict ${graph} ${source} start"
                before=$(ls data/ldbc-pathfinding/results/*/microbench_*.csv 2>/dev/null | sort)
                # shellcheck disable=SC2086
                DUCKPGQ_EXTENSION="${BRANCH}" $H microbench ${target} --threads 32 --repeats 1 --timeout-s 600 --routes index \
                    --configs baseline --set few_sources_limit=16 --set deep_graph_partitions=0 \
                    --set deep_graph_epoch_statistic=${statistic} --shapes random multi_source --pair-counts 1024 \
                    --source-counts 128 --notes "D verdict of the deep-graph rule, ${source}, ${graph}" \
                    > "${HERE}/logs/D_verdict_${graph}_${source}.out" 2>&1
                collect "verdict_${graph}_${source}" "microbench_*.csv" "${before}"
            done
        done ;;
    germany)
        for source in epoch query; do
            [ "${source}" = epoch ] && statistic=true || statistic=false
            stamp "verdict germany ${source} start"
            (
                export NAV_OUT="${HERE}/D/germany" NAV_WORK="${HOME}/navindex/work_head" NAV_CLI="${CLI}" NAV_EXT="${BRANCH}"
                export NAV_WORKLOADS="w2" NAV_ROUTES="index" NAV_REPEATS=1 NAV_WARMUP=0 NAV_DUMP=0 NAV_PAIR_COUNTS="100" NAV_TIMEOUT=600
                export NAV_SYSTEM="traversal-choice-verdict-${source}" NAV_CONFIGS="default"
                export NAV_SETTINGS="few_sources_limit=16 deep_graph_partitions=0 deep_graph_epoch_statistic=${statistic}"
                mkdir -p "${NAV_OUT}"
                python3 "${ROOT}/repro/results/probes_18nov_navindex/tools/navprobe.py" duckpgq germany \
                    > "${NAV_OUT}/duckpgq_germany_${NAV_SYSTEM}.out" 2>&1
            )
        done
        stamp "verdict germany end" ;;
    create)
        for graph in sf300 graph500-24; do
            case "${graph}" in sf*) target="--scale-factor ${graph#sf}" ;; *) target="--dataset ${graph}" ;; esac
            for side in rc14 branch; do
                [ "${side}" = rc14 ] && extension="${RC14}" || extension="${BRANCH}"
                stamp "create ${graph} ${side} start"
                before=$(ls data/ldbc-pathfinding/results/*/fixed_costs_*.csv 2>/dev/null | sort)
                # shellcheck disable=SC2086
                DUCKPGQ_EXTENSION="${extension}" $H fixed-costs ${target} --threads 32 --repeats 3 --systems none \
                    --notes "D CREATE INDEX ${graph} ${side}" > "${HERE}/logs/D_create_${graph}_${side}.out" 2>&1
                collect "create_${graph}_${side}" "fixed_costs_*.csv" "${before}"
            done
        done
        stamp "create end" ;;
    fold)
        work="${ROOT}/data/ldbc-pathfinding/work"
        mkdir -p "${work}"
        for graph in sf300 graph500-24; do
            case "${graph}" in sf300) database="${ROOT}/data/ldbc-pathfinding/db/ldbc_sf300.duckdb" ;;
                               *) database="${ROOT}/data/ldbc-pathfinding/graphalytics/db/${graph}.duckdb" ;; esac
            for side in rc14 branch; do
                [ "${side}" = rc14 ] && extension="${RC14}" || extension="${BRANCH}"
                for repeat in 1 2 3; do
                    stamp "fold ${graph} ${side} ${repeat} start"
                    copy="${work}/d_fold_${graph}.duckdb"
                    rm -f "${copy}" "${copy}.wal"
                    cp "${database}" "${copy}"
                    "${CLI}" -unsigned -no-agent -csv "${copy}" > "${HERE}/D/fold_${graph}_${side}_${repeat}.out" 2>&1 <<EOF
LOAD '${extension}';
SET threads = 32;
SET duckpgq_csr_index_fold_ratio = 1000;
SELECT 'epoch_before=' || duckpgq_csr_index_stats('person_knows_person', 'pathfinding_benchmark_csr');
INSERT INTO person_knows_person (person1id, person2id) SELECT a.id, b.id FROM (SELECT id, row_number() OVER (ORDER BY id) AS n FROM person LIMIT 20000) a JOIN (SELECT id, row_number() OVER (ORDER BY id DESC) AS n FROM person LIMIT 20000) b USING (n);
SELECT 'pending=' || duckpgq_csr_index_stats('person_knows_person', 'pathfinding_benchmark_csr');
.timer on
SELECT duckpgq_csr_index_fold('person_knows_person', 'pathfinding_benchmark_csr');
.timer off
SELECT 'fold_stats=' || duckpgq_csr_index_fold_stats('person_knows_person', 'pathfinding_benchmark_csr');
SELECT 'after=' || duckpgq_csr_index_stats('person_knows_person', 'pathfinding_benchmark_csr');
EOF
                    rm -f "${copy}" "${copy}.wal"
                done
            done
        done
        stamp "fold end" ;;
    *) echo "unknown part ${part}" >&2; exit 2 ;;
    esac
done
echo "$(date -u +%FT%TZ) D_DONE" >> "${LOG}"
