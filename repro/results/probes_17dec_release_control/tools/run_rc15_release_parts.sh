#!/usr/bin/env bash
# 17 Dec 2026, on the sweep machine, after the release control: parts 5, 2, 3 and 4 of the task. Sweep's binary
# and checkout throughout. Results in ~/sweep/rc15/release_parts.
set -u
source ~/sweep_env.sh
REPO=~/duckpgq-extension
H="python3 scripts/pathfinding_benchmark.py"
LADYBUG="env DUCKPGQ_KUZU_FLAVOR=ladybug ${HOME}/sweep/ladybug-venv311-v023/bin/python scripts/pathfinding_benchmark.py"
LOG=~/sweep/rc15/run_sweep.log
OUT=~/sweep/rc15/release_parts
RESULTS=${REPO}/data/ldbc-pathfinding/results
cd "${REPO}" || exit 1
until grep -q "RELEASE_CONTROL_DONE" "${LOG}"; do sleep 30; done
mkdir -p "${OUT}/results"
run_step() {
    local name="$1"; shift
    local before; before=$(ls ${RESULTS}/*/*.csv 2>/dev/null | sort)
    local start; start=$(date +%s)
    timeout 10800 "$@" > "${OUT}/${name}.out" 2>&1
    local code=$?
    for f in $(comm -13 <(echo "${before}") <(ls ${RESULTS}/*/*.csv 2>/dev/null | sort)); do
        mv "${f}" "${OUT}/results/${name}__$(basename "${f}")"
    done
    echo "${name} exit=${code} seconds=$(( $(date +%s) - start ))" >> "${OUT}/steps.log"
    echo "$(date -u +%FT%TZ) ${name} exit=${code}" >> "${LOG}"
}
echo "$(date -u +%FT%TZ) release parts start" >> "${LOG}"
# Part 5: fold threshold on the update stream, edge table with the keys
for ratio in 0.001 0.01 0.1; do
    run_step "fold_sf10_ratio_${ratio}" ${H} update-run --scale-factor 10 --threads 32 --batch-size 2000 --batches 190 --query-pattern sssp --configs index_auto --knows-schema fk --fold-ratio ${ratio} --notes "fold threshold ${ratio}, 17 Dec"
    run_step "fold_sf100_ratio_${ratio}" ${H} update-run --scale-factor 100 --threads 32 --batch-size 10000 --batches 150 --query-pattern sssp --configs index_auto --knows-schema fk --fold-ratio ${ratio} --notes "fold threshold ${ratio}, 17 Dec"
done
echo "$(date -u +%FT%TZ) PART5_DONE" >> "${LOG}"
# Part 3: one-pair points at a finer resolution (DuckPGQ before the servers start)
run_step "one_pair_resolution_duckpgq" python3 ~/sweep/one_pair_resolution.py "${OUT}/one_pair_resolution_duckpgq.csv" 10 100 300 wiki-Talk
(cd repro && ./containers.sh start > "${OUT}/containers_start.out" 2>&1); sleep 90
# Part 2: the environment record, with the servers up (GDS version)
DUCKPGQ_VOLUME_NOTE="gp3 1000 GiB, 16000 IOPS, 1000 MiB/s provisioned (EC2 API, 17 Dec)" bash repro/environment_17dec.sh > "${OUT}/ENVIRONMENT.txt" 2> "${OUT}/environment.err"
echo "$(date -u +%FT%TZ) PART2_DONE" >> "${LOG}"
for target in "--scale-factor 10" "--scale-factor 100" "--scale-factor 300" "--dataset wiki-Talk"; do
    name=$(echo "${target}" | awk '{print $2}' | tr '-' '_')
    run_step "one_pair_100x_${name}" ${H} sweep-pairs ${target} --threads 32 --repeats 101 --timeout-s 600 --pair-counts 1 --source-counts --systems kuzu neo4j --notes "one pair, 101 repeats, 17 Dec"
    run_step "one_pair_100x_${name}_ladybug" ${LADYBUG} sweep-pairs ${target} --threads 32 --repeats 101 --timeout-s 600 --pair-counts 1 --source-counts --systems kuzu --notes "one pair, 101 repeats, 17 Dec"
done
echo "$(date -u +%FT%TZ) PART3_DONE" >> "${LOG}"
# Part 4: Neo4j at SF300 with heap 31G and page cache 64G, then with the sweep's 16G and 16G (a new container each:
# the memory settings are fixed when the container is created; the image is the pinned one)
for config in "31G 64G" "16G 16G"; do
    heap=${config% *}; cache=${config#* }; tag="heap${heap}_cache${cache}"
    docker stop pf-neo4j > /dev/null 2>&1; docker rm pf-neo4j > /dev/null 2>&1
    (cd repro && NEO4J_HEAP=${heap} NEO4J_PAGECACHE=${cache} ./containers.sh start > "${OUT}/containers_${tag}.out" 2>&1); sleep 90
    docker inspect pf-neo4j --format '{{range .Config.Env}}{{println .}}{{end}}' | grep -i memory > "${OUT}/neo4j_${tag}_env.txt"
    run_step "neo4j_${tag}_bi19_sf300" ${H} ldbc-queries --scale-factor 300 --threads 32 --repeats 3 --timeout-s 600 --systems neo4j --queries bi19 --notes "Neo4j ${heap} heap, ${cache} page cache, 17 Dec"
    run_step "neo4j_${tag}_pairs_sf300" ${H} sweep-pairs --scale-factor 300 --threads 32 --repeats 3 --timeout-s 600 --pair-counts 1 1024 16384 --source-counts --systems neo4j --notes "Neo4j ${heap} heap, ${cache} page cache, 17 Dec"
done
echo "$(date -u +%FT%TZ) RELEASE_PARTS_DONE" >> "${LOG}"
