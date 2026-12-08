# Shared settings for the reproduction scripts. Source, do not execute.
# Every value can be overridden from the environment before calling a script.

REPRO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${REPRO_DIR}/.." && pwd)"

# LDBC SNB data generator (Dtenwolde/ldbc-data-gen). The harness reads DUCKPGQ_GENERATOR_ROOT.
: "${DUCKPGQ_GENERATOR_ROOT:=${HOME}/git/ldbc-data-gen}"
: "${GENERATOR_REPO:=https://github.com/Dtenwolde/ldbc-data-gen}"
: "${GENERATOR_COMMIT:=1add85f}"
export DUCKPGQ_GENERATOR_ROOT

# Scale factors and thread count used in the paper
: "${SCALE_FACTORS:=10 100 300}"
: "${GRAPHALYTICS_DATASETS:=cit-Patents graph500-24 datagen-8_4-fb}"
# Road networks: graphs the harness builds from a local edge list (LOCAL_EDGE_LIST_DATASETS in the harness; the edge
# list is expected under DUCKPGQ_EDGE_LIST_DIR, default ~/navindex/data/data)
: "${ROAD_DATASETS:=osm-oberbayern}"
# Validation graphs (3 Dec): Graphalytics graphs that no rule, limit or constant of the operator was set on; they
# entered the matrix after the kernel choice for pairs was fixed, to show it on graphs that played no part in it.
# wiki-Talk (2.4M vertices, 5M edges, directed), kgs (0.8M, 36M), dota-league (61K, 102M), datagen-7_7-zf (13M, 66M)
: "${VALIDATION_DATASETS:=wiki-Talk kgs dota-league datagen-7_7-zf}"
: "${THREADS:=$(nproc)}"
: "${REPEATS:=3}"
: "${TIMEOUT_S:=600}"
: "${CLIENT_THREADS:=32}"

# Baseline servers (Docker). Host ports match the harness defaults.
: "${MEMGRAPH_IMAGE:=memgraph/memgraph:3.14.0}"
: "${FALKORDB_IMAGE:=falkordb/falkordb:latest}"
: "${NEO4J_IMAGE:=neo4j:5.26.32-enterprise}"
: "${NEO4J_HEAP:=16G}"
: "${NEO4J_PAGECACHE:=16G}"
: "${MEMGRAPH_PORT:=7687}"
: "${NEO4J_PORT:=7688}"
: "${FALKORDB_PORT:=6379}"
EXPORT_DIR="${REPO_ROOT}/data/ldbc-pathfinding/graphdb-export"

# Where the harness writes CSVs and where the archive lives
RESULTS_DIR="${REPO_ROOT}/data/ldbc-pathfinding/results"
ARCHIVE_DIR="${REPRO_DIR}/results"
LOG_DIR="${REPRO_DIR}/logs"
mkdir -p "${LOG_DIR}"

HARNESS="python3 ${REPO_ROOT}/scripts/pathfinding_benchmark.py"
# LadybugDB, the community fork of Kuzu (8 Dec): the same harness with DUCKPGQ_KUZU_FLAVOR=ladybug, where the system
# "kuzu" runs on the ladybug package (0.23.1) under database files of its own and writes rows labelled "ladybug".
# The package needs Python 3.11 or later and the other clients run on 3.9, so these steps run under a Python 3.11
# virtualenv that setup.sh creates (LADYBUG_VENV)
: "${LADYBUG_VENV:=${HOME}/sweep/ladybug-venv311-v023}"
LADYBUG_HARNESS="env DUCKPGQ_KUZU_FLAVOR=ladybug ${LADYBUG_VENV}/bin/python ${REPO_ROOT}/scripts/pathfinding_benchmark.py"
PLOT="python3 ${REPO_ROOT}/scripts/plot_sweep_results.py"

# step NAME CMD...: run CMD unless logs/NAME.done exists; log to logs/NAME.out
step() {
  local name="$1"; shift
  # STEP_LIST_ONLY=1 prints the planned step names instead of running them (progress views count them)
  if [ -n "${STEP_LIST_ONLY:-}" ]; then
    echo "${name}"
    return 0
  fi
  if [ -f "${LOG_DIR}/${name}.done" ]; then
    echo "[skip] ${name} (done)"
    return 0
  fi
  echo "[run ] ${name}: $*"
  local start; start=$(date +%s)
  if "$@" > "${LOG_DIR}/${name}.out" 2>&1; then
    echo "exit=0 seconds=$(( $(date +%s) - start ))" > "${LOG_DIR}/${name}.done"
    echo "[done] ${name} in $(( $(date +%s) - start )) s"
  else
    echo "[FAIL] ${name} (see ${LOG_DIR}/${name}.out)"
    return 1
  fi
}
