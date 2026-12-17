#!/usr/bin/env bash
# Print the facts that go next to every result: hardware, OS, toolchain, container and client versions.
source "$(dirname "$0")/common.sh" 2>/dev/null
cd "${REPO_ROOT}" 2>/dev/null || true
echo "date:        $(date -u +%Y-%m-%dT%H:%MZ)"
# The metadata service answers only with a session token (IMDSv2); without one the field came out empty (8 Dec)
IMDS_TOKEN=$(curl -s -m 1 -X PUT -H "X-aws-ec2-metadata-token-ttl-seconds: 60" http://169.254.169.254/latest/api/token 2>/dev/null)
imds() { curl -s -m 1 -H "X-aws-ec2-metadata-token: ${IMDS_TOKEN}" "http://169.254.169.254/latest/meta-data/$1" 2>/dev/null; }
INSTANCE_TYPE=$(imds instance-type)
echo "instance:    ${INSTANCE_TYPE:-not EC2}  $(imds placement/availability-zone)"
# Volume type, provisioned IOPS and throughput are not visible from inside the instance: the EC2 API (the role may
# lack ec2:DescribeVolumes), or DUCKPGQ_VOLUME_NOTE with the values from the console
VOLUME=$(aws ec2 describe-volumes --filters "Name=attachment.instance-id,Values=$(imds instance-id)" --query 'Volumes[].[VolumeType,Size,Iops,Throughput]' --output text 2>/dev/null | awk '{printf "%s %s GiB, %s IOPS, %s MiB/s provisioned; ", $1, $2, $3, $4}')
echo "volume:      ${VOLUME:-${DUCKPGQ_VOLUME_NOTE:-unknown (set DUCKPGQ_VOLUME_NOTE)}}"
echo "cpu:         $(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2}')  cores=$(nproc)"
echo "memory:      $(free -g | awk '/Mem:/{print $2}') GiB"
echo "disk:        $(df -h / | awk 'NR==2{print $2" "$1}')  $(lsblk -d -o NAME,MODEL,SIZE 2>/dev/null | sed -n 2p)"
echo "kernel:      $(uname -r)  $(. /etc/os-release && echo "$PRETTY_NAME")"
echo "toolchain:   gcc $(gcc -dumpfullversion 2>/dev/null) cmake $(cmake --version | head -1 | awk '{print $3}') ninja $(ninja --version 2>/dev/null) python $(python3 --version | awk '{print $2}')"
echo "docker:      $(docker --version | awk '{print $3}' | tr -d ,)"
echo "duckpgq:     $(git rev-parse --short HEAD) ($(git rev-parse --abbrev-ref HEAD))  duckdb submodule $(git -C duckdb rev-parse --short HEAD 2>/dev/null)"
echo "generator:   $(git -C "${DUCKPGQ_GENERATOR_ROOT}" rev-parse --short HEAD 2>/dev/null) at ${DUCKPGQ_GENERATOR_ROOT}"
echo "python pkgs: $(python3 -m pip list 2>/dev/null | grep -iE '^(kuzu|neo4j|falkordb|matplotlib) ' | awk '{printf "%s %s  ", $1, $2}')"
for c in pf-memgraph pf-falkordb pf-neo4j; do
  echo "container:   $c $(docker inspect "$c" --format '{{.Config.Image}} {{.Image}}' 2>/dev/null | cut -c1-60)"
done
echo "memgraph:    $(docker exec pf-memgraph /usr/lib/memgraph/memgraph --version 2>/dev/null | head -1)"
echo "falkordb:    module version $(docker exec pf-falkordb redis-cli MODULE LIST 2>/dev/null | sed -n 4p) (4.2.2 = 42202)"
# GDS answers only once the database accepts queries: wait for it instead of printing an empty field (8 Dec)
GDS_VERSION=""
for attempt in 1 2 3 4 5 6; do
  GDS_VERSION=$(docker exec pf-neo4j cypher-shell --format plain 'RETURN gds.version()' 2>/dev/null | tail -1 | tr -d '"')
  [ -n "${GDS_VERSION}" ] && break
  sleep 10
done
echo "neo4j:       $(docker exec pf-neo4j neo4j --version 2>/dev/null) enterprise, GDS ${GDS_VERSION:-not answering}, heap ${NEO4J_HEAP}, page cache ${NEO4J_PAGECACHE}"
echo "ladybug:     $("${LADYBUG_VENV}/bin/python" -m pip list 2>/dev/null | awk 'tolower($1)=="ladybug" || tolower($1)=="real-ladybug"{print $1, $2}') (${LADYBUG_VENV})"
: "${UMBRA_SQL:=${HOME}/navindex/artifact/umbra/bin/sql}"
echo "umbra:       $("${UMBRA_SQL}" --version 2>/dev/null | head -1)"
echo "shell:       $("${REPO_ROOT}/build/release/duckdb" -no-agent -csv -noheader -c "SELECT library_version || ', source ' || source_id || ', ' || codename FROM pragma_version();" 2>/dev/null | tail -1)  platform $("${REPO_ROOT}/build/release/duckdb" -no-agent -csv -noheader -c "SELECT platform FROM pragma_platform();" 2>/dev/null | tail -1)"
# Compiler flags of the release build as ninja runs them: one DuckDB object and one object of the extension
NINJA="${REPO_ROOT}/build/release/build.ninja"
echo "flags duckdb:    $(grep -m1 -A12 'build src/CMakeFiles/duckdb_static.dir\|ub_duckdb_main.cpp.o:' "${NINJA}" 2>/dev/null | awk '/ FLAGS = /{sub(/^ *FLAGS = /, ""); print; exit}')"
echo "flags extension: $(grep -m1 -A12 'duckpgq.*csr_index.cpp.o:' "${NINJA}" 2>/dev/null | awk '/ FLAGS = /{sub(/^ *FLAGS = /, ""); print; exit}')"
echo "graphs as loaded (vertices, edges):"
for db in "${REPO_ROOT}"/data/ldbc-pathfinding/db/ldbc_sf*.duckdb "${REPO_ROOT}"/data/ldbc-pathfinding/graphalytics/db/*.duckdb; do
  [ -f "${db}" ] || continue
  echo "  $(basename "${db}" .duckdb)  $("${REPO_ROOT}/build/release/duckdb" -readonly -no-agent -csv -noheader "${db}" -c 'SELECT (SELECT count(*) FROM person) || chr(32) || (SELECT count(*) FROM person_knows_person);' 2>/dev/null | tail -1)"
done
echo "duckpgq operator option defaults (the measured configuration):"
"${REPO_ROOT}/build/release/duckdb" -unsigned -no-agent -csv -c "LOAD '${REPO_ROOT}/build/release/extension/duckpgq/duckpgq.duckdb_extension'; SELECT name, value FROM duckdb_settings() WHERE name LIKE 'experimental_path_finding%' OR name LIKE 'duckpgq%' ORDER BY name;" 2>/dev/null | tail -n +2 | sed 's/^/  /'
