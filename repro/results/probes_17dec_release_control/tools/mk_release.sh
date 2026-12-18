#!/usr/bin/env bash
# 17 Dec 2026: checkout of eval-freeze-rc16 (acd2cee9) with the DuckDB submodule on v2.0.0 (d54cbbe3), built as the sweep was
set -u
LOG=~/sweep/rc15/release_build.log
exec > "${LOG}" 2>&1
cd ~ || exit 1
[ -d duckpgq-release ] || git clone -q ~/duckpgq-extension duckpgq-release
cd duckpgq-release || exit 1
git remote set-url origin https://github.com/cwida/duckpgq-extension
git fetch -q origin tag eval-freeze-rc16 && git checkout -q eval-freeze-rc16 || { echo CHECKOUT_FAILED; exit 1; }
git submodule update --init --reference ~/duckpgq-extension/duckdb duckdb || git submodule update --init duckdb
git submodule update --init extension-ci-tools
(cd duckdb && git fetch -q origin tag v2.0.0 && git checkout -q v2.0.0 && git describe --tags && git rev-parse HEAD)
echo d54cbbe3df17e8e5ce68312f483b4155836112aa > .github/duckdb-version
git log --oneline -1 | cut -c1-70
source ~/sweep_env.sh
GEN=ninja EXT_FLAGS="-DDUCKPGQ_LANE_LIMIT=256" CMAKE_BUILD_PARALLEL_LEVEL=32 make release > ~/sweep/rc15/release_make.log 2>&1
echo "make exit=$?"
./build/release/duckdb -no-agent -c "PRAGMA version;" 2>&1 | tail -4
./build/release/test/unittest "test/*" > ~/sweep/rc15/release_fulltests.out 2>&1
echo "tests exit=$?"; tail -n 2 ~/sweep/rc15/release_fulltests.out
sha256sum build/release/extension/duckpgq/duckpgq.duckdb_extension | cut -c1-16
echo RELEASE_BUILD_DONE
