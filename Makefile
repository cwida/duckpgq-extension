PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=duckpgq
EXT_CONFIG=${PROJ_DIR}extension_config.cmake
EXT_FLAGS+=-DCMAKE_CXX_STANDARD=17

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile

# C++ API tests (test/cpp), on an existing release build
.PHONY: test_cpp
test_cpp:
	cmake --build build/release --config Release --target duckpgq_cpp_test
	./build/release/extension/duckpgq/duckpgq_cpp_test

# The SQL tests under DuckDB's statement verification (duckdb/test/configs): every statement runs from a copy of
# itself, from the text it prints, prepared, or serialized and read back. DuckDB's test runner runs each config it
# is given in turn. The paths are absolute because the runner is started from this directory or from duckdb/,
# depending on the version of extension-ci-tools.
VERIFICATION_CONFIGS = verify_statement_copy verify_statement_to_string verify_statement_prepare \
	verify_statement_serialization
VERIFICATION_FLAGS = $(foreach config,$(VERIFICATION_CONFIGS),\
	--test-config "$(PROJ_DIR)duckdb/test/configs/$(config).json")

# CI builds once per platform and its test step calls `make test_release` once. With DUCKPGQ_TEST_CONFIGS=1 in the
# environment (the `test_config` input of the distribution workflow) that call tests the build as it is and under
# each config. Windows keeps the tests as they are: the configs have not been tried there.
TEST_PATTERNS := $(T)
ifeq ($(DUCKPGQ_TEST_CONFIGS),1)
ifneq ($(OS),Windows_NT)
ifeq ($(wildcard $(PROJ_DIR)duckdb/scripts/ci/run_tests.py),)
$(error DUCKPGQ_TEST_CONFIGS needs duckdb/scripts/ci/run_tests.py, which runs several configs in one call)
endif
override T := --test-config "$(PROJ_DIR)test/configs/plain.json" $(VERIFICATION_FLAGS) $(TEST_PATTERNS)
endif
endif

# The configs alone, on an existing release build
.PHONY: test_configs
test_configs:
	$(MAKE) test_release DUCKPGQ_TEST_CONFIGS= T='$(VERIFICATION_FLAGS) $(TEST_PATTERNS)'
