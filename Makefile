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
# itself, from the text it prints, or prepared. CI runs the same configs, on an existing release build.
VERIFICATION_CONFIGS = verify_statement_copy verify_statement_to_string verify_statement_prepare
.PHONY: test_configs
test_configs:
	@for config in $(VERIFICATION_CONFIGS); do \
		echo "== $$config"; \
		DUCKDB_TEST_CONFIG=duckdb/test/configs/$$config.json $(MAKE) test_release || exit 1; \
	done
