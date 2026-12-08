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
