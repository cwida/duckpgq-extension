cmake_minimum_required(VERSION 3.5)

set(TARGET_NAME duckpgq)
set(CMAKE_CXX_STANDARD 17)

set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})
set(DUCKPGQ_GENERATED_INCLUDE_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
include_directories(src/include ${DUCKPGQ_GENERATED_INCLUDE_DIR})
add_subdirectory(src)

if(DUCKPGQ_LANE_LIMIT)
  add_compile_definitions(LANE_LIMIT=${DUCKPGQ_LANE_LIMIT})
endif()

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

# C++ API tests: paths that sqllogictest cannot reach, such as prepared
# statements and the text of a statement that does not bind. Not part of the
# default build; `make test_cpp` builds and runs them.
if(BUILD_UNITTESTS AND NOT WIN32)
  add_executable(
    duckpgq_cpp_test EXCLUDE_FROM_ALL test/cpp/test_prepared_property_graph.cpp
                                      test/cpp/test_graph_table_to_string.cpp)
  target_include_directories(
    duckpgq_cpp_test
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/duckdb/third_party/catch)
  target_compile_definitions(
    duckpgq_cpp_test
    PRIVATE
      DUCKPGQ_LOADABLE_EXTENSION="$<TARGET_FILE:${LOADABLE_EXTENSION_NAME}>"
      DUCKPGQ_TEST_SQL_DIRECTORY="${CMAKE_CURRENT_SOURCE_DIR}/test/sql")
  target_link_libraries(duckpgq_cpp_test duckdb)
  add_dependencies(duckpgq_cpp_test ${LOADABLE_EXTENSION_NAME})
endif()

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
