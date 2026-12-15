set(EXTENSION_SOURCES
    ${EXTENSION_SOURCES}
    ${CMAKE_CURRENT_SOURCE_DIR}/compressed_sparse_row.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/duckpgq_sql.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/duckpgq_bitmap.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/duckpgq_utils.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/weighted_csr.cpp
    PARENT_SCOPE)
