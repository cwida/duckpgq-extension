//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/operator/partitioned_csr_geometry.hpp
//
// Geometry of the partitioned CSR the path-finding operator builds on the fly and the CSR index freezes at CREATE
// INDEX: the vertex and edge counts of an edge table, and the partition width / count /
// radix bits for a vertex count and thread count.
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"

namespace duckdb {

class PropertyGraphTable;

//! The CSR range (next row id of the vertex table) and the transaction-visible edge count; false when the edge
//! table's endpoints are not one DuckDB table. Throws when the vertex table has rows of the current transaction,
//! whose row ids are outside that range
bool GetDirectedPathFindingStorageCounts(ClientContext &context, const PropertyGraphTable &edge_table,
                                         idx_t &vertex_count, idx_t &edge_count);

//! Destination ranges of [partition_width] vertices that cover the vertices of a CSR and its two padding vertices
idx_t GetPartitionedCSRRangeCount(idx_t vertex_count, idx_t partition_width);

idx_t GetBufferedPartitionedCSRWidth(idx_t vertex_count, idx_t thread_count, ClientContext &context);

idx_t GetBufferedPartitionedCSRLogicalPartitionCount(idx_t vertex_count, idx_t thread_count, ClientContext &context);

idx_t GetBufferedPartitionedCSRRadixBits(idx_t vertex_count, idx_t thread_count, ClientContext &context);

} // namespace duckdb
