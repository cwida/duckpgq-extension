#include "duckpgq/core/operator/partitioned_csr_geometry.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckpgq/core/index/csr_index.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/parser/property_graph_table.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"

namespace duckdb {

static idx_t GetVisibleRowCount(ClientContext &context, DuckTableEntry &entry) {
	auto &storage = entry.GetStorage();
	auto &transaction = DuckTransaction::Get(context, storage.GetRowGroupCollection()->GetAttached());
	auto row_groups = storage.GetRowGroupCollection()->GetRowGroups();
	idx_t count = 0;
	for (idx_t row_group_idx = 0; row_group_idx < row_groups->GetSegmentCount(); row_group_idx++) {
		auto row_group = row_groups->GetSegmentByIndex(NumericCast<int64_t>(row_group_idx));
		D_ASSERT(row_group);
		count += row_group->GetNode().GetVisibleRowCount(transaction);
	}
	return count + transaction.GetLocalStorage().AddedRows(storage);
}

bool GetDirectedPathFindingStorageCounts(ClientContext &context, const PropertyGraphTable &edge_table,
                                         idx_t &vertex_count, idx_t &edge_count) {
	if (!edge_table.source_pg_table || !edge_table.destination_pg_table ||
	    !edge_table.source_pg_table->SameTableIdentity(*edge_table.destination_pg_table)) {
		return false;
	}
	auto vertex_entry = CSRIndex::FindTable(context, *edge_table.source_pg_table);
	auto edge_entry = CSRIndex::FindTable(context, edge_table);
	if (!vertex_entry || !edge_entry) {
		return false;
	}
	// A vertex row the transaction inserted has a row id from MAX_ROW_ID on until it is committed, outside any CSR
	// range. The SQL translation numbers vertices by row id as well, so it is no alternative.
	auto &vertex_storage = vertex_entry->GetStorage();
	auto &transaction = DuckTransaction::Get(context, vertex_storage.GetRowGroupCollection()->GetAttached());
	if (transaction.GetLocalStorage().AddedRows(vertex_storage) > 0) {
		throw NotImplementedException("Path finding over vertex table \"%s\" is not supported while it has rows "
		                              "inserted in the current transaction, unless the edge table has a CSR index: "
		                              "commit the rows first",
		                              vertex_entry->name.GetIdentifierName());
	}
	// Row IDs can contain gaps after deletes. The next row ID is the required CSR range.
	vertex_count = vertex_storage.GetNextRowId();
	// GetTotalRows includes committed delete slots. The operator sizes its edge arrays from the exact
	// transaction-visible edge count, which differs after DELETE and in older read snapshots.
	edge_count = GetVisibleRowCount(context, *edge_entry);
	return true;
}

idx_t GetPartitionedCSRRangeCount(idx_t vertex_count, idx_t partition_width) {
	return std::max<idx_t>(1, (vertex_count + 2 + partition_width - 1) / partition_width);
}

static idx_t GetBufferedPartitionedCSRRequiredPartitionCount(idx_t vertex_count, idx_t thread_count,
                                                             ClientContext &context) {
	// Thread-tuned geometry; larger vertex spans add ranges to keep uint16 destinations valid and tiny spans
	// naturally materialize fewer ranges.
	auto target_partition_count =
	    std::max<idx_t>(1, thread_count) * (1 + std::max<int32_t>(1, GetLightPartitionMultiplier(context)));
	auto partition_vertices = GetPathFindingPartitionVertices(context);
	if (partition_vertices > 0) {
		// Geometry from the vertex count rather than the thread count (the index freezes it at CREATE INDEX), with a
		// minimum so that a small graph keeps some parallelism in its build and its sweeps
		target_partition_count =
		    std::max<idx_t>(NumericCast<idx_t>(std::max<int32_t>(0, GetPathFindingMinimumPartitions(context))),
		                    GetPartitionedCSRRangeCount(vertex_count, NumericCast<idx_t>(partition_vertices)));
	}
	auto minimum_partition_count = GetPartitionedCSRRangeCount(vertex_count, UINT16_MAX);
	auto maximum_partition_count = RadixPartitioning::NumberOfPartitions(RadixPartitioning::MAX_RADIX_BITS);
	if (minimum_partition_count > maximum_partition_count) {
		throw OutOfRangeException(
		    "Radix-partitioned endpoint construction supports at most %llu vertices with uint16 destinations",
		    maximum_partition_count * UINT16_MAX);
	}
	return std::min(std::max(target_partition_count, minimum_partition_count), maximum_partition_count);
}

idx_t GetBufferedPartitionedCSRRadixBits(idx_t vertex_count, idx_t thread_count, ClientContext &context) {
	auto required_partition_count =
	    GetBufferedPartitionedCSRRequiredPartitionCount(vertex_count, thread_count, context);
	idx_t radix_bits = 0;
	idx_t partition_count = 1;
	while (partition_count < required_partition_count && radix_bits < RadixPartitioning::MAX_RADIX_BITS) {
		partition_count <<= 1;
		radix_bits++;
	}
	return radix_bits;
}

idx_t GetBufferedPartitionedCSRWidth(idx_t vertex_count, idx_t thread_count, ClientContext &context) {
	auto partition_count = GetBufferedPartitionedCSRRequiredPartitionCount(vertex_count, thread_count, context);
	return std::max<idx_t>(1, (vertex_count + 2 + partition_count - 1) / partition_count);
}

idx_t GetBufferedPartitionedCSRLogicalPartitionCount(idx_t vertex_count, idx_t thread_count, ClientContext &context) {
	return GetPartitionedCSRRangeCount(vertex_count,
	                                   GetBufferedPartitionedCSRWidth(vertex_count, thread_count, context));
}

} // namespace duckdb
