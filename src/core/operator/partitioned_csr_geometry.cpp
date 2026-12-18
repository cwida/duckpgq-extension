#include "duckpgq/core/operator/partitioned_csr_geometry.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckpgq/core/index/csr_index.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/parser/property_graph_table.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"

#include <sstream>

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

static string PathFindingEndpointJoin(const string &edge_alias, const PropertyGraphTable &vertex_table,
                                      const string &vertex_alias, const vector<Identifier> &foreign_keys,
                                      const vector<Identifier> &primary_keys) {
	if (foreign_keys.size() != primary_keys.size()) {
		throw BinderException("Vertex columns and edge columns size mismatch");
	}
	std::ostringstream result;
	result << DuckPGQSQL::TableRef(vertex_table, vertex_alias) << " ON ";
	for (idx_t key_idx = 0; key_idx < foreign_keys.size(); key_idx++) {
		if (key_idx > 0) {
			result << " AND ";
		}
		result << DuckPGQSQL::Column(foreign_keys[key_idx], edge_alias) << " = "
		       << DuckPGQSQL::Column(primary_keys[key_idx], vertex_alias);
	}
	return result.str();
}

string GetDirectedPathFindingEndpointsSQL(const PropertyGraphTable &edge_table, bool with_edge_ids) {
	const string edge_alias = "__duckpgq_edge";
	const string source_alias = "__duckpgq_source";
	const string destination_alias = "__duckpgq_destination";
	std::ostringstream query;
	query << "SELECT CAST(" << DuckPGQSQL::Column(string("rowid"), source_alias)
	      << " AS BIGINT) AS pathfinding_edge_src, CAST(" << DuckPGQSQL::Column(string("rowid"), destination_alias)
	      << " AS BIGINT) AS pathfinding_edge_dst";
	if (with_edge_ids) {
		query << ", CAST(" << DuckPGQSQL::Column(string("rowid"), edge_alias) << " AS BIGINT) AS pathfinding_edge_id";
	}
	query << " FROM " << DuckPGQSQL::TableRef(edge_table, edge_alias) << " INNER JOIN "
	      << PathFindingEndpointJoin(edge_alias, *edge_table.source_pg_table, source_alias, edge_table.source_fk,
	                                 edge_table.source_pk)
	      << " INNER JOIN "
	      << PathFindingEndpointJoin(edge_alias, *edge_table.destination_pg_table, destination_alias,
	                                 edge_table.destination_fk, edge_table.destination_pk);
	return query.str();
}

static idx_t GetBufferedPartitionedCSRRequiredPartitionCount(idx_t vertex_count, idx_t thread_count,
                                                             ClientContext &context) {
	// Thread-tuned geometry; larger vertex spans add ranges to keep uint16 destinations valid and tiny spans
	// naturally materialize fewer ranges.
	auto target_partition_count =
	    std::max<idx_t>(1, thread_count) * (1 + std::max<int32_t>(1, GetLightPartitionMultiplier(context)));
	auto partition_vertices = GetPathFindingPartitionVertices(context);
	if (partition_vertices > 0) {
		// Geometry from the vertex count rather than the thread count (the index freezes it at CREATE INDEX); at
		// least eight partitions so small graphs keep some build and sweep parallelism (SF10: 8 instead of 2)
		target_partition_count = std::max<idx_t>(8, (vertex_count + 2 + NumericCast<idx_t>(partition_vertices) - 1) /
		                                                NumericCast<idx_t>(partition_vertices));
	}
	auto minimum_partition_count = std::max<idx_t>(1, (vertex_count + 2 + UINT16_MAX - 1) / UINT16_MAX);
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
	auto partition_width = GetBufferedPartitionedCSRWidth(vertex_count, thread_count, context);
	return std::max<idx_t>(1, (vertex_count + 2 + partition_width - 1) / partition_width);
}

} // namespace duckdb
