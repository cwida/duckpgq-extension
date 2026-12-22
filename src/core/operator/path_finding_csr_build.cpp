#include "duckpgq/core/operator/physical_path_finding_operator.hpp"

#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/path_finding_csr_build.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/csr_build.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"

namespace duckdb {

void ConfigureLocalCSRStateForMode(LocalCSRState &local_csr_state, PathFindingOperatorMode mode) {
	if (mode == PathFindingOperatorMode::PUSH_PULL_ITERATIVE_LENGTH) {
		local_csr_state.build_pull_csr = true;
	}
}

//! Uses the CSR index snapshot when the query has one; otherwise the CSR is built for this query
bool TryLoadPartitionedCSR(PathFindingGlobalSinkState &gstate, LocalCSRState &local_csr_state, ClientContext &context) {
	if (gstate.index_snapshot) {
		local_csr_state.partition_csrs = gstate.index_snapshot->partitions;
		local_csr_state.partition_delta_csrs = gstate.index_snapshot->delta_partitions;
		local_csr_state.partition_suppressed = gstate.index_snapshot->suppressed;
		if (!gstate.index_snapshot->reverse_partitions.empty()) {
			// A stored reverse side (or the undirected index's alias of the forward side) with its own overlay
			local_csr_state.reverse_partition_csrs = gstate.index_snapshot->reverse_partitions;
			local_csr_state.reverse_partition_delta_csrs = gstate.index_snapshot->reverse_delta_partitions;
			local_csr_state.reverse_partition_suppressed = gstate.index_snapshot->reverse_suppressed;
		} else if (gstate.symmetric_edges) {
			local_csr_state.reverse_partition_csrs = local_csr_state.partition_csrs;
			local_csr_state.reverse_partition_delta_csrs = local_csr_state.partition_delta_csrs;
			local_csr_state.reverse_partition_suppressed = local_csr_state.partition_suppressed;
		}
		RecordStrategy(context, "csr", "index");
		return true;
	}
	RecordStrategy(context, "csr", "built");
	return false;
}

namespace {

struct EndpointBuildEntry {
	uint32_t src;
	uint16_t local_dst;
};

//! Endpoint with its edge-table row id, used when the query returns paths
struct EndpointBuildEntryWithRow {
	uint32_t src;
	uint16_t local_dst;
	row_t row;
};

static inline EndpointBuildEntry MakeEndpointEntry(uint32_t src, uint16_t local_dst, row_t, EndpointBuildEntry *) {
	return {src, local_dst};
}

static inline EndpointBuildEntryWithRow MakeEndpointEntry(uint32_t src, uint16_t local_dst, row_t row,
                                                          EndpointBuildEntryWithRow *) {
	return {src, local_dst, row};
}

static inline void StoreEntryRow(vector<row_t> &, idx_t, const EndpointBuildEntry &) {
}

static inline void StoreEntryRow(vector<row_t> &rows, idx_t position, const EndpointBuildEntryWithRow &entry) {
	rows[position] = entry.row;
}

//! Builds one destination-range partition from its radix-partitioned endpoints: one scan into an edge array,
//! a radix sort by source in cache, and the sparse rows emitted in one sweep. No per-vertex counter array.
//! With row tracking the entries carry the edge row ids and the partition keeps them per edge position.
template <class ENTRY>
static idx_t BuildCSRFromEndpointPartitionEntries(PathFindingGlobalSinkState &gstate, idx_t partition_idx,
                                                  InterruptChecker &interrupt) {
	auto &endpoint_partitions = gstate.endpoint_partition_data->GetPartitions();
	auto &endpoint_partition = endpoint_partitions[partition_idx];
	auto start_vertex = partition_idx * gstate.endpoint_partition_width;
	auto end_vertex = std::min(start_vertex + gstate.endpoint_partition_width, gstate.vertex_count + 2);
	bool with_rows = gstate.track_edge_rows;

	// What the build of this partition holds besides the partition: the edges and the scratch array of the sort,
	// and the rows collected by the sweep (a source and an offset each, at most one per edge and per vertex)
	auto partition_edges = endpoint_partition ? endpoint_partition->Count() : 0;
	DuckPGQMemoryReservation build_memory(gstate.context_);
	build_memory.Reserve(2 * partition_edges * sizeof(ENTRY) +
	                     std::min<idx_t>(partition_edges, gstate.vertex_count) * 2 * sizeof(uint32_t));
	DuckPGQMemoryReservation row_memory(gstate.context_);
	if (with_rows) {
		row_memory.Reserve(partition_edges * sizeof(row_t));
	}

	vector<ENTRY> edges;
	if (endpoint_partition) {
		edges.reserve(partition_edges);
		ColumnDataScanState scan;
		DataChunk input;
		endpoint_partition->InitializeScan(scan);
		endpoint_partition->InitializeScanChunk(scan, input);
		while (endpoint_partition->Scan(scan, input)) {
			interrupt.Step(input.size());
			// The packed endpoints and the row ids are written by the sink and are never NULL
			auto endpoints = input.data[0].Values<hash_t>();
			auto add_edge = [&](idx_t row_idx, row_t row) {
				auto endpoint = endpoints.GetValueUnsafe(row_idx);
				auto source = UnpackPartitionedEndpointSource(endpoint, gstate.endpoint_radix_bits);
				auto local_destination = endpoint & UINT16_MAX;
				if (static_cast<idx_t>(source) >= gstate.vertex_count ||
				    RadixPartitioning::ApplyMask(endpoint, gstate.endpoint_radix_bits) != partition_idx ||
				    local_destination >= gstate.endpoint_partition_width) {
					throw InternalException(
					    "Packed partitioned endpoint does not match its source or destination partition");
				}
				edges.push_back(MakeEndpointEntry(source, NumericCast<uint16_t>(local_destination), row,
				                                  static_cast<ENTRY *>(nullptr)));
			};
			if (with_rows) {
				auto edge_rows = input.data[1].Values<int64_t>();
				for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
					add_edge(row_idx, edge_rows.GetValueUnsafe(row_idx));
				}
			} else {
				for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
					add_edge(row_idx, 0);
				}
			}
		}
	}
	auto endpoint_count = edges.size();
	// The sort and the sweep that emits the rows pass over the edges again
	interrupt.Step(endpoint_count);

	vector<ENTRY> scratch;
	vector<idx_t> histogram;
	CSRRadixSortBySource(edges, scratch, histogram, CSRSourceBits(gstate.vertex_count));
	vector<row_t> rows(with_rows ? edges.size() : 0);
	auto partition = CSREmitSparsePartition(
	    start_vertex, end_vertex, gstate.vertex_count, edges,
	    [&](idx_t position, const ENTRY &entry) { StoreEntryRow(rows, position, entry); },
	    gstate.settings.row_bucket_rows,
	    &BufferManager::GetBufferManager(DatabaseInstance::GetDatabase(gstate.context_)));
	if (with_rows) {
		partition->owned_row_ids = std::move(rows);
		partition->row_ids = partition->owned_row_ids.data();
		partition->row_memory = std::move(row_memory);
	}
	gstate.endpoint_partition_csrs[partition_idx] = std::move(partition);
	endpoint_partition.reset();
	return endpoint_count;
}

} // namespace

idx_t BuildCSRFromEndpointPartition(PathFindingGlobalSinkState &gstate, idx_t partition_idx,
                                    InterruptChecker &interrupt) {
	if (gstate.track_edge_rows) {
		return BuildCSRFromEndpointPartitionEntries<EndpointBuildEntryWithRow>(gstate, partition_idx, interrupt);
	}
	return BuildCSRFromEndpointPartitionEntries<EndpointBuildEntry>(gstate, partition_idx, interrupt);
}
} // namespace duckdb
