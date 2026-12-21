#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"

namespace duckdb {

struct LocalCSRBuildPartition {
	vector<uint32_t> source_vertices;
	vector<uint32_t> row_offsets;
	vector<uint16_t> destinations;

	//! Bytes an edge adds, and those of the row it starts (source and offset)
	static constexpr idx_t EDGE_BYTES = sizeof(uint16_t);
	static constexpr idx_t ROW_BYTES = 2 * sizeof(uint32_t);

	//! Whether the edge started a row
	bool Append(idx_t source, idx_t destination) {
		bool new_row = source_vertices.empty() || source_vertices.back() != source;
		if (new_row) {
			source_vertices.push_back(NumericCast<uint32_t>(source));
			row_offsets.push_back(NumericCast<uint32_t>(destinations.size()));
		}
		destinations.push_back(NumericCast<uint16_t>(destination));
		return new_row;
	}

	void Finalize() {
		if (!source_vertices.empty() && row_offsets.size() == source_vertices.size()) {
			row_offsets.push_back(NumericCast<uint32_t>(destinations.size()));
		}
	}
};

//! Memory: the partitions' arrays are buffers of the database's buffer manager (PartitionBuffers), so the CSR a query
//! builds counts against memory_limit like the partitions of a CSR index; the workers' edge buffers of the build are
//! counted per worker as they grow (build_buffer_memory), and the pull partitions count their own arrays.
class LocalCSRState {
public:
	LocalCSRState(ClientContext &context_p, CSR *csr, idx_t num_threads_p);
	LocalCSRState(ClientContext &context_p,
	              unsafe_vector<unsafe_vector<LocalCSRBuildPartition>> &&streaming_build_buffers_p,
	              idx_t vertex_count_p, idx_t edge_count_p, idx_t partition_width_p, idx_t num_threads_p);

	//! The buffer manager of the partitions this state builds
	BufferManager &PartitionBuffers() const;
	//! Per-worker reservations for the edge buffers of a build step; Clear drops them with the buffers
	void InitializeBuildBufferMemory();
	void ClearBuildBufferMemory();

public:
	CSR *global_csr;
	idx_t vsize;
	idx_t edge_count;
	idx_t streaming_partition_width = 0;
	bool streaming_endpoint_input = false;
	ClientContext &context;

	//! Workers of the build kernel (LocalCSRBuildKernel::Start caps it at one per thread)
	idx_t num_threads;

	//! The buckets of an edge histogram: a power of two, and twice BUCKET_COUNT so that the buckets of a
	//! power-of-two width that cover the vertices are never fewer than BUCKET_COUNT
	static constexpr idx_t STATISTICS_BUCKET_COUNT = idx_t(2) * BUCKET_COUNT;
	//! The edge histograms the workers of this build merge their counts into, under statistics_lock
	vector<int64_t> statistics_chunks;
	vector<int64_t> reverse_statistics_chunks;
	mutex statistics_lock;
	unsafe_vector<shared_ptr<LocalCSR>> partition_csrs;
	//! Index snapshot overlay aligned with partition_csrs, see BFSState
	unsafe_vector<shared_ptr<LocalCSR>> partition_delta_csrs;
	unsafe_vector<shared_ptr<vector<uint64_t>>> partition_suppressed;
	unsafe_vector<shared_ptr<LocalCSR>> reverse_partition_csrs;
	//! Index snapshot overlay of the reverse side, aligned with reverse_partition_csrs (empty without an index)
	unsafe_vector<shared_ptr<LocalCSR>> reverse_partition_delta_csrs;
	unsafe_vector<shared_ptr<vector<uint64_t>>> reverse_partition_suppressed;
	unsafe_vector<shared_ptr<PullCSR>> pull_partition_csrs;
	unsafe_vector<unsafe_vector<LocalCSRBuildPartition>> forward_build_buffers;
	//! The reverse build's edges per worker and partition, packed (LocalCSRWorker::BufferReverseEdges)
	unsafe_vector<unsafe_vector<vector<uint64_t>>> reverse_build_buffers;
	//! The bytes each worker appended to its buffers of the running build step
	vector<DuckPGQSteppedMemoryReservation> build_buffer_memory;
	std::atomic<idx_t> partition_index;
	bool build_forward_csr;
	bool build_reverse_csr;
	bool build_pull_csr;
};

} // namespace duckdb
