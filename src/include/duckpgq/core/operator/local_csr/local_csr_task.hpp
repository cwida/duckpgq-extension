#pragma once

#include "duckpgq/common.hpp"
#include "local_csr_state.hpp"
#include "duckpgq/core/utils/interrupt_checker.hpp"

namespace duckdb {

//! The per-worker steps of the partitioned CSR build. The build kernel (local_csr_event.hpp) runs them phase by
//! phase; each method is one parallel phase or a serial step the kernel runs through worker 0. A parallel phase
//! reports the vertices and edges it passes over to the InterruptChecker of its task.
class LocalCSRWorker {
public:
	LocalCSRWorker(shared_ptr<LocalCSRState> state_p, idx_t worker_id_p);

	void PromoteStreamingEndpointBuffers(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs);
	void BufferForwardEdges(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs, InterruptChecker &interrupt);
	void MergeForwardBuffers(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs, InterruptChecker &interrupt);
	void BufferReverseEdges(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs, InterruptChecker &interrupt);
	void MergeReverseBuffers(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs, InterruptChecker &interrupt);
	//! The width, as a shift, of the vertex ranges that CreateStatistics counts edges in and that
	//! DeterminePartitions cuts partitions at: the smallest power of two with which STATISTICS_BUCKET_COUNT
	//! ranges cover `vertex_count`
	static idx_t StatisticsBucketShift(idx_t vertex_count);
	void CreateStatistics(bool reverse, vector<int64_t> &statistics_chunks, InterruptChecker &interrupt) const;
	//! Partitions of at most 65,535 vertices each, without a vertex array: the builds write sparse rows
	void DeterminePartitions(vector<int64_t> &statistics_chunks,
	                         unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs) const;
	void DeterminePullPartitions(unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs) const;
	void CountIncomingEdgesPerPullPartition(unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs,
	                                        InterruptChecker &interrupt);
	idx_t GetPartitionForVertex(idx_t vertex, unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs) const;
	idx_t GetPullPartitionForVertex(idx_t vertex, unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs) const;
	void CreatePullRunningSum(unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs,
	                          InterruptChecker &interrupt) const;
	void DistributePullEdges(unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs, InterruptChecker &interrupt);

	//! A buffered reverse edge is (source << shift) | destination within the partition, which fits 16 bits
	static constexpr idx_t REVERSE_EDGE_SOURCE_SHIFT = 16;

	shared_ptr<LocalCSRState> local_csr_state;
	idx_t worker_id;
};

} // namespace duckdb
