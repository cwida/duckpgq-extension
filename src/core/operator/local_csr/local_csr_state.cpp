#include "duckpgq/core/operator/local_csr/local_csr_state.hpp"

#include <duckpgq/core/operator/local_csr/local_csr_event.hpp>

#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

LocalCSRState::LocalCSRState(ClientContext &context_p, CSR *csr_p, idx_t num_threads_p)
    : context(context_p), num_threads(num_threads_p), statistics_chunks(STATISTICS_BUCKET_COUNT, 0),
      reverse_statistics_chunks(STATISTICS_BUCKET_COUNT, 0) {
	global_csr = csr_p;
	vsize = csr_p->vsize;
	edge_count = csr_p->e.size();
	partition_index = 0;
	build_forward_csr = true;
	build_reverse_csr = false;
	build_pull_csr = false;
}

LocalCSRState::LocalCSRState(ClientContext &context_p,
                             unsafe_vector<unsafe_vector<LocalCSRBuildPartition>> &&streaming_build_buffers_p,
                             idx_t vertex_count_p, idx_t edge_count_p, idx_t partition_width_p, idx_t num_threads_p)
    : global_csr(nullptr), vsize(vertex_count_p + 2), edge_count(edge_count_p),
      streaming_partition_width(partition_width_p), streaming_endpoint_input(true), context(context_p),
      num_threads(num_threads_p), statistics_chunks(STATISTICS_BUCKET_COUNT, 0),
      reverse_statistics_chunks(STATISTICS_BUCKET_COUNT, 0),
      forward_build_buffers(std::move(streaming_build_buffers_p)) {
	partition_index = 0;
	build_forward_csr = true;
	build_reverse_csr = false;
	build_pull_csr = false;
}

BufferManager &LocalCSRState::PartitionBuffers() const {
	// The database's manager: the one a ClientContext hands out is a wrapper owned by the connection
	return BufferManager::GetBufferManager(DatabaseInstance::GetDatabase(context));
}

void LocalCSRState::InitializeBuildBufferMemory() {
	build_buffer_memory.clear();
	for (idx_t worker = 0; worker < num_threads; worker++) {
		build_buffer_memory.emplace_back(context);
	}
}

void LocalCSRState::ClearBuildBufferMemory() {
	build_buffer_memory.clear();
}

} // namespace duckdb
