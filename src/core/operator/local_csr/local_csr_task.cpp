#include "duckpgq/core/operator/local_csr/local_csr_task.hpp"
#include "duckdb/common/bit_utils.hpp"

#include <algorithm>
#include <duckdb/parallel/event.hpp>
#include <duckpgq/core/operator/local_csr/local_csr_state.hpp>
#include <duckpgq/core/operator/physical_path_finding_operator.hpp>
#include <duckpgq/core/option/duckpgq_option.hpp>

namespace duckdb {

LocalCSRWorker::LocalCSRWorker(shared_ptr<LocalCSRState> state_p, idx_t worker_id_p)
    : local_csr_state(std::move(state_p)), worker_id(worker_id_p) {
}

void LocalCSRWorker::PromoteStreamingEndpointBuffers(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs) {
	idx_t partition_count = 0;
	for (const auto &run : local_csr_state->forward_build_buffers) {
		partition_count = std::max<idx_t>(partition_count, run.size());
	}
	partition_csrs.reserve(partition_count);
	for (idx_t partition_idx = 0; partition_idx < partition_count; partition_idx++) {
		auto start_vertex = partition_idx * local_csr_state->streaming_partition_width;
		auto end_vertex = std::min(start_vertex + local_csr_state->streaming_partition_width, local_csr_state->vsize);
		auto target = make_shared_ptr<LocalCSR>(start_vertex, end_vertex, local_csr_state->vsize, false,
		                                        &local_csr_state->PartitionBuffers());
		target->initialized_e = true;
		target->sparse_rows_initialized = true;
		partition_csrs.push_back(std::move(target));
	}

	for (auto &run : local_csr_state->forward_build_buffers) {
		for (idx_t partition_idx = 0; partition_idx < run.size(); partition_idx++) {
			auto &buffer = run[partition_idx];
			if (buffer.destinations.empty()) {
				continue;
			}
			LocalCSRSegment segment;
			segment.source_vertices = std::move(buffer.source_vertices);
			segment.row_offsets = std::move(buffer.row_offsets);
			segment.edges = std::move(buffer.destinations);
			partition_csrs[partition_idx]->segments.push_back(std::move(segment));
		}
	}
}

void LocalCSRWorker::BufferForwardEdges(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs,
                                        InterruptChecker &interrupt) {
	auto &global_csr = *local_csr_state->global_csr;
	auto &worker_buffers = local_csr_state->forward_build_buffers[worker_id];
	auto &buffer_memory = local_csr_state->build_buffer_memory[worker_id];
	const idx_t vertex_count = global_csr.vsize - 2;
	const idx_t vertices_per_worker = (vertex_count + local_csr_state->num_threads - 1) / local_csr_state->num_threads;
	const idx_t src_start = worker_id * vertices_per_worker;
	const idx_t src_end = std::min(src_start + vertices_per_worker, vertex_count);

	for (idx_t src = src_start; src < src_end; src++) {
		const idx_t edge_start = global_csr.v[src];
		const idx_t edge_end = global_csr.v[src + 1];
		interrupt.Step(edge_end - edge_start + 1);
		idx_t rows = 0;
		for (idx_t edge_idx = edge_start; edge_idx < edge_end; edge_idx++) {
			const idx_t dst = global_csr.e[edge_idx];
			const idx_t partition_idx = GetPartitionForVertex(dst, partition_csrs);
			auto &partition = *partition_csrs[partition_idx];
			rows += worker_buffers[partition_idx].Append(src, dst - partition.start_vertex);
		}
		// Per source vertex, not per edge
		buffer_memory.Add((edge_end - edge_start) * LocalCSRBuildPartition::EDGE_BYTES +
		                  rows * LocalCSRBuildPartition::ROW_BYTES);
	}
}

void LocalCSRWorker::MergeForwardBuffers(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs,
                                         InterruptChecker &interrupt) {
	while (true) {
		const idx_t partition_idx = local_csr_state->partition_index.fetch_add(1);
		if (partition_idx >= partition_csrs.size()) {
			break;
		}

		auto &target = *partition_csrs[partition_idx];
		idx_t source_count = 0;
		idx_t edge_count = 0;
		for (auto &worker_buffers : local_csr_state->forward_build_buffers) {
			auto &source = worker_buffers[partition_idx];
			source_count += source.source_vertices.size();
			edge_count += source.destinations.size();
		}
		interrupt.Step(source_count + edge_count + 1);

		target.source_vertices.reserve(source_count);
		target.row_offsets.reserve(source_count + 1);
		target.e.reserve(edge_count);
		for (auto &worker_buffers : local_csr_state->forward_build_buffers) {
			auto &source = worker_buffers[partition_idx];
			const auto edge_base = target.e.size();
			target.source_vertices.insert(target.source_vertices.end(), source.source_vertices.begin(),
			                              source.source_vertices.end());
			for (auto offset : source.row_offsets) {
				target.row_offsets.push_back(NumericCast<uint32_t>(edge_base + offset));
			}
			target.e.insert(target.e.end(), source.destinations.begin(), source.destinations.end());
		}
		target.row_offsets.push_back(NumericCast<uint32_t>(target.e.size()));
		// A row holds its destinations in the order of the global CSR, which is the order the edges were inserted
		// in. The lane kernel splits a partition between tasks by destination range and finds a task's part of a
		// row by binary search (RowSubRange), so every row is sorted by destination, as on the other routes.
		for (idx_t row = 0; row + 1 < target.row_offsets.size(); row++) {
			std::sort(target.e.data() + target.row_offsets[row], target.e.data() + target.row_offsets[row + 1]);
		}
		target.initialized_e = true;
		target.sparse_rows_initialized = true;
	}
}

//! The reverse orientation: an edge (src, dst) of the global CSR is the edge dst -> src, and the partitions are
//! ranges of src. Each worker lists the edges of its range of src per partition, packed so that their order is
//! (source of the reverse edge, destination within the partition).
void LocalCSRWorker::BufferReverseEdges(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs,
                                        InterruptChecker &interrupt) {
	auto &global_csr = *local_csr_state->global_csr;
	auto &worker_buffers = local_csr_state->reverse_build_buffers[worker_id];
	const idx_t vertex_count = global_csr.vsize - 2;
	const idx_t vertices_per_worker = (vertex_count + local_csr_state->num_threads - 1) / local_csr_state->num_threads;
	const idx_t src_start = worker_id * vertices_per_worker;
	const idx_t src_end = std::min(src_start + vertices_per_worker, vertex_count);

	for (idx_t src = src_start; src < src_end; src++) {
		const idx_t edge_start = global_csr.v[src];
		const idx_t edge_end = global_csr.v[src + 1];
		interrupt.Step(edge_end - edge_start + 1);
		if (edge_start == edge_end) {
			continue;
		}
		const idx_t partition_idx = GetPartitionForVertex(src, partition_csrs);
		const uint64_t local_destination = src - partition_csrs[partition_idx]->start_vertex;
		auto &buffer = worker_buffers[partition_idx];
		local_csr_state->build_buffer_memory[worker_id].Add((edge_end - edge_start) * sizeof(uint64_t));
		for (idx_t edge_idx = edge_start; edge_idx < edge_end; edge_idx++) {
			const uint64_t reverse_source = global_csr.e[edge_idx];
			buffer.push_back((reverse_source << REVERSE_EDGE_SOURCE_SHIFT) | local_destination);
		}
	}
}

//! Sorts the reverse edges of a partition and writes them as sparse rows: memory in the order of the edges, where
//! an offset array over all vertices per partition grew with the square of the vertex count (partitions hold at
//! most 65,535 vertices, so there are at least vertices / 65,535 of them)
void LocalCSRWorker::MergeReverseBuffers(unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs,
                                         InterruptChecker &interrupt) {
	static constexpr uint64_t LOCAL_DESTINATION_MASK = (uint64_t(1) << REVERSE_EDGE_SOURCE_SHIFT) - 1;
	// The edges of the partition being sorted, a copy of the workers' buffers of it: the largest so far
	DuckPGQMemoryReservation sort_memory(local_csr_state->context);
	while (true) {
		const idx_t partition_idx = local_csr_state->partition_index.fetch_add(1);
		if (partition_idx >= partition_csrs.size()) {
			break;
		}
		vector<uint64_t> edges;
		idx_t edge_count = 0;
		for (auto &worker_buffers : local_csr_state->reverse_build_buffers) {
			edge_count += worker_buffers[partition_idx].size();
		}
		interrupt.Step(edge_count + 1);
		if (edge_count * sizeof(uint64_t) > sort_memory.Size()) {
			sort_memory.Resize(edge_count * sizeof(uint64_t));
		}
		edges.reserve(edge_count);
		for (auto &worker_buffers : local_csr_state->reverse_build_buffers) {
			auto &buffer = worker_buffers[partition_idx];
			edges.insert(edges.end(), buffer.begin(), buffer.end());
			vector<uint64_t>().swap(buffer);
		}
		std::sort(edges.begin(), edges.end());

		auto &target = *partition_csrs[partition_idx];
		target.e.reserve(edges.size());
		for (auto edge : edges) {
			auto source = NumericCast<uint32_t>(edge >> REVERSE_EDGE_SOURCE_SHIFT);
			if (target.source_vertices.empty() || target.source_vertices.back() != source) {
				target.source_vertices.push_back(source);
				target.row_offsets.push_back(NumericCast<uint32_t>(target.e.size()));
			}
			target.e.push_back(static_cast<uint16_t>(edge & LOCAL_DESTINATION_MASK));
		}
		target.row_offsets.push_back(NumericCast<uint32_t>(target.e.size()));
		target.initialized_e = true;
		target.sparse_rows_initialized = true;
		target.BuildRowBuckets(local_csr_state->vsize);
	}
}

void LocalCSRWorker::DistributePullEdges(unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs,
                                         InterruptChecker &interrupt) {
	auto &v = local_csr_state->global_csr->v;
	auto &e = local_csr_state->global_csr->e;
	idx_t total_vertices = local_csr_state->global_csr->vsize - 1;

	idx_t vertices_per_worker = (total_vertices + local_csr_state->num_threads - 1) / local_csr_state->num_threads;
	idx_t src_start = worker_id * vertices_per_worker;
	idx_t src_end = std::min(src_start + vertices_per_worker, total_vertices);

	for (idx_t src = src_start; src < src_end; src++) {
		interrupt.Step(NumericCast<idx_t>(v[src + 1] - v[src]) + 1);
		for (idx_t i = v[src]; i < v[src + 1]; i++) {
			idx_t dst = e[i];
			idx_t p = GetPullPartitionForVertex(dst, pull_partition_csrs);
			auto &pull_csr = *pull_partition_csrs[p];
			idx_t local_dst = dst - pull_csr.start_vertex;
			auto &offset = pull_csr.offsets[local_dst + 1];
			idx_t pos = offset.fetch_add(1);
			pull_csr.predecessors[pos] = static_cast<uint32_t>(src);
		}
	}
}

void LocalCSRWorker::CreatePullRunningSum(unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs,
                                          InterruptChecker &interrupt) const {
	while (true) {
		idx_t partition_idx = local_csr_state->partition_index.fetch_add(1);
		if (partition_idx >= pull_partition_csrs.size()) {
			break;
		}

		auto &pull_csr = *pull_partition_csrs[partition_idx];
		interrupt.Step(pull_csr.offsets_size);
		uint64_t sum = 0;
		for (idx_t offset_idx = 0; offset_idx < pull_csr.offsets_size; offset_idx++) {
			auto current = pull_csr.offsets[offset_idx].load(std::memory_order_relaxed);
			pull_csr.offsets[offset_idx].store(static_cast<uint32_t>(sum), std::memory_order_relaxed);
			sum += current;
		}
		// The count of vertex v sits at offsets[v + 1] and the array has one slot per vertex plus one, so after the
		// exclusive sum the last slot lacks the last vertex's count: the total is only known here (the
		// last slot would size the predecessors too small by that count)
		pull_csr.ReservePredecessors(sum);
	}
}

idx_t LocalCSRWorker::GetPartitionForVertex(idx_t vertex, unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs) const {
	idx_t left = 0;
	idx_t right = partition_csrs.size();
	while (left < right) {
		const idx_t mid = left + (right - left) / 2;
		auto &csr = *partition_csrs[mid];
		if (vertex < csr.start_vertex) {
			right = mid;
		} else if (vertex >= csr.end_vertex) {
			left = mid + 1;
		} else {
			return mid;
		}
	}
	throw OutOfRangeException("Vertex %llu not found in any partition", vertex);
}

idx_t LocalCSRWorker::GetPullPartitionForVertex(idx_t vertex,
                                                unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs) const {
	idx_t left = 0;
	idx_t right = pull_partition_csrs.size();
	while (left < right) {
		idx_t mid = left + (right - left) / 2;
		auto &pull_csr = *pull_partition_csrs[mid];
		if (vertex < pull_csr.start_vertex) {
			right = mid;
		} else if (vertex >= pull_csr.end_vertex) {
			left = mid + 1;
		} else {
			return mid;
		}
	}
	throw OutOfRangeException("Vertex %llu not found in any pull partition", vertex);
}

void LocalCSRWorker::CountIncomingEdgesPerPullPartition(unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs,
                                                        InterruptChecker &interrupt) {
	auto &v = local_csr_state->global_csr->v;
	auto &e = local_csr_state->global_csr->e;
	idx_t total_edges = e.size();

	idx_t edges_per_worker = (total_edges + local_csr_state->num_threads - 1) / local_csr_state->num_threads;
	idx_t start_edge = worker_id * edges_per_worker;
	idx_t end_edge = std::min(start_edge + edges_per_worker, total_edges);

	// The sources with edges in this worker's range: the offsets ascend, so the first one is found by binary search
	// and the walk ends with the range
	const idx_t source_count = local_csr_state->global_csr->vsize - 1;
	idx_t first_source = 0;
	idx_t last_source = source_count;
	while (first_source < last_source) {
		const idx_t mid = first_source + (last_source - first_source) / 2;
		if (static_cast<idx_t>(v[mid + 1]) <= start_edge) {
			first_source = mid + 1;
		} else {
			last_source = mid;
		}
	}
	for (idx_t src = first_source; src < source_count; src++) {
		idx_t start = v[src];
		idx_t end = v[src + 1];
		interrupt.Step();
		if (start >= end_edge) {
			break;
		}

		idx_t local_start = std::max(start, start_edge);
		idx_t local_end = std::min(end, end_edge);
		interrupt.Step(local_end - local_start);
		for (idx_t i = local_start; i < local_end; i++) {
			idx_t dst = e[i];
			idx_t p = GetPullPartitionForVertex(dst, pull_partition_csrs);
			auto &pull_csr = *pull_partition_csrs[p];
			pull_csr.offsets[dst - pull_csr.start_vertex + 1]++;
		}
	}
}

idx_t LocalCSRWorker::StatisticsBucketShift(idx_t vertex_count) {
	idx_t bucket_shift = 0;
	while ((LocalCSRState::STATISTICS_BUCKET_COUNT << bucket_shift) < vertex_count) {
		bucket_shift++;
	}
	return bucket_shift;
}

void LocalCSRWorker::DeterminePartitions(vector<int64_t> &statistics_chunks,
                                         unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs) const {
	const idx_t max_vertex = local_csr_state->vsize;

	// The edges per bucket of vertices
	const auto &edge_histogram = statistics_chunks;
	D_ASSERT(edge_histogram.size() == LocalCSRState::STATISTICS_BUCKET_COUNT);

	// Total edge count
	idx_t total_edges = 0;
	for (auto count : edge_histogram) {
		total_edges += count;
	}

	// Split into heavy and light partitions
	idx_t heavy_partition_count = local_csr_state->num_threads;
	idx_t light_partition_count = local_csr_state->num_threads * GetLightPartitionMultiplier(local_csr_state->context);

	idx_t heavy_edge_budget =
	    static_cast<idx_t>(static_cast<double>(total_edges) * GetHeavyPartitionFraction(local_csr_state->context));
	idx_t light_edge_budget = total_edges - heavy_edge_budget;

	idx_t heavy_target_per_partition = heavy_edge_budget / heavy_partition_count;
	idx_t light_target_per_partition = light_edge_budget / light_partition_count;

	idx_t current_chunk = 0;
	// A chunk is a bucket of the histogram: the same width, so a partition holds the edges that were counted for it
	const idx_t bucket_shift = StatisticsBucketShift(max_vertex);

	partition_csrs.clear();
	auto &buffers = local_csr_state->PartitionBuffers();

	auto create_partition = [&](idx_t start_chunk, idx_t end_chunk) {
		// The last buckets reach past the vertices when the vertex count is not a multiple of the bucket width
		idx_t start_vertex = MinValue<idx_t>(start_chunk << bucket_shift, max_vertex);
		idx_t end_vertex = MinValue<idx_t>(end_chunk << bucket_shift, max_vertex);

		if (start_vertex >= end_vertex) {
			return;
		}
		// A partition holds at most UINT16_MAX vertices; a wider range is cut into equal pieces, since buckets of a
		// power-of-two width add up to 65,536 vertices and would leave a piece of one vertex behind
		const idx_t range = end_vertex - start_vertex;
		const idx_t pieces = (range + UINT16_MAX - 1) / UINT16_MAX;
		const idx_t piece_size = (range + pieces - 1) / pieces;
		for (idx_t piece_start = start_vertex; piece_start < end_vertex; piece_start += piece_size) {
			auto piece_end = MinValue<idx_t>(piece_start + piece_size, end_vertex);
			partition_csrs.push_back(make_shared_ptr<LocalCSR>(piece_start, piece_end, max_vertex, false, &buffers));
		}
	};

	// Create heavy partitions
	for (idx_t i = 0; i < heavy_partition_count && current_chunk < LocalCSRState::STATISTICS_BUCKET_COUNT; i++) {
		idx_t edge_sum = 0;
		idx_t start_chunk = current_chunk;

		while (current_chunk < LocalCSRState::STATISTICS_BUCKET_COUNT && edge_sum < heavy_target_per_partition) {
			edge_sum += edge_histogram[current_chunk];
			current_chunk++;
		}

		create_partition(start_chunk, current_chunk);
	}

	// Create light partitions
	for (idx_t i = 0; i < light_partition_count && current_chunk < LocalCSRState::STATISTICS_BUCKET_COUNT; i++) {
		idx_t edge_sum = 0;
		idx_t start_chunk = current_chunk;

		while (current_chunk < LocalCSRState::STATISTICS_BUCKET_COUNT && edge_sum < light_target_per_partition) {
			edge_sum += edge_histogram[current_chunk];
			current_chunk++;
		}

		create_partition(start_chunk, current_chunk);
	}

	// If there are leftover chunks (in case of rounding), wrap them up
	if (current_chunk < LocalCSRState::STATISTICS_BUCKET_COUNT) {
		create_partition(current_chunk, LocalCSRState::STATISTICS_BUCKET_COUNT);
	}
}

void LocalCSRWorker::DeterminePullPartitions(unsafe_vector<shared_ptr<PullCSR>> &pull_partition_csrs) const {
	for (const auto &local_csr : local_csr_state->partition_csrs) {
		pull_partition_csrs.push_back(
		    make_shared_ptr<PullCSR>(local_csr_state->context, local_csr->start_vertex, local_csr->end_vertex));
	}
}

void LocalCSRWorker::CreateStatistics(bool reverse, vector<int64_t> &statistics_chunks,
                                      InterruptChecker &interrupt) const {
	// References to CSR data
	auto &v = local_csr_state->global_csr->v;
	auto &e = local_csr_state->global_csr->e;
	idx_t total_edges = e.size();
	// The vertex count DeterminePartitions cuts by, so both derive the same bucket width
	idx_t max_col = local_csr_state->vsize;

	// Determine work range for this worker
	idx_t edges_per_worker = (total_edges + local_csr_state->num_threads - 1) / local_csr_state->num_threads;
	idx_t start_edge = worker_id * edges_per_worker;
	idx_t end_edge = std::min(start_edge + edges_per_worker, total_edges);

	// Vertices or edges counted between two reports to the interrupt checker: the loops below are a few
	// instructions per element
	static constexpr idx_t STATISTICS_BLOCK = 1 << 14;

	// Temporary local histogram to reduce contention
	unsafe_vector<int64_t> local_chunks(LocalCSRState::STATISTICS_BUCKET_COUNT, 0);

	const idx_t bucket_shift = StatisticsBucketShift(max_col);

	if (reverse) {
		idx_t total_vertices = local_csr_state->global_csr->vsize - 1;
		idx_t vertices_per_worker = (total_vertices + local_csr_state->num_threads - 1) / local_csr_state->num_threads;
		idx_t src_start = worker_id * vertices_per_worker;
		idx_t src_end = std::min(src_start + vertices_per_worker, total_vertices);
		for (idx_t block = src_start; block < src_end; block += STATISTICS_BLOCK) {
			auto block_end = std::min<idx_t>(src_end, block + STATISTICS_BLOCK);
			interrupt.Step(block_end - block);
			for (idx_t src = block; src < block_end; src++) {
				idx_t bucket = (src >> bucket_shift) & (LocalCSRState::STATISTICS_BUCKET_COUNT - 1);
				local_chunks[bucket] += v[src + 1] - v[src];
			}
		}
	} else {
		// Bucket edges by destination vertex using bitshift and mask
		for (idx_t block = start_edge; block < end_edge; block += STATISTICS_BLOCK) {
			auto block_end = std::min<idx_t>(end_edge, block + STATISTICS_BLOCK);
			interrupt.Step(block_end - block);
			for (idx_t i = block; i < block_end; i++) {
				idx_t bucket = (e[i] >> bucket_shift) & (LocalCSRState::STATISTICS_BUCKET_COUNT - 1);
				local_chunks[bucket]++;
			}
		}
	}

	// Merge the local histogram into the shared one, once per worker
	lock_guard<mutex> guard(local_csr_state->statistics_lock);
	for (idx_t i = 0; i < LocalCSRState::STATISTICS_BUCKET_COUNT; i++) {
		statistics_chunks[i] += local_chunks[i];
	}
}

} // namespace duckdb
