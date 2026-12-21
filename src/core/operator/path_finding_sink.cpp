#include "duckpgq/core/operator/physical_path_finding_operator.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/partitioned_csr_geometry.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq_state.hpp"
#include <mutex>

namespace duckdb {

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
PathFindingLocalSinkState::PathFindingLocalSinkState(ClientContext &context, const PhysicalPathFinding &op)
    : local_pairs(context, op.PairTypes()), pair_executor(context), context(context) {
	auto &arguments = PhysicalPathFinding::PathFindingFunction(*op.expressions[0]).GetChildren();
	pair_executor.AddExpression(*arguments[0]);
	pair_executor.AddExpression(*arguments[1]);
	pair_keys.Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT});
	pair_chunk.InitializeEmpty(op.PairTypes());
}

void PathFindingLocalSinkState::SinkPairs(DataChunk &input) {
	pair_keys.Reset();
	pair_executor.Execute(input, pair_keys);
	// Search columns and key columns start out identical; an index snapshot translates the search columns in place
	pair_chunk.data[0].Reference(pair_keys.data[0]);
	pair_chunk.data[1].Reference(pair_keys.data[1]);
	pair_chunk.data[2].Reference(pair_keys.data[0]);
	pair_chunk.data[3].Reference(pair_keys.data[1]);
	for (idx_t i = 0; i < input.ColumnCount(); i++) {
		pair_chunk.data[PhysicalPathFinding::PAIR_PREFIX_COLUMNS + i].Reference(input.data[i]);
	}
	pair_chunk.SetChildCardinality(input.size());
	local_pairs.Append(pair_chunk);
}

void InitializePrecountedEndpointState(PathFindingGlobalSinkState &gstate) {
	lock_guard<mutex> initialize_lock(gstate.endpoint_init_lock);
	if (gstate.endpoint_counts_initialized) {
		return;
	}
	gstate.endpoint_partition_width =
	    GetBufferedPartitionedCSRWidth(gstate.vertex_count, gstate.num_threads, gstate.context_);
	auto partition_count = GetPartitionedCSRRangeCount(gstate.vertex_count, gstate.endpoint_partition_width);
	gstate.endpoint_partition_csrs.reserve(partition_count);
	for (idx_t partition_idx = 0; partition_idx < partition_count; partition_idx++) {
		auto start_vertex = partition_idx * gstate.endpoint_partition_width;
		auto end_vertex = std::min(start_vertex + gstate.endpoint_partition_width, gstate.vertex_count + 2);
		// The arrays are buffers of the database's buffer manager and the vertex array is reserved with it
		gstate.endpoint_partition_csrs.push_back(make_shared_ptr<LocalCSR>(
		    start_vertex, end_vertex, gstate.vertex_count, true,
		    &BufferManager::GetBufferManager(DatabaseInstance::GetDatabase(gstate.context_)), &gstate.context_));
	}
	gstate.endpoint_counts_initialized = true;
}

static void SinkPrecountEndpoints(PathFindingGlobalSinkState &gstate, PathFindingLocalSinkState &lstate,
                                  DataChunk &input) {
	if (input.size() == 0) {
		return;
	}
	if (input.data.size() != 2) {
		throw InternalException("Pre-counted endpoint scan expected src and dst columns");
	}
	InitializePrecountedEndpointState(gstate);
	auto src_values = input.data[0].Values<int64_t>();
	auto dst_values = input.data[1].Values<int64_t>();
	for (idx_t row = 0; row < input.size(); row++) {
		auto src_entry = src_values[row];
		auto dst_entry = dst_values[row];
		if (!src_entry.IsValid() || !dst_entry.IsValid()) {
			throw ConstraintException("Path-finding graph endpoints cannot be NULL");
		}
		auto src = src_entry.GetValue();
		auto dst = dst_entry.GetValue();
		if (src < 0 || dst < 0 || static_cast<idx_t>(src) >= gstate.vertex_count ||
		    static_cast<idx_t>(dst) >= gstate.vertex_count) {
			throw ConstraintException("Path-finding graph endpoint is outside the vertex rowid range");
		}
		auto partition_idx = static_cast<idx_t>(dst) / gstate.endpoint_partition_width;
		gstate.endpoint_partition_csrs[partition_idx]->v[static_cast<idx_t>(src) + 1].fetch_add(
		    1, std::memory_order_relaxed);
	}
	lstate.local_counted_endpoint_count += input.size();
}

void PathFindingLocalSinkState::SinkBufferedEndpoints(PathFindingGlobalSinkState &gstate, DataChunk &input) {
	if (input.size() == 0) {
		return;
	}
	if (input.data.size() != 2 && input.data.size() != 3) {
		throw InternalException("Partitioned endpoint input expected src and dst columns");
	}
	if (gstate.track_edge_rows && input.data.size() != 3) {
		throw InvalidInputException("shortestpathoperator over an endpoint input needs the edge row id: "
		                            "struct_pack(src := ..., dst := ..., id := <edge rowid>)");
	}
	if (!local_endpoint_partition_data) {
		local_endpoint_partition_data = gstate.endpoint_partition_data->CreateShared();
		endpoint_partition_append_state = make_uniq<PartitionedColumnDataAppendState>();
		local_endpoint_partition_data->InitializeAppendState(*endpoint_partition_append_state);
		vector<LogicalType> endpoint_types {LogicalType::HASH};
		if (gstate.track_edge_rows) {
			endpoint_types.push_back(LogicalType::BIGINT);
		}
		endpoint_partition_chunk.Initialize(context, endpoint_types);
	}

	auto src_values = input.data[0].Values<int64_t>();
	auto dst_values = input.data[1].Values<int64_t>();
	endpoint_partition_chunk.Reset();
	endpoint_partition_chunk.SetChildCardinality(input.size());
	if (gstate.track_edge_rows) {
		auto ids = input.data[2].Values<int64_t>();
		auto output_rows = FlatVector::Writer<int64_t>(endpoint_partition_chunk.data[1], input.size());
		for (idx_t row = 0; row < input.size(); row++) {
			auto id = ids[row];
			if (!id.IsValid()) {
				throw ConstraintException("Path-finding edge row ids cannot be NULL");
			}
			output_rows.WriteValue(id.GetValue());
		}
	}
	auto output_endpoint = FlatVector::Writer<hash_t>(endpoint_partition_chunk.data[0], input.size());
	for (idx_t row = 0; row < input.size(); row++) {
		auto src_entry = src_values[row];
		auto dst_entry = dst_values[row];
		if (!src_entry.IsValid() || !dst_entry.IsValid()) {
			throw ConstraintException("Path-finding graph endpoints cannot be NULL");
		}
		auto src = src_entry.GetValue();
		auto dst = dst_entry.GetValue();
		if (src < 0 || dst < 0 || static_cast<idx_t>(src) >= gstate.vertex_count ||
		    static_cast<idx_t>(dst) >= gstate.vertex_count) {
			throw ConstraintException("Path-finding graph endpoint is outside the vertex rowid range");
		}
		auto partition_idx = static_cast<idx_t>(dst) / gstate.endpoint_partition_width;
		auto local_dst = static_cast<idx_t>(dst) - partition_idx * gstate.endpoint_partition_width;
		if (partition_idx >= gstate.endpoint_logical_partition_count || local_dst > UINT16_MAX) {
			throw InternalException("Partitioned endpoint is outside the logical destination partition range");
		}
		output_endpoint.WriteValue(PackPartitionedEndpoint(
		    NumericCast<uint32_t>(src), partition_idx, NumericCast<uint16_t>(local_dst), gstate.endpoint_radix_bits));
	}
	local_endpoint_partition_data->Append(*endpoint_partition_append_state, endpoint_partition_chunk);
	local_counted_endpoint_count += input.size();
}

static void SinkPreallocatedEndpoints(PathFindingGlobalSinkState &gstate, PathFindingLocalSinkState &lstate,
                                      DataChunk &input) {
	if (input.size() == 0) {
		return;
	}
	if (input.data.size() != 2) {
		throw InternalException("Pre-counted endpoint fill expected src and dst columns");
	}
	if (!gstate.endpoint_counts_initialized || !gstate.endpoint_counts_finalized) {
		throw InternalException("Endpoint fill started before count finalization");
	}
	auto src_values = input.data[0].Values<int64_t>();
	auto dst_values = input.data[1].Values<int64_t>();
	for (idx_t row = 0; row < input.size(); row++) {
		auto src_entry = src_values[row];
		auto dst_entry = dst_values[row];
		if (!src_entry.IsValid() || !dst_entry.IsValid()) {
			throw ConstraintException("Path-finding graph endpoints cannot be NULL");
		}
		auto src = src_entry.GetValue();
		auto dst = dst_entry.GetValue();
		if (src < 0 || dst < 0 || static_cast<idx_t>(src) >= gstate.vertex_count ||
		    static_cast<idx_t>(dst) >= gstate.vertex_count) {
			throw ConstraintException("Path-finding graph endpoint is outside the vertex rowid range");
		}
		auto partition_idx = static_cast<idx_t>(dst) / gstate.endpoint_partition_width;
		auto &partition = *gstate.endpoint_partition_csrs[partition_idx];
		auto position = partition.v[static_cast<idx_t>(src) + 1].fetch_add(1, std::memory_order_relaxed);
		if (position >= partition.e.size()) {
			throw InternalException("Pre-counted endpoint cursor exceeded its allocated partition");
		}
		partition.e[position] = NumericCast<uint16_t>(static_cast<idx_t>(dst) - partition.start_vertex);
	}
	lstate.local_filled_endpoint_count += input.size();
}

PathFindingGlobalSinkState::PathFindingGlobalSinkState(ClientContext &context, const PhysicalPathFinding &op)
    : settings(context), context_(context) {
	global_pairs = make_uniq<ColumnDataCollection>(context, op.PairTypes());
	route = op.input.route;
	vertex_count = op.input.vertex_count;
	expected_edge_count = op.input.edge_count;
	max_depth = op.input.max_depth;
	min_depth = op.input.min_depth;
	if (route == PathFindingInputRoute::CSR_INDEX && CSRIndex::IsCacheKey(op.input.cache_key)) {
		index_snapshot = CSRIndex::ResolveCacheKey(context, op.input.cache_key);
		if (!index_snapshot) {
			throw InvalidInputException(
			    "The CSR index behind '%s' has no snapshot for this transaction; rerun the query", op.input.cache_key);
		}
		vertex_count = index_snapshot->vertex_count;
		expected_edge_count = index_snapshot->edge_count;
		endpoint_partition_width = index_snapshot->partition_width;
	}
	symmetric_edges = (index_snapshot && index_snapshot->undirected) || op.input.undirected;
	auto &scheduler = TaskScheduler::GetScheduler(context);
	num_threads = scheduler.NumberOfThreads();
	mode = op.mode;
	// Paths report edges by row id, so the endpoint input of a path query carries them through the build
	bool buffered_endpoints = route == PathFindingInputRoute::BUFFERED_ENDPOINTS;
	track_edge_rows = buffered_endpoints && mode == PathFindingOperatorMode::SHORTEST_PATH;
	if (buffered_endpoints) {
		endpoint_radix_bits = GetBufferedPartitionedCSRRadixBits(vertex_count, num_threads, context);
		endpoint_partition_width = GetBufferedPartitionedCSRWidth(vertex_count, num_threads, context);
		endpoint_logical_partition_count =
		    GetBufferedPartitionedCSRLogicalPartitionCount(vertex_count, num_threads, context);
		vector<LogicalType> endpoint_types {LogicalType::HASH};
		if (track_edge_rows) {
			endpoint_types.push_back(LogicalType::BIGINT);
		}
		endpoint_partition_data =
		    make_uniq<RadixPartitionedColumnData>(context, std::move(endpoint_types), endpoint_radix_bits, 0);
		// Ensure that an empty graph also has all destination partitions.
		auto empty_partitions = endpoint_partition_data->CreateShared();
		endpoint_partition_data->Combine(*empty_partitions);
	}
}

//! The children sink one after the other (`child` counts them): the global CSR id comes before the pairs, the
//! endpoint inputs after them, and the index route has only the pairs
void PathFindingGlobalSinkState::Sink(DataChunk &input, PathFindingLocalSinkState &lstate) {
	switch (route) {
	case PathFindingInputRoute::CSR_INDEX:
		lstate.SinkPairs(input);
		return;
	case PathFindingInputRoute::GLOBAL_CSR:
		if (child == 0) {
			auto id_value = input.GetValue(0, 0);
			if (id_value.IsNull()) {
				// An aggregate over create_csr_edge yields no id when no edge joins its vertices
				throw InvalidInputException("%s: the CSR id is NULL. Is the graph populated?",
				                            PathFindingMarkerName(mode));
			}
			csr_id = id_value.GetValue<int64_t>();
			// Looked up under the lock of the CSR list, which other pipelines of the query add to; a CSR that no edge
			// reached is completed as a graph without edges
			csr = &GetDuckPGQState(context_)->GetCompleteCSR(NumericCast<int32_t>(csr_id), PathFindingMarkerName(mode));
		} else {
			lstate.SinkPairs(input);
		}
		return;
	case PathFindingInputRoute::BUFFERED_ENDPOINTS:
		if (child == 0) {
			lstate.SinkPairs(input);
		} else {
			lstate.SinkBufferedEndpoints(*this, input);
		}
		return;
	case PathFindingInputRoute::PRECOUNTED_ENDPOINTS:
		if (child == 0) {
			lstate.SinkPairs(input);
		} else if (child == 1) {
			SinkPrecountEndpoints(*this, lstate, input);
		} else {
			SinkPreallocatedEndpoints(*this, lstate, input);
		}
		return;
	}
}

unique_ptr<GlobalSinkState> PhysicalPathFinding::GetGlobalSinkState(ClientContext &context) const {
	D_ASSERT(!sink_state);
	GetDuckPGQState(context)->ResetPathFindingStrategy();
	return make_uniq<PathFindingGlobalSinkState>(context, *this);
}

unique_ptr<LocalSinkState> PhysicalPathFinding::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<PathFindingLocalSinkState>(context.client, *this);
}

SinkResultType PhysicalPathFinding::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<PathFindingGlobalSinkState>();
	auto &lstate = input.local_state.Cast<PathFindingLocalSinkState>();
	gstate.Sink(chunk, lstate);
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalPathFinding::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<PathFindingGlobalSinkState>();
	auto &lstate = input.local_state.Cast<PathFindingLocalSinkState>();
	bool pairs_child = gstate.route == PathFindingInputRoute::CSR_INDEX ||
	                   (gstate.route == PathFindingInputRoute::GLOBAL_CSR ? gstate.child == 1 : gstate.child == 0);
	if (pairs_child) {
		if (lstate.local_pairs.Count() > 0) {
			lock_guard<mutex> pair_lock(gstate.global_pairs_lock);
			gstate.global_pairs->Combine(lstate.local_pairs);
		}
		return SinkCombineResultType::FINISHED;
	}
	switch (gstate.route) {
	case PathFindingInputRoute::PRECOUNTED_ENDPOINTS: {
		lock_guard<mutex> endpoint_lock(gstate.global_endpoints_lock);
		if (gstate.child == 1) {
			gstate.counted_endpoint_count += lstate.local_counted_endpoint_count;
		} else {
			gstate.endpoint_count += lstate.local_filled_endpoint_count;
		}
		return SinkCombineResultType::FINISHED;
	}
	case PathFindingInputRoute::BUFFERED_ENDPOINTS: {
		lock_guard<mutex> endpoint_lock(gstate.global_endpoints_lock);
		gstate.counted_endpoint_count += lstate.local_counted_endpoint_count;
		if (lstate.local_endpoint_partition_data) {
			lstate.local_endpoint_partition_data->FlushAppendState(*lstate.endpoint_partition_append_state);
			gstate.endpoint_partition_data->Combine(*lstate.local_endpoint_partition_data);
			lstate.local_endpoint_partition_data.reset();
			lstate.endpoint_partition_append_state.reset();
		}
		return SinkCombineResultType::FINISHED;
	}
	default:
		// The global CSR id child has nothing to combine
		return SinkCombineResultType::FINISHED;
	}
}
} // namespace duckdb
