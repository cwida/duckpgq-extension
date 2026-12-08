//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckpgq/core/operator/physical_path_finding_operator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/common/types/column/partitioned_column_data.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/bfs_state.hpp"
#include "duckpgq/core/operator/path_finding_input.hpp"
#include "duckpgq/core/operator/path_finding_mode.hpp"
#include "duckpgq/core/operator/path_finding_settings.hpp"
#include "duckpgq/core/index/csr_index.hpp"
#include "local_csr/local_csr_state.hpp"

#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <chrono>

namespace duckdb {
class BFSState;      // Forward declaration
class LocalCSRState; // Forward declaration
class SourceGroupedIterativeLengthState;
class PathFindingGlobalSinkState;
class ReachResultBudget;

//! Appends one row of the operator (RunID "operator") to the optional path-finding phase timing file; the
//! unique and duplicate counts of the pair analysis go in the EdgeCount and PartitionCount columns
void AppendOperatorPhaseTiming(ClientContext &context, const string &phase, idx_t thread_count, idx_t pair_count,
                               idx_t unique_count, idx_t duplicate_count, double time_ms, idx_t memory_bytes);

enum class PathFindingSearchOrientation { FORWARD, REVERSE };

struct PathFindingPairStats {
	idx_t pair_count = 0;
	idx_t distinct_src_count = 0;
	idx_t distinct_dst_count = 0;
	idx_t null_pair_count = 0;
	idx_t self_pair_count = 0;
	bool src_value_initialized = false;
	bool dst_value_initialized = false;
	bool all_src_equal = true;
	bool all_dst_equal = true;
	int64_t single_src = 0;
	int64_t single_dst = 0;
};

class PhysicalPathFinding : public PhysicalComparisonJoin {
public:
	PhysicalPathFinding(PhysicalPlan &physical_plan, LogicalExtensionOperator &op, PhysicalOperator &pairs,
	                    PhysicalOperator *csr, PhysicalOperator *counts = nullptr);

	static constexpr PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;
	//! Buffered pair rows start with four BIGINT columns: the search source and destination (vertex ids on an
	//! index snapshot after translation), then the untranslated source and destination keys. The pair input's own
	//! columns follow and are passed through to the output.
	static constexpr idx_t PAIR_PREFIX_COLUMNS = 4;
	//! Types of the buffered pair rows: the prefix columns followed by the pair input's columns
	vector<LogicalType> PairTypes() const;
	//! The path-finding marker function inside a projection expression (possibly wrapped in casts)
	static BoundFunctionExpression &PathFindingFunction(Expression &expr);
	static const BoundFunctionExpression &PathFindingFunction(const Expression &expr);
	//! The marker function (expressions[0]); its source and destination arguments are evaluated over the pairs
	vector<unique_ptr<Expression>> expressions;
	PathFindingOperatorMode mode;
	//! The input route and the constants of the marker (counts, depth bound, key, undirected)
	PathFindingInput input;

public:
	InsertionOrderPreservingMap<string> ParamsToString() const override;

	// CachingOperator Interface
	OperatorResultType ExecuteInternal(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                                   GlobalOperatorState &gstate, OperatorState &state) const override;

public:
	// Source interface
	unique_ptr<LocalSourceState> GetLocalSourceState(ExecutionContext &context,
	                                                 GlobalSourceState &gstate) const override;
	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}
	bool ParallelSource() const override {
		return true;
	}

public:
	// Sink Interface
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;

	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return true;
	}
	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override;
};

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class PathFindingLocalSinkState : public LocalSinkState {
public:
	PathFindingLocalSinkState(ClientContext &context, const PhysicalPathFinding &op);

	void SinkPairs(DataChunk &input);
	void SinkBufferedEndpoints(PathFindingGlobalSinkState &gstate, DataChunk &input);

	ColumnDataCollection local_pairs;
	//! Evaluates the source and destination arguments of the path-finding function over the pair input
	ExpressionExecutor pair_executor;
	DataChunk pair_keys;
	DataChunk pair_chunk;
	unique_ptr<PartitionedColumnData> local_endpoint_partition_data;
	unique_ptr<PartitionedColumnDataAppendState> endpoint_partition_append_state;
	DataChunk endpoint_partition_chunk;
	ClientContext &context;
	idx_t local_counted_endpoint_count = 0;
	idx_t local_filled_endpoint_count = 0;
};

class PathFindingGlobalSinkState : public GlobalSinkState {
public:
	PathFindingGlobalSinkState(ClientContext &context, const PhysicalPathFinding &op);

	void Sink(DataChunk &input, PathFindingLocalSinkState &lstate);
	//! Buffered pairs, see PhysicalPathFinding::PAIR_PREFIX_COLUMNS for the layout
	unique_ptr<ColumnDataCollection> global_pairs;
	mutex global_pairs_lock;
	mutex global_endpoints_lock;
	mutex endpoint_init_lock;
	ColumnDataScanState global_scan_state;
	//! Next output chunk to scatter; the source threads claim chunks with fetch_add (29 Oct: the pair modes read their
	//! results on one thread, 406 ms of the 1.3 s of BI19 at SF300 were the 2.56M map lookups of the scatter)
	atomic<idx_t> result_scan_idx {0};
	mutex scatter_lock;
	idx_t next_batch_index = 0;
	vector<shared_ptr<BFSState>> bfs_states;
	vector<shared_ptr<SourceGroupedIterativeLengthState>> source_group_states;
	vector<std::pair<idx_t, idx_t>> source_group_output_refs;
	vector<int64_t> source_group_sources;
	//! Pair rows per source group, to size each group's destination set
	vector<idx_t> source_group_row_counts;
	//! The order in which the groups are cut into lane waves: group numbers by the vertex id of their source
	//! (experimental_path_finding_operator_sort_source_groups). Empty: the order of the groups, which is the order
	//! of their first appearance in the input. The groups themselves keep that order whatever this holds: the rows
	//! of the input are registered with their group and read their result from it in input order, and a group
	//! number that follows the input keeps that walk in memory order (BI19 at SF300, 2.5 M pairs in 2186 groups:
	//! 0.84 s, against 1.27 s when the groups were renumbered by source id)
	vector<idx_t> source_group_wave_order;
	vector<vector<shared_ptr<DataChunk>>> source_group_output_chunks;
	vector<vector<idx_t>> source_group_output_states;
	//! REACH mode: the input rows (chunk, row) of every source group; the output repeats a row once per vertex
	//! its source reaches
	vector<vector<std::pair<DataChunk *, idx_t>>> source_group_rows;
	//! REACH mode: slices of (group, vertex range) handed to the parallel source, and finished slices per group
	std::atomic<idx_t> reach_next_slice {0};
	vector<unique_ptr<std::atomic<idx_t>>> reach_slices_done;
	//! REACH mode: the memory budget of the materialized reach result, shared by the query's searches
	shared_ptr<ReachResultBudget> reach_budget;
	//! REACH mode: input rows whose source key is not in the graph (no group); each reaches only itself
	vector<std::pair<DataChunk *, idx_t>> reach_ungrouped_rows;
	std::atomic<idx_t> reach_next_ungrouped {0};
	vector<shared_ptr<DataChunk>> global_output_batches;
	vector<vector<idx_t>> global_output_to_search;
	bool use_global_deduplication = false;
	bool use_source_grouping = false;
	bool source_group_zero_copy = false;
	bool source_group_preserve_output_order = false;
	bool global_dedupe_results_initialized = false;
	//! The settings the kernels read, looked up once per query
	PathFindingSettings settings;
	//! Scatter time of the source-grouped output summed over the threads (benchmark only), under scatter_lock
	double source_group_scatter_ms = 0;
	idx_t source_group_scatter_rows = 0;
	idx_t source_group_scatter_chunks = 0;
	PathFindingInputRoute route;
	//! Longest path length the query needs; 0 means unbounded
	idx_t max_depth = 0;
	//! Set when the operator reads a CSR index: what this query's transaction may traverse
	shared_ptr<CSRIndexSnapshot> index_snapshot;
	//! The edge set holds both directions of every edge (undirected index, or an undirected MATCH pattern whose
	//! endpoint input is the union of both directions), so the forward partitions serve a reverse search too
	bool symmetric_edges = false;
	unique_ptr<RadixPartitionedColumnData> endpoint_partition_data;
	std::atomic<idx_t> next_endpoint_partition {0};
	std::atomic<idx_t> built_endpoint_count {0};
	std::vector<idx_t> endpoint_partition_build_order;
	std::vector<shared_ptr<LocalCSR>> endpoint_partition_csrs;
	idx_t counted_endpoint_count = 0;
	idx_t endpoint_count = 0;
	idx_t vertex_count = 0;
	idx_t expected_edge_count = 0;
	idx_t endpoint_partition_width = 0;
	idx_t endpoint_logical_partition_count = 0;
	idx_t endpoint_radix_bits = 0;
	//! The endpoint input carries edge row ids (third struct field) that the built partitions keep for paths
	bool track_edge_rows = false;
	idx_t endpoint_partition_bytes = 0;
	idx_t csr_build_buffer_baseline_bytes = 0;
	idx_t csr_build_swap_baseline_bytes = 0;
	std::atomic<idx_t> csr_build_buffer_peak_bytes {0};
	std::atomic<idx_t> csr_build_swap_peak_bytes {0};
	bool endpoint_counts_initialized = false;
	bool endpoint_counts_finalized = false;
	bool endpoint_build_started = false;
	std::chrono::steady_clock::time_point endpoint_build_start;
	std::chrono::steady_clock::time_point endpoint_fill_start;
	//! The global CSR of a csr-id query (the first child's output), null for the endpoint and index inputs
	CSR *csr = nullptr;
	int64_t csr_id = 0;
	//! The child whose Sink and Finalize run next: the global CSR id is sunk before the pairs, an endpoint input
	//! after them (count, then fill on PRECOUNTED_ENDPOINTS); the index route has only the pairs
	size_t child = 0;
	PathFindingOperatorMode mode;
	PathFindingSearchOrientation search_orientation = PathFindingSearchOrientation::FORWARD;
	ClientContext &context_;
	idx_t num_threads;
	shared_ptr<LocalCSRState> local_csr_state;
	PathFindingPairStats pair_stats;
};

} // namespace duckdb
