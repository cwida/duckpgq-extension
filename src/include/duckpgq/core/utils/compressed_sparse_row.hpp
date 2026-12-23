//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/compressed_sparse_row.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/function/function.hpp"
#include "duckdb/function/scalar_function.hpp"

#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"

#include "duckpgq/parser/property_graph_table.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"
#include "duckpgq/core/utils/managed_array.hpp"

#include <algorithm>
#include <limits>

namespace duckdb {

//! The kind of weights a CSR holds; the values are those csr_get_w_type returns.
enum class CSRWeightType : int32_t {
	UNWEIGHTED = 0,
	INT64 = 1,  //! weights in w
	DOUBLE = 2, //! weights in w_double
};

struct LocalCSRSegment {
	unsafe_vector<uint16_t> edges;
	unsafe_vector<uint32_t> source_vertices;
	unsafe_vector<uint32_t> row_offsets;
};

class LocalCSR {
public:
	//! With a buffer manager (the partitions of a CSR index epoch, and those the path-finding operator builds for a
	//! query) the edge, row and bucket arrays are buffers of that manager, counted against memory_limit; without one
	//! they live on the heap (see ManagedArray). The vertex array is a heap array: `context` reserves its bytes with
	//! the buffer manager before it is allocated (v_memory).
	explicit LocalCSR(idx_t start_vertex_p, idx_t end_vertex_p, size_t number_of_vertices,
	                  bool initialize_vertex_array = true, optional_ptr<BufferManager> buffer_manager = nullptr,
	                  optional_ptr<ClientContext> context = nullptr)
	    : v_array_size(number_of_vertices + 2), e(buffer_manager), source_vertices(buffer_manager),
	      row_offsets(buffer_manager), row_buckets(buffer_manager), start_vertex(start_vertex_p),
	      end_vertex(end_vertex_p) {
		if (initialize_vertex_array) {
			if (context) {
				v_memory = DuckPGQMemoryReservation(*context);
				v_memory.Reserve(v_array_size * sizeof(std::atomic<uint32_t>));
			}
			v = new std::atomic<uint32_t>[v_array_size]();
			initialized_v = true;
		}
	}

	~LocalCSR() {
		delete[] v;
	}

	size_t GetVertexSize() const {
		return sparse_rows_initialized ? source_vertices.size() : v_array_size - 2;
	}
	size_t GetEdgeSize() const {
		size_t edge_count = e.size();
		for (const auto &segment : segments) {
			edge_count += segment.edges.size();
		}
		return edge_count;
	}

	void FinalizeSparseRows() {
		if (sparse_rows_initialized) {
			return;
		}

		auto source_count = v_array_size - 2;
		source_vertices.clear();
		row_offsets.clear();
		if (expected_sparse_row_count == DConstants::INVALID_INDEX) {
			expected_sparse_row_count = 0;
			for (idx_t source = 0; source < source_count; source++) {
				if (v[source].load(std::memory_order_relaxed) != v[source + 1].load(std::memory_order_relaxed)) {
					expected_sparse_row_count++;
				}
			}
		}
		source_vertices.reserve(expected_sparse_row_count);
		row_offsets.reserve(expected_sparse_row_count + 1);
		row_offsets.push_back(0);

		for (idx_t source = 0; source < source_count; source++) {
			auto start_edges = v[source].load(std::memory_order_relaxed);
			auto end_edges = v[source + 1].load(std::memory_order_relaxed);
			if (start_edges == end_edges) {
				continue;
			}
			source_vertices.push_back(static_cast<uint32_t>(source));
			row_offsets.back() = start_edges;
			row_offsets.push_back(end_edges);
		}

		delete[] v;
		v = nullptr;
		v_memory.Release();
		v_array_size = 0;
		sparse_rows_initialized = true;
		BuildRowBuckets(source_count);
	}

	bool HasSparseRows() const {
		return sparse_rows_initialized;
	}

	//! Target rows per bucket of the row index (duckpgq_path_finding_operator_row_bucket_rows); 2 is
	//! a default rather than a tuned value: a lookup reads one bucket entry and then the 4-byte source ids of the
	//! bucket's rows, and a 64-byte line holds 16 of them, so 2 or 8 rows cost about the same memory access
	static constexpr int32_t DEFAULT_ROWS_PER_BUCKET = 2;

	//! Builds the bucket index over the sorted sparse rows. Buckets are source-id ranges of 2^bucket_shift ids,
	//! sized to hold about `rows_per_bucket` rows each, so looking up a source costs one bucket read and a scan of
	//! a few adjacent rows instead of a binary search over every row of the partition. Costs 4 / rows_per_bucket
	//! bytes per row; rows_per_bucket <= 0 builds no index and FindSparseRow falls back to the binary search.
	void BuildRowBuckets(idx_t vertex_count, int32_t rows_per_bucket = DEFAULT_ROWS_PER_BUCKET) {
		row_buckets.clear();
		if (!sparse_rows_initialized || source_vertices.empty() || rows_per_bucket <= 0) {
			return;
		}
		idx_t rows = source_vertices.size();
		idx_t id_range = std::max<idx_t>(vertex_count, static_cast<idx_t>(source_vertices.back()) + 1);
		uint8_t shift = 0;
		while (shift < 32 && (id_range >> shift) > rows / NumericCast<idx_t>(rows_per_bucket) + 1) {
			shift++;
		}
		bucket_shift = shift;
		idx_t bucket_count = (id_range >> shift) + 2;
		row_buckets.resize(bucket_count);
		idx_t row = 0;
		for (idx_t bucket = 0; bucket < bucket_count; bucket++) {
			while (row < rows && (static_cast<idx_t>(source_vertices[row]) >> shift) < bucket) {
				row++;
			}
			row_buckets[bucket] = static_cast<uint32_t>(row);
		}
	}

	idx_t FindSparseRow(idx_t source_vertex) const {
		if (!row_buckets.empty()) {
			auto bucket = source_vertex >> bucket_shift;
			if (bucket + 1 >= row_buckets.size()) {
				return std::numeric_limits<idx_t>::max();
			}
			for (idx_t row = row_buckets[bucket]; row < row_buckets[bucket + 1]; row++) {
				if (source_vertices[row] == source_vertex) {
					return row;
				}
				if (source_vertices[row] > source_vertex) {
					break;
				}
			}
			return std::numeric_limits<idx_t>::max();
		}
		auto entry =
		    std::lower_bound(source_vertices.begin(), source_vertices.end(), static_cast<uint32_t>(source_vertex));
		if (entry == source_vertices.end() || *entry != source_vertex) {
			return std::numeric_limits<idx_t>::max();
		}
		return static_cast<idx_t>(entry - source_vertices.begin());
	}

	bool GetRowEdges(idx_t source_vertex, uint32_t &start_edges, uint32_t &end_edges) const {
		if (sparse_rows_initialized) {
			auto row_idx = FindSparseRow(source_vertex);
			if (row_idx == std::numeric_limits<idx_t>::max()) {
				return false;
			}
			start_edges = row_offsets[row_idx];
			end_edges = row_offsets[row_idx + 1];
			return start_edges != end_edges;
		}

		if (source_vertex + 1 >= v_array_size) {
			return false;
		}
		start_edges = v[source_vertex].load(std::memory_order_relaxed);
		end_edges = v[source_vertex + 1].load(std::memory_order_relaxed);
		return start_edges != end_edges;
	}

	std::atomic<uint32_t> *v {};
	size_t v_array_size;
	ManagedArray<uint16_t> e;
	ManagedArray<uint32_t> source_vertices;
	ManagedArray<uint32_t> row_offsets;
	//! Bucket index over source_vertices (see BuildRowBuckets); empty means binary search
	ManagedArray<uint32_t> row_buckets;
	uint8_t bucket_shift = 0;
	//! Edge-table row id per edge position when the build tracked them. `row_ids` points at owned_row_ids or at
	//! storage of a CSR index epoch, which outlives every partition built from it.
	vector<row_t> owned_row_ids;
	const row_t *row_ids = nullptr;
	//! The bytes of `v` and of owned_row_ids when the build that allocated them counts them against memory_limit
	//! (the path-finding operator's builds); released with the arrays
	DuckPGQMemoryReservation v_memory;
	DuckPGQMemoryReservation row_memory;
	bool HasRowIds() const {
		return row_ids != nullptr;
	}
	idx_t expected_sparse_row_count = DConstants::INVALID_INDEX;
	vector<LocalCSRSegment> segments;

	idx_t start_vertex;
	idx_t end_vertex;
	bool initialized_v = false;
	bool initialized_e = false;
	bool sparse_rows_initialized = false;
};

//! The incoming edges of a destination range for the push-pull search, built per query. Its arrays are counted
//! against memory_limit before they are allocated: the offsets here, the predecessors by ReservePredecessors.
class PullCSR {
public:
	explicit PullCSR(ClientContext &context, idx_t start_vertex_p, idx_t end_vertex_p)
	    : memory(context), offsets_size(end_vertex_p - start_vertex_p + 1), start_vertex(start_vertex_p),
	      end_vertex(end_vertex_p) {
		memory.Reserve(offsets_size * sizeof(std::atomic<uint32_t>));
		offsets = new std::atomic<uint32_t>[offsets_size]();
	}

	PullCSR(const PullCSR &) = delete;
	PullCSR &operator=(const PullCSR &) = delete;

	~PullCSR() {
		delete[] offsets;
	}

	size_t GetVertexSize() const {
		return offsets_size - 1;
	}
	size_t GetEdgeSize() const {
		return predecessors.size();
	}
	//! Allocates the predecessors once the edges of the range are counted
	void ReservePredecessors(idx_t count) {
		memory.Reserve(count * sizeof(uint32_t));
		predecessors.resize(count);
	}

	DuckPGQMemoryReservation memory;
	std::atomic<uint32_t> *offsets {};
	size_t offsets_size;
	unsafe_vector<uint32_t> predecessors;

	idx_t start_vertex;
	idx_t end_vertex;
};

//! A completed partitioned CSR layout, immutable once built; CSR index epochs share one between snapshots.
enum class PartitionedCSRCapabilities : uint8_t {
	NONE = 0,
	FORWARD = 1 << 0,
	REVERSE = 1 << 1,
	PULL = 1 << 2,
};

inline PartitionedCSRCapabilities operator|(PartitionedCSRCapabilities left, PartitionedCSRCapabilities right) {
	return static_cast<PartitionedCSRCapabilities>(static_cast<uint8_t>(left) | static_cast<uint8_t>(right));
}

inline PartitionedCSRCapabilities &operator|=(PartitionedCSRCapabilities &left, PartitionedCSRCapabilities right) {
	left = left | right;
	return left;
}

struct PartitionedCSRIndex {
	idx_t vertex_count = 0;
	idx_t edge_count = 0;
	PartitionedCSRCapabilities capabilities = PartitionedCSRCapabilities::NONE;
	unsafe_vector<shared_ptr<LocalCSR>> forward_partitions;
	unsafe_vector<shared_ptr<LocalCSR>> reverse_partitions;
};

class CSR {
public:
	explicit CSR(ClientContext &context) : memory(context) {
	}

	//! The bytes of v, e, edge_ids and the weights, counted against memory_limit.
	DuckPGQMemoryReservation memory;

	//! Per vertex the position of its first edge in e; atomic because create_csr_edge counts the degrees in parallel.
	unsafe_unique_array<atomic<int64_t>> v;

	vector<int64_t> e;
	vector<int64_t> edge_ids;

	vector<int64_t> w;
	vector<double> w_double;

	bool initialized_v = false;
	bool initialized_e = false;
	bool initialized_w = false;

	//! The number of entries of v: the vertex count plus two padding entries.
	size_t vsize {};

	//! The number of vertices of the CSR, without the padding entries of v.
	idx_t VertexCount() const {
		return vsize - 2;
	}

	//! Whether id names a vertex of the CSR; ids outside it, padding entries included, must not index v.
	bool IsVertex(int64_t id) const {
		return id >= 0 && static_cast<idx_t>(id) < VertexCount();
	}

	//! v as plain offsets, for the kernels that read a complete CSR, when no thread writes v any more.
	const int64_t *Offsets() const;

	//! Completes a CSR whose vertices are built but that no edge was inserted into: every vertex gets degree 0.
	void InitializeWithoutEdges();

	//! Which of w and w_double holds the weights, if any.
	CSRWeightType WeightType() const;

	string ToString() const;
};

struct CSRFunctionData : FunctionData {
	CSRFunctionData(ClientContext &context, int32_t id, const LogicalType &weight_type);
	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
	static unique_ptr<FunctionData> CSRVertexBind(BindScalarFunctionInput &input);
	static unique_ptr<FunctionData> CSREdgeBind(BindScalarFunctionInput &input);
	static unique_ptr<FunctionData> CSRBind(BindScalarFunctionInput &input);

	ClientContext &context;
	const int32_t id;
	const LogicalType weight_type;
};

//! SELECT query for the rows of [edge_table] (named [edge_binding]) that satisfy [filter], with their rowid as a
//! column; empty when there is no filter. Passed as edge_query below, it builds the CSR over these edges only.
string CSRFilteredEdgesSQL(const PropertyGraphTable &edge_table, const string &edge_binding, const string &filter);

//! FROM items that join every edge of [edge_table] (named [edge_alias]; the edges of [edge_query] when it is not empty)
//! to its source vertex (named [source_alias]) and destination vertex (named [destination_alias]) on all key columns.
string EdgeEndpointsJoinSQL(const PropertyGraphTable &edge_table, const string &edge_query, const string &edge_alias,
                            const string &source_alias, const string &destination_alias);

// CSR BindReplace functions. csr_id is the id passed to create_csr_vertex/create_csr_edge; every CSR of a query takes
// its own id from DuckPGQState::NextCSRId. The undirected CSR also adds an edges CTE to select_node, named per id. A
// non-empty edge_query (see CSRFilteredEdgesSQL) takes the place of the edge table.
unique_ptr<CommonTableExpressionInfo> CreateUndirectedCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                                             const unique_ptr<SelectNode> &select_node, int32_t csr_id,
                                                             const string &edge_query = "");
//! The query of the graph algorithm [function_name] over an undirected CSR: the input checked by
//! ValidateVertexAndEdgeTable, a CSR with its own id, and every source vertex's key with
//! [function_name](csr_id, rowid[, extra_arguments]) AS [column_name], as a subquery named [alias].
unique_ptr<TableRef> CreateUndirectedAlgorithmQuery(ClientContext &context, const TableFunctionBindInput &input,
                                                    const string &function_name, const string &column_name,
                                                    const string &alias, const string &extra_arguments = "");
// A non-empty weight_sql (an expression over edge_binding of type BIGINT or DOUBLE) gives every edge that weight.
unique_ptr<CommonTableExpressionInfo> CreateDirectedCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                                           const string &prev_binding, const string &edge_binding,
                                                           const string &next_binding, int32_t csr_id,
                                                           const string &edge_query = "",
                                                           const string &weight_sql = "");
//! The query of the graph algorithm [function_name] over the directed CSR of the edge table, built like
//! CreateUndirectedAlgorithmQuery.
unique_ptr<TableRef> CreateDirectedAlgorithmQuery(ClientContext &context, const TableFunctionBindInput &input,
                                                  const string &function_name, const string &column_name,
                                                  const string &alias, const string &extra_arguments = "");

// Path-finding over an edge table between two different vertex tables numbers the vertices of both tables in one
// range: a source vertex keeps its rowid, a destination vertex gets count(source table) + its rowid.
//! SELECT query for the number of source vertices (the offset of the destination vertices).
string PathFindingSourceCountSQL(const PropertyGraphTable &edge_table);
//! SELECT query for the number of vertices of the CSR: source plus destination vertices.
string PathFindingVertexCountSQL(const PropertyGraphTable &edge_table);
unique_ptr<CommonTableExpressionInfo>
CreateDirectedHeterogeneousCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table, const string &prev_binding,
                                  const string &edge_binding, const string &next_binding, int32_t csr_id,
                                  const string &edge_query = "");
unique_ptr<CommonTableExpressionInfo>
CreateUndirectedHeterogeneousCSRCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                    const unique_ptr<SelectNode> &select_node, int32_t csr_id,
                                    const string &edge_query = "");

// Helper functions
unique_ptr<CommonTableExpressionInfo> MakeEdgesCTE(const shared_ptr<PropertyGraphTable> &edge_table,
                                                   const string &edge_query = "");
unique_ptr<SubqueryExpression> CreateDirectedCSRVertexSubquery(const shared_ptr<PropertyGraphTable> &edge_table,
                                                               const string &binding);
unique_ptr<SubqueryExpression> CreateUndirectedCSRVertexSubquery(const shared_ptr<PropertyGraphTable> &edge_table,
                                                                 const string &binding);
unique_ptr<SubqueryExpression> GetCountTable(const shared_ptr<PropertyGraphTable> &table, const string &table_alias,
                                             const Identifier &primary_key);
unique_ptr<SubqueryExpression> GetCountUndirectedEdgeTable();
unique_ptr<SubqueryExpression> GetCountEdgeTable(const shared_ptr<PropertyGraphTable> &edge_table);

} // namespace duckdb
