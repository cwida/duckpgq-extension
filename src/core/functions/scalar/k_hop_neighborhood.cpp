#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/duckpgq_bitmap.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

struct KHopNeighborhoodFunctionData final : FunctionData {
	explicit KHopNeighborhoodFunctionData(int32_t csr_id) : csr_id(csr_id) {
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<KHopNeighborhoodFunctionData>(csr_id);
	}
	bool Equals(const FunctionData &other_p) const override {
		return csr_id == other_p.Cast<KHopNeighborhoodFunctionData>().csr_id;
	}

	const int32_t csr_id;
};

static unique_ptr<FunctionData> KHopNeighborhoodBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}
	auto csr_id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]).GetValue<int32_t>();
	GetDuckPGQState(context)->csr_to_delete.insert(csr_id);
	return make_uniq<KHopNeighborhoodFunctionData>(csr_id);
}

//! The vertices within k hops of a source with their distance, in the order a breadth-first search reaches them.
struct KHopNeighborhood {
	explicit KHopNeighborhood(ClientContext &context) : memory(context) {
	}

	void Add(int64_t vertex, int64_t distance) {
		if (vertices.size() == vertices.capacity()) {
			auto capacity = MaxValue<idx_t>(INITIAL_CAPACITY, 2 * vertices.capacity());
			memory.Resize(2 * capacity * sizeof(int64_t));
			vertices.reserve(capacity);
			hops.reserve(capacity);
		}
		vertices.push_back(vertex);
		hops.push_back(distance);
	}

	vector<int64_t> vertices;
	vector<int64_t> hops;

private:
	static constexpr idx_t INITIAL_CAPACITY = 64;
	//! The memory of vertices and hops, counted against memory_limit before they grow.
	DuckPGQMemoryReservation memory;
};

//! Breadth-first search from source that stops after k levels. A CSR without edges (an empty edge table) has no edges.
static void SearchKHops(ClientContext &context, InterruptChecker &interrupt, CSR &csr, int64_t source, int64_t k,
                        KHopNeighborhood &result) {
	result.Add(source, 0);
	if (!csr.initialized_e || k == 0) {
		return;
	}
	auto vertex_count = NumericCast<idx_t>(csr.vsize) - 2;
	DuckPGQMemoryReservation visited_memory(context);
	visited_memory.Reserve<uint64_t>(NumericCast<int64_t>((vertex_count + 63) / 64));
	DuckPGQBitmap visited(vertex_count);
	visited.set(NumericCast<idx_t>(source));
	// Vertices are appended level by level, so the frontier is the range of the last level.
	for (idx_t index = 0; index < result.vertices.size(); index++) {
		auto distance = result.hops[index];
		if (distance == k) {
			break;
		}
		auto vertex = result.vertices[index];
		interrupt.Step(1 + NumericCast<idx_t>(csr.v[vertex + 1] - csr.v[vertex]));
		for (int64_t edge = csr.v[vertex]; edge < csr.v[vertex + 1]; edge++) {
			auto neighbour = csr.e[NumericCast<idx_t>(edge)];
			if (visited.test(NumericCast<idx_t>(neighbour))) {
				continue;
			}
			visited.set(NumericCast<idx_t>(neighbour));
			result.Add(neighbour, distance + 1);
		}
	}
}

//! k_hop_neighborhood(csr_id, source rowid, k): every vertex that the source reaches over at most k edges of the
//! directed CSR, the source included, as a list of {vertex: rowid, hops: number of edges on a shortest path}.
static void KHopNeighborhoodFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<KHopNeighborhoodFunctionData>();
	auto &context = state.GetContext();
	auto duckpgq_state = GetDuckPGQState(context);
	auto csr = duckpgq_state->TryGetCSR(info.csr_id);

	auto source_values = args.data[1].Values<int64_t>();
	auto k_values = args.data[2].Values<int64_t>();
	auto writer = FlatVector::Writer<VectorListType<VectorStructType<int64_t, int64_t>>>(result, args.size());
	// One checker for all rows, so that many searches smaller than its check interval still add up to a check.
	InterruptChecker interrupt(context);
	for (idx_t row = 0; row < args.size(); row++) {
		auto source = source_values[row];
		auto k = k_values[row];
		if (!source.IsValid()) {
			throw InvalidInputException("k_hop_neighborhood: the source vertex does not exist");
		}
		if (!k.IsValid() || k.GetValue() < 0) {
			throw InvalidInputException("k_hop_neighborhood: k must be a non-negative number of hops");
		}
		// Checked after the arguments, so that a direct call reports a wrong argument before a wrong CSR id.
		if (!csr || !csr->initialized_v) {
			throw InvalidInputException("k_hop_neighborhood: CSR %d does not exist", info.csr_id);
		}
		auto vertex_count = NumericCast<int64_t>(csr->vsize) - 2;
		if (source.GetValue() < 0 || source.GetValue() >= vertex_count) {
			throw InvalidInputException("k_hop_neighborhood: source vertex %d is outside the vertex range",
			                            source.GetValue());
		}
		KHopNeighborhood neighborhood(context);
		SearchKHops(context, interrupt, *csr, source.GetValue(), k.GetValue(), neighborhood);
		idx_t index = 0;
		for (auto &element : writer.WriteList(neighborhood.vertices.size())) {
			element.WriteValue([&](auto &vertex_writer, auto &hops_writer) {
				vertex_writer.WriteValue(neighborhood.vertices[index]);
				hops_writer.WriteValue(neighborhood.hops[index]);
			});
			index++;
		}
	}
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterKHopNeighborhoodScalarFunction(ExtensionLoader &loader) {
	auto element_type = LogicalType::STRUCT({{"vertex", LogicalType::BIGINT}, {"hops", LogicalType::BIGINT}});
	ScalarFunction function("k_hop_neighborhood", {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT},
	                        LogicalType::LIST(element_type), KHopNeighborhoodFunction, KHopNeighborhoodBind);
	// An unknown source vertex and a negative k are reported as errors.
	function.SetFallible();
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(function);
}

} // namespace duckdb
