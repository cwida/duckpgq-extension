#include "duckdb/common/random_engine.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/label_propagation_function_data.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/csr_vertex_values.hpp>
#include <duckpgq/core/utils/dense_numbering.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

#include <algorithm>
#include <numeric>

namespace duckdb {

// Label propagation (Raghavan, Albert and Kumara, "Near linear time algorithm to detect community structures in
// large-scale networks", Phys. Rev. E 76, 036106, 2007) on the undirected, unweighted graph of the CSR.
//
// Every vertex starts with a label of its own. A pass visits the vertices in a random order, and each vertex takes the
// label that most of its neighbours have; it keeps its own label when that is one of the most frequent, and otherwise
// draws one of them at random. Updates are asynchronous: a vertex sees the labels its neighbours took earlier in the
// same pass. Every change raises the number of edges whose endpoints share a label, so the passes end; they stop after
// a pass without a change, or after max_iterations passes with the labels as they are. Self loops are ignored.
//
// The visiting order and the tie-breaks come from a generator with a fixed seed, and a tie is broken by the rank of the
// label among the tied ones, not by the order of the neighbour list (which depends on the threads that built the CSR),
// so the result is the same for every run and thread count.
//
// The arrays are unsafe_vectors: every index into them is a vertex id of the CSR. Labels have the type ID, uint32_t
// when the graph has fewer than 2^32 vertices, which halves the memory the inner loop reads.

namespace {

//! An index below n drawn from random
idx_t RandomIndex(RandomEngine &random, idx_t n) {
	return NumericCast<idx_t>(random.NextRandomInteger64() % n);
}

template <class ID>
class LabelPropagation {
public:
	LabelPropagation(ClientContext &context, const int64_t *v, const vector<int64_t> &e, idx_t vertex_count,
	                 int64_t seed)
	    : context(context), v(v), e(e), vertex_count(vertex_count), random(seed), interrupt(context), memory(context) {
		idx_t max_degree = 0;
		for (idx_t u = 0; u < vertex_count; u++) {
			interrupt.Step();
			max_degree = MaxValue(max_degree, NumericCast<idx_t>(v[u + 1] - v[u]));
		}
		memory.Reserve((3 * vertex_count + 2 * max_degree) * sizeof(ID));
		label.resize(vertex_count);
		std::iota(label.begin(), label.end(), ID(0));
		order.resize(vertex_count);
		std::iota(order.begin(), order.end(), ID(0));
		count.resize(vertex_count, ID(0));
		touched.reserve(max_degree);
		tied.reserve(max_degree);
	}

	//! Runs passes until no label changes or max_iterations passes are done
	void Run(int64_t max_iterations) {
		for (int64_t pass = 0; pass < max_iterations; pass++) {
			if (!Pass()) {
				return;
			}
		}
	}

	//! Writes the communities, numbered in rowid order of their first vertex, to result
	void WriteCommunities(vector<int64_t> &result) {
		RenumberDensely(context, label.data(), vertex_count, vertex_count, result.data());
	}

private:
	//! One pass over the vertices in a new random order. Returns whether a label changed.
	bool Pass() {
		// Fisher-Yates shuffle
		for (idx_t i = vertex_count; i > 1; i--) {
			interrupt.Step();
			std::swap(order[i - 1], order[RandomIndex(random, i)]);
		}
		bool changed = false;
		for (auto u : order) {
			interrupt.Step(1 + NumericCast<idx_t>(v[u + 1] - v[u]));
			auto new_label = MostFrequentLabel(u);
			if (new_label != label[u]) {
				label[u] = new_label;
				changed = true;
			}
		}
		return changed;
	}

	//! The label vertex u takes: its own when that is among the most frequent labels of its neighbours (or it has
	//! none), otherwise one of the most frequent drawn at random
	ID MostFrequentLabel(ID u) {
		ID best_count = 0;
		for (auto i = v[u]; i < v[u + 1]; i++) {
			auto w = ID(e[NumericCast<idx_t>(i)]);
			if (w == u) {
				continue;
			}
			auto l = label[w];
			if (count[l] == 0) {
				touched.push_back(l);
			}
			best_count = MaxValue<ID>(best_count, ++count[l]);
		}
		auto own_count = count[label[u]];
		for (auto l : touched) {
			if (count[l] == best_count) {
				tied.push_back(l);
			}
			count[l] = 0;
		}
		touched.clear();

		auto result = label[u];
		if (own_count != best_count && !tied.empty()) {
			if (tied.size() == 1) {
				result = tied[0];
			} else {
				// The rank among the tied labels does not depend on the order of the neighbour list
				auto nth = tied.begin() + NumericCast<int64_t>(RandomIndex(random, tied.size()));
				std::nth_element(tied.begin(), nth, tied.end());
				result = *nth;
			}
		}
		tied.clear();
		return result;
	}

private:
	ClientContext &context;
	const int64_t *v;
	const vector<int64_t> &e;
	idx_t vertex_count;
	RandomEngine random;
	//! Counts the work of every loop over the vertices or edges, so that the query can be cancelled
	InterruptChecker interrupt;
	//! The memory of the arrays below, counted against memory_limit
	DuckPGQMemoryReservation memory;
	unsafe_vector<ID> label;
	unsafe_vector<ID> order;
	//! The number of neighbours with each label, zero outside MostFrequentLabel
	unsafe_vector<ID> count;
	//! The labels with a non-zero count
	unsafe_vector<ID> touched;
	//! The labels with the largest count
	unsafe_vector<ID> tied;
};

template <class ID>
void RunLabelPropagation(ClientContext &context, const int64_t *v, const vector<int64_t> &e, idx_t vertex_count,
                         const LabelPropagationFunctionData &info, vector<int64_t> &result) {
	LabelPropagation<ID> propagation(context, v, e, vertex_count, info.seed);
	propagation.Run(info.max_iterations);
	propagation.WriteCommunities(result);
}

void RunLabelPropagation(ClientContext &context, const int64_t *v, const vector<int64_t> &e, idx_t vertex_count,
                         const LabelPropagationFunctionData &info, vector<int64_t> &result) {
	D_ASSERT(result.size() == vertex_count);
	// The largest id is reserved for "no id" in RenumberDensely
	if (vertex_count < NumericLimits<uint32_t>::Maximum()) {
		RunLabelPropagation<uint32_t>(context, v, e, vertex_count, info, result);
	} else {
		RunLabelPropagation<idx_t>(context, v, e, vertex_count, info, result);
	}
}

} // namespace

static void LabelPropagationFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<LabelPropagationFunctionData>();
	auto &context = state.GetContext();

	auto &community = ComputeCSRVertexValues<int64_t>(
	    context, info.csr_id, "label_propagation",
	    [&](const int64_t *v, const vector<int64_t> &e, idx_t vertex_count, vector<int64_t> &values) {
		    RunLabelPropagation(context, v, e, vertex_count, info, values);
	    });
	LookUpVertexValues(args.data[1], args.size(), community, result);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterLabelPropagationScalarFunction(ExtensionLoader &loader) {
	ScalarFunction function(
	    "label_propagation", {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	    LogicalType::BIGINT, LabelPropagationFunction, LabelPropagationFunctionData::LabelPropagationBind);
	// A CSR id that is not a CSR of the query is reported as an error.
	function.SetFallible();
	loader.RegisterFunction(function);
}

} // namespace duckdb
