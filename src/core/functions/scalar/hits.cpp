#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/function_data/hits_function_data.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/csr_vertex_values.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/memory_reservation.hpp>

namespace duckdb {

// HITS (Kleinberg, "Authoritative sources in a hyperlinked environment", J. ACM 46(5), 1999) on the directed,
// unweighted graph of the CSR. Every hub score starts at 1 / vertex_count. An iteration sets the authority of every
// vertex to the sum of the hub scores of the vertices that point to it, then the hub score of every vertex to the sum
// of the authorities it points to, and scales both to sum to 1, as networkx does. It stops when the hub scores changed
// by less than the tolerance in total, or after max_iterations iterations with the scores as they are. Scores that sum
// to 0 (a graph without edges) stay 0. A parallel edge counts as often as it occurs.
//
// The order of the neighbours of a vertex in the CSR depends on the threads that built it. Both updates therefore run
// over the predecessor lists built here, which hold the predecessors of a vertex in rowid order, so every score is a
// sum in the same order on every run and thread count.

namespace {

//! The two scores of a vertex, computed by one run
struct HITSScores {
	double hub;
	double authority;
};

//! Scales scores to sum to 1; scores that sum to 0 stay 0
void NormalizeScores(vector<double> &scores) {
	double sum = 0.0;
	for (auto score : scores) {
		sum += score;
	}
	if (sum == 0.0) {
		return;
	}
	for (auto &score : scores) {
		score /= sum;
	}
}

class HITS {
public:
	HITS(ClientContext &context, const int64_t *v, const vector<int64_t> &e, idx_t vertex_count)
	    : vertex_count(vertex_count), interrupt(context), memory(context) {
		// pred_offsets with its copy in BuildPredecessors, preds, and the three score arrays
		memory.Reserve((2 * (vertex_count + 1) + e.size()) * sizeof(int64_t) + 3 * vertex_count * sizeof(double));
		BuildPredecessors(v, e);
		hub.assign(vertex_count, 1.0 / static_cast<double>(vertex_count));
		next_hub.resize(vertex_count);
		authority.resize(vertex_count);
	}

	void Run(int64_t max_iterations, double tolerance) {
		for (int64_t iteration = 0; iteration < max_iterations; iteration++) {
			if (Iterate() < tolerance) {
				return;
			}
		}
	}

	void WriteScores(vector<HITSScores> &scores) const {
		for (idx_t i = 0; i < vertex_count; i++) {
			scores[i] = {hub[i], authority[i]};
		}
	}

private:
	//! Fills pred_offsets and preds, the predecessors of every vertex in rowid order, by a counting sort of the edges
	void BuildPredecessors(const int64_t *v, const vector<int64_t> &e) {
		pred_offsets.assign(vertex_count + 1, 0);
		preds.resize(e.size());
		for (auto dst : e) {
			pred_offsets[NumericCast<idx_t>(dst) + 1]++;
		}
		for (idx_t i = 0; i < vertex_count; i++) {
			pred_offsets[i + 1] += pred_offsets[i];
		}
		// next_free[dst] is where the next predecessor of dst goes; it starts as a copy of the offsets
		auto next_free = pred_offsets;
		for (idx_t src = 0; src < vertex_count; src++) {
			interrupt.Step(1 + NumericCast<idx_t>(v[src + 1] - v[src]));
			for (auto offset = v[src]; offset < v[src + 1]; offset++) {
				auto dst = NumericCast<idx_t>(e[NumericCast<idx_t>(offset)]);
				preds[NumericCast<idx_t>(next_free[dst]++)] = NumericCast<int64_t>(src);
			}
		}
	}

	//! One update of the authorities and the hub scores. Returns the total change of the hub scores.
	double Iterate() {
		interrupt.Step(2 * (vertex_count + preds.size()));
		for (idx_t dst = 0; dst < vertex_count; dst++) {
			double sum = 0.0;
			for (auto offset = pred_offsets[dst]; offset < pred_offsets[dst + 1]; offset++) {
				sum += hub[NumericCast<idx_t>(preds[NumericCast<idx_t>(offset)])];
			}
			authority[dst] = sum;
		}
		NormalizeScores(authority);

		std::fill(next_hub.begin(), next_hub.end(), 0.0);
		for (idx_t dst = 0; dst < vertex_count; dst++) {
			for (auto offset = pred_offsets[dst]; offset < pred_offsets[dst + 1]; offset++) {
				next_hub[NumericCast<idx_t>(preds[NumericCast<idx_t>(offset)])] += authority[dst];
			}
		}
		NormalizeScores(next_hub);

		double change = 0.0;
		for (idx_t i = 0; i < vertex_count; i++) {
			change += std::abs(next_hub[i] - hub[i]);
		}
		hub.swap(next_hub);
		return change;
	}

	idx_t vertex_count;
	InterruptChecker interrupt;
	//! The bytes of the arrays below, released when the run ends
	DuckPGQMemoryReservation memory;
	vector<int64_t> pred_offsets;
	vector<int64_t> preds;
	vector<double> hub;
	vector<double> next_hub;
	vector<double> authority;
};

//! The scores of every vertex of the CSR of the bind data, computed once per query and shared by both columns
const vector<HITSScores> &GetHITSScores(ExpressionState &state) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<HITSFunctionData>();
	auto &context = state.GetContext();
	return ComputeCSRVertexValues<HITSScores>(
	    context, info.csr_id, "hits", info.SlotName(),
	    [&](const int64_t *v, const vector<int64_t> &e, idx_t vertex_count, vector<HITSScores> &scores) {
		    if (vertex_count == 0) {
			    return;
		    }
		    HITS hits(context, v, e, vertex_count);
		    hits.Run(info.max_iterations, info.tolerance);
		    hits.WriteScores(scores);
	    });
}

void HITSHubFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	LookUpVertexValues<double>(args.data[1], args.size(), GetHITSScores(state), result,
	                           [](const HITSScores &scores) { return scores.hub; });
}

void HITSAuthorityFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	LookUpVertexValues<double>(args.data[1], args.size(), GetHITSScores(state), result,
	                           [](const HITSScores &scores) { return scores.authority; });
}

} // namespace

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterHITSScalarFunctions(ExtensionLoader &loader) {
	const vector<LogicalType> arguments {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT,
	                                     LogicalType::DOUBLE};
	for (auto &function :
	     {ScalarFunction("hits_hub", arguments, LogicalType::DOUBLE, HITSHubFunction, HITSFunctionData::HITSBind),
	      ScalarFunction("hits_authority", arguments, LogicalType::DOUBLE, HITSAuthorityFunction,
	                     HITSFunctionData::HITSBind)}) {
		auto registered = function;
		// A CSR id that is not a CSR of the query is reported as an error.
		registered.SetFallible();
		loader.RegisterFunction(registered);
	}
}

} // namespace duckdb
