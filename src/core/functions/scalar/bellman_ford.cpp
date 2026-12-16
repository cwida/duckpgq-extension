#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/scalar/single_source_cheapest_path.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq/core/utils/weighted_search.hpp>

namespace duckdb {

//! An infinite weight breaks the search: inf + -inf is NaN, which no candidate improves on, and a distance of -inf
//! never improves again, so a negative cycle through it would go unnoticed.
template <class T>
static void CheckWeights(const vector<T> &weights) {
	if constexpr (std::is_floating_point<T>::value) {
		for (auto weight : weights) {
			if (!Value::IsFinite(weight)) {
				throw InvalidInputException("bellman_ford requires finite edge weights, found the weight %s",
				                            Value::DOUBLE(weight).ToString());
			}
		}
	}
}

//! Bellman-Ford from one source. Pass p relaxes the out-edges of the vertices whose distance improved in pass p - 1,
//! so after pass p every path of at most p edges is accounted for. Without a cycle of negative length reachable from
//! the source, no distance improves after pass vertex_count - 1; an improvement in pass vertex_count is such a cycle.
template <class T>
static void RunBellmanFord(ClientContext &context, const CSR &csr, int64_t vertex_count, int64_t source,
                           const vector<T> &weights, SingleSourceCheapestPathState &state, vector<T> &dist) {
	CheckWeights(weights);
	state.Allocate(vertex_count, dist);
	auto &reached = state.reached;
	// The worklists hold each vertex at most once, as `queued` marks the vertices they hold.
	DuckPGQMemoryReservation worklist_memory(context);
	worklist_memory.Reserve<int64_t>(2 * vertex_count);
	worklist_memory.Reserve(SingleSourceCheapestPathState::BitmapBytes(vertex_count));
	vector<int64_t> frontier;
	vector<int64_t> next;
	frontier.reserve(NumericCast<idx_t>(vertex_count));
	next.reserve(NumericCast<idx_t>(vertex_count));
	vector<bool> queued(vertex_count, false);
	InterruptChecker interrupt(context);

	reached[source] = true;
	queued[source] = true;
	next.push_back(source);
	for (int64_t pass = 0; !next.empty(); pass++) {
		if (pass == vertex_count) {
			throw InvalidInputException(
			    "bellman_ford: the source vertex reaches a cycle whose edge weights add up to less than zero");
		}
		interrupt.Step(next.size());
		std::swap(frontier, next);
		next.clear();
		for (auto vertex : frontier) {
			// A vertex that improves while it waits here is relaxed with its new distance and not queued again.
			queued[vertex] = false;
			for (int64_t index = csr.v[vertex]; index < csr.v[vertex + 1]; index++) {
				auto neighbour = csr.e[index];
				auto candidate = AddPathLength(dist[vertex], weights[index], "bellman_ford");
				if (reached[neighbour] && !(candidate < dist[neighbour])) {
					continue;
				}
				reached[neighbour] = true;
				dist[neighbour] = candidate;
				if (!queued[neighbour]) {
					queued[neighbour] = true;
					next.push_back(neighbour);
				}
			}
		}
	}
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterBellmanFordScalarFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(
	    CreateSingleSourceCheapestPathFunction("bellman_ford", RunBellmanFord<int64_t>, RunBellmanFord<double>));
}

} // namespace duckdb
