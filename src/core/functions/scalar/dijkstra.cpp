#include "duckpgq/common.hpp"
#include "duckpgq/core/functions/scalar/single_source_cheapest_path.hpp"
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/weighted_search.hpp>

namespace duckdb {

//! The distances from the source to every vertex it reaches: the weighted search with a zero estimate.
template <class T>
static void RunDijkstra(ClientContext &context, const CSR &csr, int64_t vertex_count, int64_t source,
                        const vector<T> &weights, SingleSourceCheapestPathState &state, vector<T> &dist) {
	CheckNonNegativeWeights(context, weights, "dijkstra");
	state.Allocate(vertex_count, dist);
	RunWeightedSearch(
	    context, csr, source, weights, dist, state.reached, "dijkstra", [](int64_t) { return T(0); },
	    [](int64_t, int64_t) {}, [](int64_t) { return false; });
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterDijkstraScalarFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(
	    CreateSingleSourceCheapestPathFunction("dijkstra", RunDijkstra<int64_t>, RunDijkstra<double>));
}

} // namespace duckdb
