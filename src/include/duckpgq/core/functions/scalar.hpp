#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

//! Result type of the reachoperator marker: one [dst, len] list per reached vertex
LogicalType ReachOperatorResultType();

struct CoreScalarFunctions {
	static void Register(ExtensionLoader &loader) {
		RegisterAStarScalarFunction(loader);
		RegisterBellmanFordScalarFunction(loader);
		RegisterCheapestPathLengthScalarFunction(loader);
		RegisterCSRCreationScalarFunctions(loader);
		RegisterCSRDeletionScalarFunction(loader);
		RegisterDijkstraScalarFunction(loader);
		RegisterGetCSRWTypeScalarFunction(loader);
		RegisterGraphColoringScalarFunction(loader);
		RegisterIterativeLengthScalarFunction(loader);
		RegisterIterativeLength2ScalarFunction(loader);
		RegisterIterativeLengthBidirectionalScalarFunction(loader);
		RegisterKCoreScalarFunction(loader);
		RegisterKHopNeighborhoodScalarFunction(loader);
		RegisterLocalClusteringCoefficientScalarFunction(loader);
		RegisterReachabilityScalarFunction(loader);
		RegisterShortestPathScalarFunction(loader);
		RegisterShortestPathOperatorScalarFunction(loader);
		RegisterReachOperatorScalarFunction(loader);
		RegisterIterativeLengthOperatorScalarFunction(loader);
		RegisterPushPullIterativeLengthOperatorScalarFunction(loader);
		RegisterWeaklyConnectedComponentScalarFunction(loader);
		RegisterPageRankScalarFunctions(loader);
		RegisterHITSScalarFunctions(loader);
		RegisterPathFindingStrategyScalarFunction(loader);
		RegisterCSRIndexScalarFunctions(loader);
		RegisterLeidenScalarFunction(loader);
		RegisterLabelPropagationScalarFunction(loader);
		RegisterStronglyConnectedComponentScalarFunction(loader);
		RegisterTriangleCountScalarFunction(loader);
	}

private:
	static void RegisterAStarScalarFunction(ExtensionLoader &loader);
	static void RegisterBellmanFordScalarFunction(ExtensionLoader &loader);
	static void RegisterCheapestPathLengthScalarFunction(ExtensionLoader &loader);
	static void RegisterCSRCreationScalarFunctions(ExtensionLoader &loader);
	static void RegisterCSRDeletionScalarFunction(ExtensionLoader &loader);
	static void RegisterDijkstraScalarFunction(ExtensionLoader &loader);
	static void RegisterGetCSRWTypeScalarFunction(ExtensionLoader &loader);
	static void RegisterGraphColoringScalarFunction(ExtensionLoader &loader);
	static void RegisterIterativeLengthScalarFunction(ExtensionLoader &loader);
	static void RegisterIterativeLength2ScalarFunction(ExtensionLoader &loader);
	static void RegisterIterativeLengthBidirectionalScalarFunction(ExtensionLoader &loader);
	static void RegisterKCoreScalarFunction(ExtensionLoader &loader);
	static void RegisterKHopNeighborhoodScalarFunction(ExtensionLoader &loader);
	static void RegisterLocalClusteringCoefficientScalarFunction(ExtensionLoader &loader);
	static void RegisterReachabilityScalarFunction(ExtensionLoader &loader);
	static void RegisterShortestPathScalarFunction(ExtensionLoader &loader);
	static void RegisterShortestPathOperatorScalarFunction(ExtensionLoader &loader);
	static void RegisterReachOperatorScalarFunction(ExtensionLoader &loader);
	static void RegisterIterativeLengthOperatorScalarFunction(ExtensionLoader &loader);
	static void RegisterPushPullIterativeLengthOperatorScalarFunction(ExtensionLoader &loader);
	static void RegisterWeaklyConnectedComponentScalarFunction(ExtensionLoader &loader);
	static void RegisterPageRankScalarFunctions(ExtensionLoader &loader);
	static void RegisterHITSScalarFunctions(ExtensionLoader &loader);
	static void RegisterPathFindingStrategyScalarFunction(ExtensionLoader &loader);
	static void RegisterCSRIndexScalarFunctions(ExtensionLoader &loader);
	static void RegisterLeidenScalarFunction(ExtensionLoader &loader);
	static void RegisterLabelPropagationScalarFunction(ExtensionLoader &loader);
	static void RegisterStronglyConnectedComponentScalarFunction(ExtensionLoader &loader);
	static void RegisterTriangleCountScalarFunction(ExtensionLoader &loader);
};

} // namespace duckdb
