#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

struct CoreTableFunctions {
	static void Register(ExtensionLoader &loader) {
		RegisterAStarTableFunction(loader);
		RegisterCreatePropertyGraphTableFunction(loader);
		RegisterMatchTableFunction(loader);
		RegisterDropPropertyGraphTableFunction(loader);
		RegisterDescribePropertyGraphTableFunction(loader);
		RegisterSingleSourceCheapestPathTableFunctions(loader);
		RegisterKCoreTableFunction(loader);
		RegisterGraphColoringTableFunction(loader);
		RegisterKHopNeighborhoodTableFunction(loader);
		RegisterLocalClusteringCoefficientTableFunction(loader);
		RegisterScanTableFunctions(loader);
		RegisterSummarizePropertyGraphTableFunction(loader);
		RegisterWeaklyConnectedComponentTableFunction(loader);
		RegisterPageRankTableFunctions(loader);
		RegisterHITSTableFunction(loader);
		RegisterLeidenTableFunction(loader);
		RegisterLabelPropagationTableFunction(loader);
		RegisterStronglyConnectedComponentTableFunction(loader);
		RegisterTriangleCountTableFunction(loader);
	}

private:
	static void RegisterAStarTableFunction(ExtensionLoader &loader);
	static void RegisterCreatePropertyGraphTableFunction(ExtensionLoader &loader);
	static void RegisterMatchTableFunction(ExtensionLoader &loader);
	static void RegisterDropPropertyGraphTableFunction(ExtensionLoader &loader);
	static void RegisterDescribePropertyGraphTableFunction(ExtensionLoader &loader);
	static void RegisterSingleSourceCheapestPathTableFunctions(ExtensionLoader &loader);
	static void RegisterKCoreTableFunction(ExtensionLoader &loader);
	static void RegisterGraphColoringTableFunction(ExtensionLoader &loader);
	static void RegisterKHopNeighborhoodTableFunction(ExtensionLoader &loader);
	static void RegisterLocalClusteringCoefficientTableFunction(ExtensionLoader &loader);
	static void RegisterScanTableFunctions(ExtensionLoader &loader);
	static void RegisterWeaklyConnectedComponentTableFunction(ExtensionLoader &loader);
	static void RegisterPageRankTableFunctions(ExtensionLoader &loader);
	static void RegisterHITSTableFunction(ExtensionLoader &loader);
	static void RegisterLeidenTableFunction(ExtensionLoader &loader);
	static void RegisterLabelPropagationTableFunction(ExtensionLoader &loader);
	static void RegisterStronglyConnectedComponentTableFunction(ExtensionLoader &loader);
	static void RegisterSummarizePropertyGraphTableFunction(ExtensionLoader &loader);
	static void RegisterTriangleCountTableFunction(ExtensionLoader &loader);
};

} // namespace duckdb
