#include "duckpgq/core/functions/table/weakly_connected_component.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

// The union-find joins both ends of an edge, so one direction of every edge is enough: the directed CSR, which
// needs neither the reverse edges nor their deduplication
unique_ptr<TableRef>
WeaklyConnectedComponentFunction::WeaklyConnectedComponentBindReplace(ClientContext &context,
                                                                      TableFunctionBindInput &input) {
	return CreateDirectedAlgorithmQuery(context, input, "weakly_connected_component", "componentId", "wcc");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterWeaklyConnectedComponentTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(WeaklyConnectedComponentFunction());
}

} // namespace duckdb
