#include "duckpgq/core/functions/table/strongly_connected_component.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef>
StronglyConnectedComponentFunction::StronglyConnectedComponentBindReplace(ClientContext &context,
                                                                          TableFunctionBindInput &input) {
	return CreateDirectedAlgorithmQuery(context, input, "strongly_connected_component", "componentId", "scc");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterStronglyConnectedComponentTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(StronglyConnectedComponentFunction());
}

} // namespace duckdb
