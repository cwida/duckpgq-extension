#include "duckpgq/core/functions/table/graph_coloring.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef> GraphColoringFunction::GraphColoringBindReplace(ClientContext &context,
                                                                     TableFunctionBindInput &input) {
	return CreateUndirectedAlgorithmQuery(context, input, "graph_coloring", "color", "graph_coloring");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterGraphColoringTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(GraphColoringFunction());
}

} // namespace duckdb
