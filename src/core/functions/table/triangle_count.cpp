#include "duckpgq/core/functions/table/triangle_count.hpp"
#include "duckdb/function/table_function.hpp"

#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef> TriangleCountFunction::TriangleCountBindReplace(ClientContext &context,
                                                                     TableFunctionBindInput &input) {
	return CreateUndirectedAlgorithmQuery(context, input, "triangle_count", "triangles", "triangle_count");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterTriangleCountTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(TriangleCountFunction());
}

} // namespace duckdb
