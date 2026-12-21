#include "duckpgq/core/functions/table/local_clustering_coefficient.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckpgq_extension.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"

#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/tableref/subqueryref.hpp>
#include <duckpgq/core/functions/table.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>

namespace duckdb {

// Main binding function
unique_ptr<TableRef>
LocalClusteringCoefficientFunction::LocalClusteringCoefficientBindReplace(ClientContext &context,
                                                                          TableFunctionBindInput &input) {
	return CreateUndirectedAlgorithmQuery(context, input, "local_clustering_coefficient",
	                                      "local_clustering_coefficient", "lcc");
}
//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterLocalClusteringCoefficientTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(LocalClusteringCoefficientFunction());
}

} // namespace duckdb
