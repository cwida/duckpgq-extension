#include "duckpgq/core/functions/table/k_core.hpp"
#include "duckdb/function/table_function.hpp"

#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef> KCoreFunction::KCoreBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	return CreateUndirectedAlgorithmQuery(context, input, "k_core", "core_number", "k_core");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterKCoreTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(KCoreFunction());
}

} // namespace duckdb
