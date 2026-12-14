#include "duckpgq/core/functions/table/leiden.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckpgq/core/functions/function_data/leiden_function_data.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

LeidenFunction::LeidenFunction()
    : TableFunction("leiden", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr, nullptr) {
	bind_replace = LeidenBindReplace;
	GetSignature().WithTypedKwargs("options",
	                               [](TypedKwargs &options) { options.Add("resolution", LogicalType::DOUBLE); });
}

unique_ptr<TableRef> LeidenFunction::LeidenBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	auto pg_name = StringValue::Get(input.inputs[0]);
	auto node_table = StringUtil::Lower(StringValue::Get(input.inputs[1]));
	auto edge_table = StringUtil::Lower(StringValue::Get(input.inputs[2]));

	Value resolution = Value::DOUBLE(1.0);
	auto entry = input.named_parameters.find("resolution");
	if (entry != input.named_parameters.end()) {
		resolution = entry->second.DefaultCastAs(LogicalType::DOUBLE);
		// Checked here as well as in the scalar bind: a NULL argument folds the scalar call to NULL before its bind
		LeidenFunctionData::CheckResolution(resolution);
	}

	auto edge_pg_entry = ValidateSourceNodeAndEdgeTable(context, pg_name, node_table, edge_table);

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto select_node = CreateSelectNode(edge_pg_entry, "leiden", "community", csr_id, resolution.ToSQLString());

	auto cte = CreateUndirectedCSRCTE(edge_pg_entry, select_node, csr_id);
	return CreateTableFunctionSubquery(std::move(select_node), std::move(cte), "csr_cte", "leiden");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterLeidenTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(LeidenFunction());
}

} // namespace duckdb
