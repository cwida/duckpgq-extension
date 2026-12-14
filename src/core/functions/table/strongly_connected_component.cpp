#include "duckpgq/core/functions/table/strongly_connected_component.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef>
StronglyConnectedComponentFunction::StronglyConnectedComponentBindReplace(ClientContext &context,
                                                                          TableFunctionBindInput &input) {
	auto pg_name = StringUtil::Lower(StringValue::Get(input.inputs[0]));
	auto node_table = StringUtil::Lower(StringValue::Get(input.inputs[1]));
	auto edge_table = StringUtil::Lower(StringValue::Get(input.inputs[2]));

	auto duckpgq_state = GetDuckPGQState(context);
	auto pg_info = GetPropertyGraphInfo(duckpgq_state, pg_name);
	auto edge_pg_entry = ValidateSourceNodeAndEdgeTable(pg_info, node_table, edge_table);
	// The directed CSR numbers source and destination vertices by their own rowid, so a component is only
	// meaningful when both ends of the edge lie in the same vertex table
	if (edge_pg_entry->source_reference != edge_pg_entry->destination_reference) {
		throw InvalidInputException("strongly_connected_component requires an edge table whose source and "
		                            "destination are the same vertex table, but edge table %s connects %s to %s",
		                            edge_table, edge_pg_entry->source_reference.GetIdentifierName(),
		                            edge_pg_entry->destination_reference.GetIdentifierName());
	}

	auto csr_id = duckpgq_state->NextCSRId();
	auto select_node = CreateSelectNode(edge_pg_entry, "strongly_connected_component", "componentId", csr_id);

	return CreateTableFunctionSubquery(
	    std::move(select_node), CreateDirectedCSRCTE(edge_pg_entry, "src", "edge", "dst", csr_id), "csr_cte", "scc");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterStronglyConnectedComponentTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(StronglyConnectedComponentFunction());
}

} // namespace duckdb
