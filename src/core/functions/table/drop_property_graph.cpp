#include "duckpgq/core/functions/table/drop_property_graph.hpp"

#include "duckpgq/parser/parsed_data/drop_property_graph_info.hpp"
#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/parser/duckpgq_parser.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<FunctionData> DropPropertyGraphFunction::DropPropertyGraphBind(ClientContext &context,
                                                                          TableFunctionBindInput &,
                                                                          vector<LogicalType> &return_types,
                                                                          vector<Identifier> &names) {
	names.emplace_back("success");
	return_types.emplace_back(LogicalType::VARCHAR);
	auto duckpgq_state = GetDuckPGQState(context);

	auto duckpgq_parse_data = dynamic_cast<DuckPGQParseData *>(duckpgq_state->parse_data.get());

	if (!duckpgq_parse_data) {
		return {};
	}
	auto statement = dynamic_cast<DropStatement *>(duckpgq_parse_data->statement.get());
	auto info = dynamic_cast<DropPropertyGraphInfo *>(statement->info.get());
	return make_uniq<DropPropertyGraphBindData>(info);
}

unique_ptr<GlobalTableFunctionState> DropPropertyGraphFunction::DropPropertyGraphInit(ClientContext &,
                                                                                      TableFunctionInitInput &) {
	return make_uniq<DropPropertyGraphGlobalData>();
}

void DropPropertyGraphFunction::DropPropertyGraphFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &) {
	auto &bind_data = data_p.bind_data->Cast<DropPropertyGraphBindData>();

	auto pg_info = bind_data.drop_pg_info;
	auto duckpgq_state = GetDuckPGQState(context);

	if (!duckpgq_state->TryGetPropertyGraph(context, pg_info->GetQualifiedName())) {
		if (pg_info->missing_ok) {
			return; // Do nothing
		}
		throw BinderException("Property graph %s does not exist.", pg_info->GetQualifiedName().ToString());
	}

	// Other connections and __duckpgq_internal lose the graph when the transaction commits.
	duckpgq_state->StagePropertyGraph(pg_info->property_graph_name, nullptr);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterDropPropertyGraphTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(DropPropertyGraphFunction());
}

} // namespace duckdb
