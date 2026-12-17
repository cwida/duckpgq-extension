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

	// The bind data takes the statement: the connection's parse data is replaced by the next statement it plans.
	auto parse_data = duckpgq_state->TakeParseData("drop_property_graph", "DROP PROPERTY GRAPH");
	auto &duckpgq_parse_data = parse_data->Cast<DuckPGQParseData>();
	auto &statement = duckpgq_parse_data.statement->Cast<DropStatement>();
	auto &info = statement.info->Cast<DropPropertyGraphInfo>();
	return make_uniq<DropPropertyGraphBindData>(std::move(parse_data), info);
}

unique_ptr<GlobalTableFunctionState> DropPropertyGraphFunction::DropPropertyGraphInit(ClientContext &,
                                                                                      TableFunctionInitInput &) {
	return make_uniq<DropPropertyGraphGlobalData>();
}

void DropPropertyGraphFunction::DropPropertyGraphFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &) {
	auto &bind_data = data_p.bind_data->Cast<DropPropertyGraphBindData>();

	auto pg_info = bind_data.drop_pg_info;
	auto duckpgq_state = GetDuckPGQState(context);

	auto property_graph = duckpgq_state->TryGetPropertyGraph(context, pg_info->GetQualifiedName());
	if (!property_graph) {
		if (pg_info->missing_ok) {
			return; // Do nothing
		}
		throw BinderException("Property graph %s does not exist.", pg_info->GetQualifiedName().ToString());
	}

	// Other connections and __duckpgq_internal lose the graph when the transaction commits.
	DuckPGQState::CheckPersistable(context, StatementType::DROP_STATEMENT);
	duckpgq_state->StagePropertyGraph(pg_info->property_graph_name, nullptr);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterDropPropertyGraphTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(DropPropertyGraphFunction());
}

} // namespace duckdb
