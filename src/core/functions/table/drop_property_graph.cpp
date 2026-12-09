#include "duckpgq/core/functions/table/drop_property_graph.hpp"

#include "duckpgq/parser/parsed_data/drop_property_graph_info.hpp"
#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/parser/duckpgq_parser.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckdb/main/connection_manager.hpp"

namespace duckdb {

unique_ptr<FunctionData> DropPropertyGraphFunction::DropPropertyGraphBind(ClientContext &context,
                                                                          TableFunctionBindInput &,
                                                                          vector<LogicalType> &return_types,
                                                                          vector<Identifier> &names) {
	names.emplace_back("success");
	return_types.emplace_back(LogicalType::VARCHAR);
	auto duckpgq_state = GetDuckPGQState(context);

	// The bind data takes the statement: the connection's parse data is replaced by the next statement it plans.
	auto parse_data = std::move(duckpgq_state->parse_data);
	if (!parse_data) {
		return {};
	}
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

	if (!duckpgq_state->TryGetPropertyGraph(context, pg_info->GetQualifiedName())) {
		if (pg_info->missing_ok) {
			return; // Do nothing
		}
		throw BinderException("Property graph %s does not exist.", pg_info->GetQualifiedName().ToString());
	}

	for (auto &connection : ConnectionManager::Get(*context.db).GetConnectionList()) {
		auto local_state = connection->registered_state->Get<DuckPGQState>("duckpgq");
		if (!local_state) {
			continue;
		}
		local_state->registered_property_graphs.erase(pg_info->property_graph_name);
	}

	auto new_conn = make_shared_ptr<Connection>(*context.db);
	new_conn->Query("DELETE FROM __duckpgq_internal where property_graph = " +
	                DuckPGQSQL::StringLiteral(pg_info->property_graph_name));
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterDropPropertyGraphTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(DropPropertyGraphFunction());
}

} // namespace duckdb
