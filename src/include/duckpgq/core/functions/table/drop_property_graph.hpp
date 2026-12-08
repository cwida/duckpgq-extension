//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/functions/tablefunctions/drop_property_graph.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/parser/parser_extension.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"

#include <duckpgq/parser/parsed_data/drop_property_graph_info.hpp>

namespace duckdb {

class DropPropertyGraphFunction : public TableFunction {
public:
	DropPropertyGraphFunction() {
		name = "drop_property_graph";
		bind = DropPropertyGraphBind;
		init_global = DropPropertyGraphInit;
		function = DropPropertyGraphFunc;
	}

	struct DropPropertyGraphBindData : TableFunctionData {
		DropPropertyGraphBindData(unique_ptr<ParserExtensionParseData> parse_data_p, DropPropertyGraphInfo &pg_info)
		    : parse_data(std::move(parse_data_p)), drop_pg_info(&pg_info) {
		}

		//! Owns the statement [drop_pg_info] points into, so a prepared statement can run after later statements.
		unique_ptr<ParserExtensionParseData> parse_data;
		DropPropertyGraphInfo *drop_pg_info;
	};

	struct DropPropertyGraphGlobalData : GlobalTableFunctionState {
		DropPropertyGraphGlobalData() = default;
	};

	static unique_ptr<FunctionData> DropPropertyGraphBind(ClientContext &context, TableFunctionBindInput &input,
	                                                      vector<LogicalType> &return_types, vector<Identifier> &names);

	static unique_ptr<GlobalTableFunctionState> DropPropertyGraphInit(ClientContext &context,
	                                                                  TableFunctionInitInput &input);

	static void DropPropertyGraphFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output);
};

} // namespace duckdb
