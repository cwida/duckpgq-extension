//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/alter_property_graph.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/parser/parser_extension.hpp"
#include <duckpgq/parser/parsed_data/alter_property_graph_info.hpp>

namespace duckdb {

//! Executes ALTER PROPERTY GRAPH. The bind checks the alteration against the registered graph; the execution applies it
//! again to the graph registered then, which a prepared statement may find changed, and replaces the stored definition,
//! like CREATE OR REPLACE does.
class AlterPropertyGraphFunction : public TableFunction {
public:
	AlterPropertyGraphFunction() {
		name = "alter_property_graph";
		bind = AlterPropertyGraphBind;
		init_global = AlterPropertyGraphInit;
		function = AlterPropertyGraphFunc;
	}

	struct AlterPropertyGraphBindData : public TableFunctionData {
		explicit AlterPropertyGraphBindData(unique_ptr<ParserExtensionParseData> parse_data_p)
		    : parse_data(std::move(parse_data_p)) {
		}
		//! The statement, owned so that a prepared statement can run after later statements.
		unique_ptr<ParserExtensionParseData> parse_data;

		const AlterPropertyGraphInfo &Info() const;
	};

	struct AlterPropertyGraphGlobalData : public GlobalTableFunctionState {
		AlterPropertyGraphGlobalData() = default;
	};

	static unique_ptr<FunctionData> AlterPropertyGraphBind(ClientContext &context, TableFunctionBindInput &input,
	                                                       vector<LogicalType> &return_types,
	                                                       vector<Identifier> &names);

	static unique_ptr<GlobalTableFunctionState> AlterPropertyGraphInit(ClientContext &context,
	                                                                   TableFunctionInitInput &input);

	static void AlterPropertyGraphFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output);
};

} // namespace duckdb
