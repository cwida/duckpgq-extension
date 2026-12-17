//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/functions/tablefunctions/describe_property_graph.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {

//! describe_property_graph(graph): one row per element table of the graph, with its labels, keys and properties.
//! DESCRIBE PROPERTY GRAPH rewrites to it. The supported description of a graph, so that clients do not have to
//! read __duckpgq_internal.
class DescribePropertyGraphFunction : public TableFunction {
public:
	DescribePropertyGraphFunction()
	    : TableFunction("describe_property_graph", {LogicalType::VARCHAR}, nullptr, nullptr) {
		bind = DescribePropertyGraphBind;
		init_global = DescribePropertyGraphInit;
		function = DescribePropertyGraphFunc;
	}

	struct DescribePropertyGraphBindData : public TableFunctionData {
		vector<vector<Value>> rows;
	};

	struct DescribePropertyGraphGlobalData : public GlobalTableFunctionState {
		idx_t offset = 0;
	};

	static unique_ptr<FunctionData> DescribePropertyGraphBind(ClientContext &context, TableFunctionBindInput &input,
	                                                          vector<LogicalType> &return_types,
	                                                          vector<Identifier> &names);

	static unique_ptr<GlobalTableFunctionState> DescribePropertyGraphInit(ClientContext &context,
	                                                                      TableFunctionInitInput &input);

	static void DescribePropertyGraphFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output);
};

} // namespace duckdb
