//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/strongly_connected_component.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

//! strongly_connected_component(graph, vertex_label, edge_label) returns, for each vertex, the strongly connected
//! component it belongs to over the directed edges, identified by the lowest rowid among its members.
class StronglyConnectedComponentFunction : public TableFunction {
public:
	StronglyConnectedComponentFunction()
	    : TableFunction("strongly_connected_component",
	                    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr, nullptr) {
		bind_replace = StronglyConnectedComponentBindReplace;
	}

	static unique_ptr<TableRef> StronglyConnectedComponentBindReplace(ClientContext &context,
	                                                                  TableFunctionBindInput &input);
};

} // namespace duckdb
