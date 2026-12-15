//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/graph_coloring.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

class GraphColoringFunction : public TableFunction {
public:
	GraphColoringFunction()
	    : TableFunction("graph_coloring", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr,
	                    nullptr) {
		bind_replace = GraphColoringBindReplace;
	}

	static unique_ptr<TableRef> GraphColoringBindReplace(ClientContext &context, TableFunctionBindInput &input);
};

} // namespace duckdb
