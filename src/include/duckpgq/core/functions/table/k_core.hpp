//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/k_core.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {

// k_core(graph, vertex_label, edge_label): the key of each vertex and its core number, with the edges read without
// direction.
class KCoreFunction : public TableFunction {
public:
	KCoreFunction()
	    : TableFunction("k_core", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr,
	                    nullptr) {
		bind_replace = KCoreBindReplace;
	}

	static unique_ptr<TableRef> KCoreBindReplace(ClientContext &context, TableFunctionBindInput &input);
};

} // namespace duckdb
