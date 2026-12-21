//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/triangle_count.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {

// triangle_count(graph, vertex_label, edge_label): the key of each vertex and the number of triangles it belongs to,
// with the edges read without direction. The triangles of the graph are the sum of the counts divided by three.
class TriangleCountFunction : public TableFunction {
public:
	TriangleCountFunction()
	    : TableFunction("triangle_count", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr,
	                    nullptr) {
		bind_replace = TriangleCountBindReplace;
	}

	static unique_ptr<TableRef> TriangleCountBindReplace(ClientContext &context, TableFunctionBindInput &input);
};

} // namespace duckdb
