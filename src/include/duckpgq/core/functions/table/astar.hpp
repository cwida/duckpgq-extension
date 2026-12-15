//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/astar.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

//! astar(graph, vertex_label, edge_label, weight_property, x_property, y_property, source_key, target_key): one row
//! with the length of the cheapest path from the source to the target vertex and the keys of its vertices, both NULL
//! when there is none. The search is guided by the straight-line distance to the target in the plane of the two
//! coordinate properties of the vertex table.
class AStarFunction : public TableFunction {
public:
	AStarFunction()
	    : TableFunction("astar",
	                    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
	                     LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::ANY, LogicalType::ANY},
	                    nullptr, nullptr) {
		bind_replace = AStarBindReplace;
	}

	static unique_ptr<TableRef> AStarBindReplace(ClientContext &context, TableFunctionBindInput &input);
};

} // namespace duckdb
