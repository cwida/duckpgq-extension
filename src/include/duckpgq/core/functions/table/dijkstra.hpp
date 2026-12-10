//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/dijkstra.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

//! dijkstra(graph, vertex_label, edge_label, weight_property, source_key): every vertex of the vertex table with the
//! length of the cheapest path to it from the source vertex, NULL when the source does not reach it.
class DijkstraFunction : public TableFunction {
public:
	DijkstraFunction()
	    : TableFunction("dijkstra",
	                    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
	                     LogicalType::ANY},
	                    nullptr, nullptr) {
		bind_replace = DijkstraBindReplace;
	}

	static unique_ptr<TableRef> DijkstraBindReplace(ClientContext &context, TableFunctionBindInput &input);
};

} // namespace duckdb
