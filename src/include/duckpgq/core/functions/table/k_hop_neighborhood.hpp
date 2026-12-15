//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/k_hop_neighborhood.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

//! k_hop_neighborhood(graph, vertex_label, edge_label, source_key, k): the ego network of the source vertex, every
//! vertex that it reaches over at most k edges, with the number of edges on a shortest path to it.
class KHopNeighborhoodFunction : public TableFunction {
public:
	KHopNeighborhoodFunction()
	    : TableFunction(
	          "k_hop_neighborhood",
	          {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::ANY, LogicalType::BIGINT},
	          nullptr, nullptr) {
		bind_replace = KHopNeighborhoodBindReplace;
	}

	static unique_ptr<TableRef> KHopNeighborhoodBindReplace(ClientContext &context, TableFunctionBindInput &input);
};

} // namespace duckdb
