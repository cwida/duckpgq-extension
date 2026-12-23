//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/hits.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

// hits(graph, vertex_label, edge_label [, max_iterations := ..., tolerance := ...]): the key of each vertex with its
// HITS hub and authority scores
class HITSFunction : public TableFunction {
public:
	HITSFunction();

	static unique_ptr<TableRef> HITSBindReplace(ClientContext &context, TableFunctionBindInput &input);
};

} // namespace duckdb
