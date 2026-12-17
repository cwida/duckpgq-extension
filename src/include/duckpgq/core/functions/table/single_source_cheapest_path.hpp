//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/single_source_cheapest_path.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

//! name(graph, vertex_label, edge_label, weight_property, source_key): every vertex of the vertex table with the
//! length of the cheapest path to it from the source vertex, NULL when the source does not reach it. The distances
//! come from the scalar function of the same name.
class SingleSourceCheapestPathFunction : public TableFunction {
public:
	explicit SingleSourceCheapestPathFunction(Identifier name)
	    : TableFunction(std::move(name),
	                    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
	                     LogicalType::ANY},
	                    nullptr, nullptr) {
		bind_replace = SingleSourceCheapestPathBindReplace;
	}

	static unique_ptr<TableRef> SingleSourceCheapestPathBindReplace(ClientContext &context,
	                                                                TableFunctionBindInput &input);
};

} // namespace duckdb
