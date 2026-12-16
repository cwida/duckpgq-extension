//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/label_propagation.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

class LabelPropagationFunction : public TableFunction {
public:
	LabelPropagationFunction();

	static unique_ptr<TableRef> LabelPropagationBindReplace(ClientContext &context, TableFunctionBindInput &input);
};

} // namespace duckdb
