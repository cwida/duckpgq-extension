//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/leiden.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"

namespace duckdb {

class LeidenFunction : public TableFunction {
public:
	LeidenFunction();

	static unique_ptr<TableRef> LeidenBindReplace(ClientContext &context, TableFunctionBindInput &input);
};

} // namespace duckdb
