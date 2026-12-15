//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/graph_coloring_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"

namespace duckdb {

struct GraphColoringFunctionData final : FunctionData {
	//! The CSR to colour. The colours are computed per query and kept in DuckPGQState with the CSR.
	int32_t csr_id;

	explicit GraphColoringFunctionData(int32_t csr_id);
	static unique_ptr<FunctionData> GraphColoringBind(BindScalarFunctionInput &input);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
