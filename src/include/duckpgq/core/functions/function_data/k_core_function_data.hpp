//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/k_core_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"

namespace duckdb {

struct KCoreFunctionData final : FunctionData {
	//! The CSR to decompose. The core numbers are computed per query and kept in DuckPGQState with the CSR.
	int32_t csr_id;

	explicit KCoreFunctionData(int32_t csr_id);
	static unique_ptr<FunctionData> KCoreBind(BindScalarFunctionInput &input);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
