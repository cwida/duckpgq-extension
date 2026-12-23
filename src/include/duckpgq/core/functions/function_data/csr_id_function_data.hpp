//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/csr_id_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"

namespace duckdb {

//! The bind data of a kernel whose only bound argument is the CSR it reads. Its per-vertex results are computed per
//! query and kept in DuckPGQState with the CSR (ComputeCSRVertexValues), not here.
struct CSRIdFunctionData final : FunctionData {
	int32_t csr_id;

	explicit CSRIdFunctionData(int32_t csr_id);
	//! Checks and registers the CSR id of the first argument (BindCSRId)
	static unique_ptr<FunctionData> Bind(BindScalarFunctionInput &input);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
