//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/weakly_connected_component_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"

namespace duckdb {

struct WeaklyConnectedComponentFunctionData final : FunctionData {
	//! The CSR to split into components. The components are computed per query and kept in DuckPGQState with the CSR.
	int32_t csr_id;

	explicit WeaklyConnectedComponentFunctionData(int32_t csr_id);

	static unique_ptr<FunctionData> WeaklyConnectedComponentBind(BindScalarFunctionInput &input);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
