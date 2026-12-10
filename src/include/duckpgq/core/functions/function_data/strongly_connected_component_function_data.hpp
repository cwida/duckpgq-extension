//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/strongly_connected_component_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"

namespace duckdb {

struct StronglyConnectedComponentFunctionData final : FunctionData {
	ClientContext &context;
	int32_t csr_id;
	//! Guards computed and component
	std::mutex scc_lock;
	bool computed;
	//! component[v] is the lowest vertex id of the strongly connected component of v
	vector<int64_t> component;

	StronglyConnectedComponentFunctionData(ClientContext &context, int32_t csr_id);

	static unique_ptr<FunctionData> StronglyConnectedComponentBind(BindScalarFunctionInput &input);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
