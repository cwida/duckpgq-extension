//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/leiden_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/memory_reservation.hpp"

namespace duckdb {

struct LeidenFunctionData final : FunctionData {
	ClientContext &context;
	int32_t csr_id;
	double resolution;
	std::mutex state_lock;
	bool computed;
	//! The community of every vertex, indexed by rowid
	vector<int64_t> community;
	//! The memory of community, counted against memory_limit
	DuckPGQMemoryReservation community_memory;

	static constexpr double DEFAULT_RESOLUTION = 1.0;

	LeidenFunctionData(ClientContext &context, int32_t csr_id, double resolution);
	//! The resolution as a double, or an InvalidInputException when it is not a positive finite number
	static double CheckResolution(const Value &resolution);
	static unique_ptr<FunctionData> LeidenBind(BindScalarFunctionInput &input);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
