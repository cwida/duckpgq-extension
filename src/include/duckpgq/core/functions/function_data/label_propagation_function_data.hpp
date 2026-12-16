//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/label_propagation_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"

namespace duckdb {

struct LabelPropagationFunctionData final : FunctionData {
	static constexpr int64_t DEFAULT_MAX_ITERATIONS = 10;
	static constexpr int64_t DEFAULT_SEED = 0;

	//! The CSR to partition. The communities are computed per query and kept in DuckPGQState with the CSR.
	int32_t csr_id;
	//! The largest number of passes over the vertices
	int64_t max_iterations;
	//! The seed of the visiting order and the tie-breaks
	int64_t seed;

	LabelPropagationFunctionData(int32_t csr_id, int64_t max_iterations, int64_t seed);
	//! max_iterations as an integer, or an InvalidInputException when it is not a positive integer
	static int64_t CheckMaxIterations(const Value &max_iterations);
	//! seed as an integer, or an InvalidInputException when it is not a non-negative integer
	static int64_t CheckSeed(const Value &seed);
	static unique_ptr<FunctionData> LabelPropagationBind(BindScalarFunctionInput &input);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
