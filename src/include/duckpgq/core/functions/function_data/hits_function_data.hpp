//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/hits_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"

namespace duckdb {

//! The bind data of hits_hub and hits_authority, which read the two scores of one HITS run
struct HITSFunctionData final : FunctionData {
	static constexpr int64_t DEFAULT_MAX_ITERATIONS = 100;
	static constexpr double DEFAULT_TOLERANCE = 1e-8;

	//! The CSR to score. The scores are computed per query and kept in DuckPGQState with the CSR.
	int32_t csr_id;
	//! The largest number of iterations
	int64_t max_iterations;
	//! The iteration stops when the hub scores change by less than this in total
	double tolerance;

	HITSFunctionData(int32_t csr_id, int64_t max_iterations, double tolerance);
	//! max_iterations as an integer, or an InvalidInputException when it is not a positive integer
	static int64_t CheckMaxIterations(const Value &max_iterations);
	//! tolerance as a double, or an InvalidInputException when it is not a finite, non-negative number
	static double CheckTolerance(const Value &tolerance);
	static unique_ptr<FunctionData> HITSBind(BindScalarFunctionInput &input);
	//! The name of the slot of the scores: a run with other parameters has a slot of its own
	string SlotName() const;

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
