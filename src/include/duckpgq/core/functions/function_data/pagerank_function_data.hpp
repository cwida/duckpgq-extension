//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/pagerank_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"

namespace duckdb {

struct PageRankFunctionData final : FunctionData {
	static constexpr double DEFAULT_DAMPING_FACTOR = 0.85;
	static constexpr double DEFAULT_CONVERGENCE_THRESHOLD = 1e-6;

	//! The CSR to rank. The ranks are computed per query and kept in DuckPGQState with the CSR.
	int32_t csr_id;
	//! The probability that the random walk follows an edge instead of restarting
	double damping_factor;
	//! The iteration stops when no rank changes by this much or more
	double convergence_threshold;

	PageRankFunctionData(int32_t csr_id, double damping_factor, double convergence_threshold);
	//! damping_factor as a double, or an InvalidInputException when it is not in [0, 1)
	static double CheckDampingFactor(const Value &damping_factor);
	//! convergence_threshold as a double, or an InvalidInputException when it is not a positive finite number
	static double CheckConvergenceThreshold(const Value &convergence_threshold);
	//! Binds pagerank(csr_id, vertex rowid[, damping_factor, convergence_threshold])
	static unique_ptr<FunctionData> PageRankBind(BindScalarFunctionInput &input);
	//! The name of the slot of the ranks: calls with other parameters over the same CSR have ranks of their own
	string SlotName() const;

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
