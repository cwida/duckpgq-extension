//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/function_data/cheapest_path_length_function_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

static constexpr const char *CHEAPEST_PATH_LENGTH = "cheapest_path_length";

struct CheapestPathLengthFunctionData final : FunctionData {
	int32_t csr_id;
	//! Whether the CSR holds integer weights (BIGINT lengths) rather than floating-point ones (DOUBLE)
	bool integer_weights;
	//! Whether a negative weight is an error. The search of ANY CHEAPEST requires non-negative costs; the four-argument
	//! form keeps accepting negative weights.
	bool non_negative_weights;

	CheapestPathLengthFunctionData(int32_t csr_id, bool integer_weights, bool non_negative_weights)
	    : csr_id(csr_id), integer_weights(integer_weights), non_negative_weights(non_negative_weights) {
	}
	//! What the errors of the search name: the five-argument form is the search of ANY CHEAPEST, whose weights are the
	//! COST the user wrote.
	const char *ErrorName() const {
		return non_negative_weights ? "ANY CHEAPEST" : CHEAPEST_PATH_LENGTH;
	}
	const char *WeightName() const {
		return non_negative_weights ? "cost" : "weight";
	}
	//! cheapest_path_length(csr_id, vertex_count, source, destination): the weight type is that of a CSR built before
	//! the query.
	static unique_ptr<FunctionData> CheapestPathLengthBind(BindScalarFunctionInput &input);
	//! cheapest_path_length(csr_id, vertex_count, source, destination, integer_weights): the CSR may be built by the
	//! same query, so the weight type is the constant last argument.
	static unique_ptr<FunctionData> CheapestPathLengthTypedBind(BindScalarFunctionInput &input);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

} // namespace duckdb
