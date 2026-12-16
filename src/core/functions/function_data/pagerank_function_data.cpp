#include "duckpgq/core/functions/function_data/pagerank_function_data.hpp"

#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

PageRankFunctionData::PageRankFunctionData(int32_t csr_id) : csr_id(csr_id) {
}

unique_ptr<FunctionData> PageRankFunctionData::PageRankBind(BindScalarFunctionInput &input) {
	return make_uniq<PageRankFunctionData>(BindCSRId(input));
}

unique_ptr<FunctionData> PageRankFunctionData::Copy() const {
	return make_uniq<PageRankFunctionData>(csr_id);
}

bool PageRankFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<PageRankFunctionData>();
	return csr_id == other.csr_id;
}

} // namespace duckdb
