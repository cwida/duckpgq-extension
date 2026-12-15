#include "duckpgq/core/functions/table/k_hop_neighborhood.hpp"
#include "duckdb/function/table_function.hpp"

#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/compressed_sparse_row.hpp>
#include <duckpgq/core/utils/duckpgq_sql.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>

namespace duckdb {

unique_ptr<TableRef> KHopNeighborhoodFunction::KHopNeighborhoodBindReplace(ClientContext &context,
                                                                           TableFunctionBindInput &input) {
	static constexpr idx_t SOURCE_INDEX = 3;
	auto &source_key = input.inputs[SOURCE_INDEX];
	auto &k = input.inputs[4];
	if (k.IsNull() || k.GetValue<int64_t>() < 0) {
		throw InvalidInputException("k_hop_neighborhood: k must be a non-negative number of hops");
	}
	auto edge_pg_entry = ValidateSingleSourceEdgeTable(context, input, "k_hop_neighborhood", SOURCE_INDEX);

	auto csr_id = GetDuckPGQState(context)->NextCSRId();
	auto cte = CreateDirectedCSRCTE(edge_pg_entry, "src", "edge", "dst", csr_id);

	// One call answers the whole neighbourhood as a list, which is unnested and joined back to the vertex keys.
	auto &vertex_table = *edge_pg_entry->source_pg_table;
	auto &key = edge_pg_entry->source_pk[0];
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(key, string("__v")) << ", "
	      << DuckPGQSQL::Column(string("hops"), string("__n")) << " FROM (SELECT unnest(k_hop_neighborhood(" << csr_id
	      << ", " << SourceVertexRowidSQL(vertex_table, key, source_key) << ", add(" << k.GetValue<int64_t>() << ", "
	      << DuckPGQSQL::Column(string("temp"), string("__x")) << ")), recursive := true) FROM "
	      << DuckPGQSQL::CSRCountTableRef("csr_cte", "__x") << ") AS __n JOIN "
	      << DuckPGQSQL::TableRef(vertex_table, string("__v")) << " ON "
	      << DuckPGQSQL::Column(string("rowid"), string("__v")) << " = "
	      << DuckPGQSQL::Column(string("vertex"), string("__n"));
	auto select_statement = DuckPGQSQL::ParseSelect(query.str());
	auto select_node = unique_ptr_cast<QueryNode, SelectNode>(std::move(select_statement->node));

	return CreateTableFunctionSubquery(std::move(select_node), std::move(cte), "csr_cte", "k_hop_neighborhood");
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterKHopNeighborhoodTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(KHopNeighborhoodFunction());
}

} // namespace duckdb
