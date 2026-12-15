//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/utils/weighted_csr.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/parser/property_graph_table.hpp"

namespace duckdb {

//! A numeric property of an element table: the column that exposes it and the type of that column.
struct NumericProperty {
	Identifier column;
	LogicalType type;
};

//! The property [property] of [table] (named [label] in messages), checked to be a number. [role] says what the
//! property is for ("weight", "coordinate"). Throws an InvalidInputException naming [function_name] otherwise.
NumericProperty GetNumericProperty(ClientContext &context, const char *function_name, const PropertyGraphTable &table,
                                   const string &label, const string &property, const char *role);

//! The CSR CTE of a search over weighted edges, as the table functions of the weighted searches build it.
struct WeightedCSR {
	unique_ptr<CommonTableExpressionInfo> cte;
	int32_t csr_id;
	//! Whether the weights are integers (BIGINT path lengths) rather than floating-point numbers (DOUBLE).
	bool integer_weights;
};

//! A directed CSR CTE over the edges of [edge_table] (named [edge_label] in messages) whose property
//! [weight_property] is not NULL, weighted by that property, with a CSR id from DuckPGQState::NextCSRId.
WeightedCSR CreateWeightedCSR(ClientContext &context, const char *function_name,
                              const shared_ptr<PropertyGraphTable> &edge_table, const string &edge_label,
                              const string &weight_property);

//! A scalar subquery for the rowid of the vertex of [vertex_table] whose [key] equals [key_value], NULL when there is
//! none.
string VertexRowidSQL(const PropertyGraphTable &vertex_table, const Identifier &key, const Value &key_value);

} // namespace duckdb
