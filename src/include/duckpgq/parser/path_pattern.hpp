
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/parser/tableref.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckpgq/parser/path_reference.hpp"
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/subpath_element.hpp"

namespace duckdb {

class PathPattern {
public:
	unique_ptr<ParsedExpression> where_clause;
	vector<unique_ptr<PathReference>> path_elements;

	bool all = false;
	bool shortest = false;
	//! ANY CHEAPEST, a DuckPGQ extension: the path whose edges have the lowest total COST.
	bool cheapest = false;
	bool group = false;
	int32_t topk = false;

	PathPattern() = default;

	//! The path pattern as the grammar reads it: path variable, search prefix, path mode and the elements
	string ToString() const;

	unique_ptr<PathPattern> Copy();

	bool Equals(const PathPattern *other_p) const;

	void Serialize(Serializer &serializer) const;

	static unique_ptr<PathPattern> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
