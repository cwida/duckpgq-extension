
#pragma once

#include "duckdb/parser/parsed_expression.hpp"
#include "duckpgq/parser/path_reference.hpp"

namespace duckdb {

enum class PGQPathMode : uint8_t { NONE, WALK, SIMPLE, TRAIL, ACYCLIC };

class SubPath : public PathReference {
public:
	static constexpr const PGQPathReferenceType TYPE = PGQPathReferenceType::SUBPATH;

public:
	vector<unique_ptr<PathReference>> path_list;

	unique_ptr<ParsedExpression> where_clause;

	PGQPathMode path_mode;

	bool single_bind;
	int64_t lower, upper;
	//! Quantified with `?` (a questioned path primary): translated to a LEFT JOIN. {0,1} does not set it.
	bool optional;

	string path_variable;

	//! The COST of a quantified edge in an ANY CHEAPEST path pattern, a DuckPGQ extension; null without one.
	unique_ptr<ParsedExpression> cost;

public:
	explicit SubPath(PGQPathReferenceType path_reference_type) : PathReference(path_reference_type) {
		path_mode = PGQPathMode::NONE;
		single_bind = true;
		lower = 1;
		upper = 1;
		optional = false;
	}

	string ToString() const override;

	//! "p = " for the path variable p of a path pattern, empty without one
	string PathVariableToString() const;

	//! What a path pattern writes after its path variable and search prefix: the path mode, then one element pattern
	//! with its WHERE, COST and quantifier, or the element patterns of the path
	string PatternToString() const;

	unique_ptr<PathReference> Copy() override;

	bool Equals(const PathReference *other_p) const override;

	void Serialize(Serializer &serializer) const override;

	static unique_ptr<PathReference> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
