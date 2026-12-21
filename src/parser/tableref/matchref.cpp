#include "duckpgq/parser/tableref/matchref.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/parser/qualified_name.hpp"

namespace duckdb {

string MatchExpression::ToString() const {
	auto graph_name = QualifiedName(Identifier(pg_catalog), Identifier(pg_schema), Identifier(pg_name));
	string result = "GRAPH_TABLE (" + graph_name.ToString() + " MATCH ";
	for (idx_t i = 0; i < path_patterns.size(); i++) {
		if (i > 0) {
			result += ", ";
		}
		result += path_patterns[i]->ToString();
	}
	if (where_clause) {
		result += " WHERE " + where_clause->ToString();
	}
	// Without COLUMNS the grammar lists the named vertices as stars; a pattern without one has no columns to list.
	if (!column_list.empty()) {
		result += " COLUMNS (";
		for (idx_t i = 0; i < column_list.size(); i++) {
			if (i > 0) {
				result += ", ";
			}
			result += column_list[i]->ToString();
			if (!column_list[i]->GetAlias().empty()) {
				result += " AS " + SQLIdentifier::ToString(column_list[i]->GetAlias());
			}
		}
		result += ")";
	}
	return result + ")";
}

bool MatchExpression::Equals(const BaseExpression &other_p) const {
	if (!ParsedExpression::Equals(other_p)) {
		return false;
	}

	auto &other = other_p.Cast<MatchExpression>();
	if (pg_name != other.pg_name || pg_catalog != other.pg_catalog || pg_schema != other.pg_schema) {
		return false;
	}

	if (alias != other.alias) {
		return false;
	}

	if (path_patterns.size() != other.path_patterns.size()) {
		return false;
	}

	// path_list
	for (idx_t i = 0; i < path_patterns.size(); i++) {
		if (!path_patterns[i]->Equals(other.path_patterns[i].get())) {
			return false;
		}
	}

	if (column_list.size() != other.column_list.size()) {
		return false;
	}

	// columns, with the names they are exposed under
	for (idx_t i = 0; i < column_list.size(); i++) {
		if (!ParsedExpression::Equals(column_list[i], other.column_list[i]) ||
		    column_list[i]->GetAlias() != other.column_list[i]->GetAlias()) {
			return false;
		}
	}

	// where clause
	if (where_clause && other.where_clause.get()) {
		if (!ParsedExpression::Equals(where_clause, other.where_clause)) {
			return false;
		}
	}
	if ((where_clause && !other.where_clause.get()) || (!where_clause && other.where_clause.get())) {
		return false;
	}

	return true;
}

unique_ptr<ParsedExpression> MatchExpression::Copy() const {
	auto copy = make_uniq<MatchExpression>();
	copy->pg_name = pg_name;
	copy->pg_catalog = pg_catalog;
	copy->pg_schema = pg_schema;
	copy->alias = alias;

	for (auto &path : path_patterns) {
		copy->path_patterns.push_back(path->Copy());
	}

	for (auto &column : column_list) {
		copy->column_list.push_back(column->Copy());
	}

	copy->where_clause = where_clause ? where_clause->Copy() : nullptr;

	return std::move(copy);
}

void MatchExpression::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "pg_name", pg_name);
	serializer.WriteProperty(101, "alias", alias);
	serializer.WriteProperty(102, "path_patterns", path_patterns);
	serializer.WriteProperty(103, "column_list", column_list);
	serializer.WriteProperty(104, "where_clause", where_clause);
	serializer.WriteProperty(105, "pg_catalog", pg_catalog);
	serializer.WriteProperty(106, "pg_schema", pg_schema);
}

unique_ptr<ParsedExpression> MatchExpression::Deserialize(Deserializer &deserializer) {
	auto result = make_uniq<MatchExpression>();

	deserializer.ReadProperty(100, "pg_name", result->pg_name);
	deserializer.ReadProperty(101, "alias", result->alias);
	deserializer.ReadProperty(102, "path_patterns", result->path_patterns);
	deserializer.ReadProperty(103, "column_list", result->column_list);
	deserializer.ReadProperty(104, "where_clause", result->where_clause);
	deserializer.ReadPropertyWithDefault(105, "pg_catalog", result->pg_catalog);
	deserializer.ReadPropertyWithDefault(106, "pg_schema", result->pg_schema);
	return std::move(result);
}

} // namespace duckdb
