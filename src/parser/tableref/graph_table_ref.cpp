#include "duckpgq/parser/tableref/graph_table_ref.hpp"

#include "duckdb/parser/expression/function_expression.hpp"

namespace duckdb {

GraphTableRef::GraphTableRef() {
	function = make_uniq<FunctionExpression>(Identifier(FUNCTION_NAME), vector<unique_ptr<ParsedExpression>>());
}

GraphTableRef::GraphTableRef(unique_ptr<MatchExpression> match) : GraphTableRef() {
	bind_info = make_shared_ptr<DuckPGQMatchInfo>(std::move(match));
}

const MatchExpression &GraphTableRef::Match() const {
	return *bind_info->Cast<DuckPGQMatchInfo>().match;
}

string GraphTableRef::ToString() const {
	return BaseToString(Match().ToString(), column_name_alias);
}

bool GraphTableRef::Equals(const TableRef &other_p) const {
	// TableFunctionRef::Equals compares bind_info by address; two clauses are equal when their patterns are
	if (!TableRef::Equals(other_p)) { // NOLINT(bugprone-parent-virtual-call)
		return false;
	}
	auto other = dynamic_cast<const GraphTableRef *>(&other_p);
	return other && column_name_alias == other->column_name_alias && Match().Equals(other->Match());
}

unique_ptr<TableRef> GraphTableRef::Copy() {
	auto copy = unique_ptr<GraphTableRef>(new GraphTableRef());
	// The pattern is shared, as TableFunctionRef shares its bind_info: the bind rewrites a copy of it.
	copy->bind_info = bind_info;
	copy->column_name_alias = column_name_alias;
	CopyProperties(*copy);
	return std::move(copy);
}

} // namespace duckdb
