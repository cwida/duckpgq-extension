//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_path_finding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/core/functions/table/match.hpp"

namespace duckdb {

//! The name of the CTE that computes the first searched edge of a named path; those of further edges append a number.
constexpr const char *PGQ_SHORTEST_PATH_CTE = "shortest_path_cte";

//! Throws unless every column [expression] references is a column of the quantified edge [edge_binding] (or
//! unqualified); [clause] names the expression in the error ("WHERE clause", "COST").
void PGQCheckQuantifiedEdgeRefs(ParsedExpression &expression, const string &edge_binding, const string &clause);

//! The rowids of the elements of a named path in order: vertex, edge, vertex and so on. A searched edge (quantified
//! with an upper bound above 1) contributes the list of its shortest-path CTE, which runs from the vertex before it
//! to the vertex after it; every other element is a rowid column.
class PGQPathRowids {
public:
	//! Appends the rowid column of the next element.
	void AppendRowid(unique_ptr<ParsedExpression> rowid);
	//! Appends the path list of a searched edge, which starts with the vertex appended last.
	void AppendSearchedPath(unique_ptr<ParsedExpression> path);
	//! Whether no edge of the path is searched, so that TakeRowidColumns gives every element of the path.
	bool IsFixedLength() const {
		return lists.empty();
	}
	//! The rowid columns of a fixed-length path, in order; valid only when IsFixedLength.
	vector<unique_ptr<ParsedExpression>> TakeRowidColumns();
	//! The list of all rowids of the path.
	unique_ptr<ParsedExpression> TakeList();

private:
	//! Moves the rowid columns appended since the last list into a list_value.
	void FlushRowids();

	//! The parts of the path up to the last searched edge, each a list.
	vector<unique_ptr<ParsedExpression>> lists;
	//! The rowid columns after the last searched edge.
	vector<unique_ptr<ParsedExpression>> rowids;
};

//! A list of rowids, BIGINT[] also when [rowids] is empty.
unique_ptr<ParsedExpression> PGQRowidList(vector<unique_ptr<ParsedExpression>> rowids);

} // namespace duckdb
