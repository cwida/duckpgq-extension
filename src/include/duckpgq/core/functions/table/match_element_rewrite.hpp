//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_element_rewrite.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckpgq/parser/property_graph_table.hpp"
#include "duckpgq/parser/tableref/matchref.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

namespace duckdb {

struct CreatePropertyGraphInfo;

//! How an element variable of the MATCH is bound, as far as the functions and predicates on it are concerned.
struct PGQElementBinding {
	//! Bound to one element per match. The variable of a quantified edge is a group variable instead.
	bool singleton = true;
	//! On the optional side of an edge quantified with ?: bound to at most one element, NULL when it is unmatched.
	bool conditional = false;
};

//! The element variables an expression of one MATCH can name.
struct PGQElementScope {
	//! Element variable -> its element table
	const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables;
	const case_insensitive_map_t<PGQElementBinding> &element_bindings;
	const CreatePropertyGraphInfo &pg_table;
	//! Inside the WHERE of a quantified edge, that edge's variable, which there denotes one edge; empty elsewhere
	const string &local_edge;

	//! Whether variable is an element variable of the MATCH that denotes one element here: not a group variable, or
	//! the edge of the quantified WHERE it is used in.
	bool BindsOneElement(const string &variable) const;
};

//! The element table of the element variable that argument names, which must denote one element in scope; its name is
//! stored in variable. Throws a BinderException that starts with what (the function or predicate) otherwise.
const PropertyGraphTable &PGQSingletonElement(const ParsedExpression &argument, const PGQElementScope &scope,
                                              const string &what, string &variable);

//! A call of a path function (path_length, vertices, edges, element_id or path_cost) whose one argument is a path
//! variable.
struct PGQPathFunctionCall {
	//! The function name in lower case; empty when the expression is no such call.
	string function_name;
	//! The path variable as written in the call.
	string path_variable;
};

//! Recognises a call of a path function on one of [path_variables]. The rewrite pass rejects such a call outside the
//! COLUMNS clause and CheckNamedSubpath translates it inside, so both use this one definition.
PGQPathFunctionCall PGQGetPathFunctionCall(const ParsedExpression &expression,
                                           const case_insensitive_set_t &path_variables);

//! Rewrites ELEMENT_ID(<element variable>), MATCHNUM(), the predicates on element variables (PGQElementPredicate)
//! and bare element variables in every expression of match: the element WHERE clauses, the WHERE of quantified
//! subpaths, the COLUMNS clause and the graph pattern WHERE. A function of a path variable (path_length, vertices,
//! edges, element_id) is rejected outside the COLUMNS clause. element_tables maps each element variable to its element
//! table of pg_table; MATCHNUM() becomes matchnum_sql. Runs after the property references are resolved and before the
//! path translation consumes the element WHERE clauses.
void PGQRewriteMatchFunctions(ClientContext &context, MatchExpression &match,
                              const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &element_tables,
                              const CreatePropertyGraphInfo &pg_table, const string &matchnum_sql);

} // namespace duckdb
