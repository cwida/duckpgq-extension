//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/parser/element_predicate.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

//! The functions the grammar turns the predicates on element variables into (SQL/PGQ 8.2 to 8.4). The GRAPH_TABLE
//! translation replaces each call by a condition over the tables of its variables (PGQRewriteElementPredicate);
//! outside GRAPH_TABLE no function of these names exists. ALL_DIFFERENT, SAME and PROPERTY_EXISTS (8.5, 8.6, 8.8) need
//! no grammar and keep their names.
struct PGQElementPredicate {
	//! x IS DIRECTED: __pgq_is_directed(x)
	static constexpr const char *IS_DIRECTED = "__pgq_is_directed";
	//! x IS LABELED A|B: __pgq_is_labeled(x, 'A', 'B')
	static constexpr const char *IS_LABELED = "__pgq_is_labeled";
	//! v IS SOURCE OF e: __pgq_is_source_of(v, e)
	static constexpr const char *IS_SOURCE_OF = "__pgq_is_source_of";
	//! v IS DESTINATION OF e: __pgq_is_destination_of(v, e)
	static constexpr const char *IS_DESTINATION_OF = "__pgq_is_destination_of";
	//! ALL_DIFFERENT(x, y, ...)
	static constexpr const char *ALL_DIFFERENT = "all_different";
	//! SAME(x, y, ...)
	static constexpr const char *SAME = "same";
	//! PROPERTY_EXISTS(x, name)
	static constexpr const char *PROPERTY_EXISTS = "property_exists";
};

} // namespace duckdb
