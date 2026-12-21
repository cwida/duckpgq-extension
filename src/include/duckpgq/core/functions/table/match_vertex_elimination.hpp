//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/functions/table/match_vertex_elimination.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/core/functions/table/match.hpp"

namespace duckdb {

class ClientContext;
class TableCatalogEntry;

//! Vertex-join elimination: a vertex table that is only joined to prove that the edge endpoints exist, and whose key
//! is unique, contributes nothing to the result. The edges incident to the vertex are joined to each other on their
//! key columns instead, references to the vertex key are redirected to one of the edge keys, and the vertex table is
//! left out of the FROM clause. CREATE PROPERTY GRAPH verifies that every edge key references a vertex row, which is
//! what makes the join redundant; an edge made incomplete by later modifications is no longer dropped. A vertex is
//! only eliminated when every reference to it is to its key, it is not a path-finding endpoint or label-inheritance
//! check, all incident edges use the same key columns, and the key has a PRIMARY KEY or UNIQUE constraint.
class VertexEliminationPlanner {
public:
	static constexpr const char *SETTING_NAME = "duckpgq_vertex_join_elimination";

	//! graph_verified: CREATE PROPERTY GRAPH verified that every edge key references a vertex row; without it the
	//! vertex joins are kept.
	VertexEliminationPlanner(ClientContext &context, VertexJoinMap &vertex_joins,
	                         const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
	                         bool graph_verified);

	//! Decide which vertex variables are eliminated, looking at every expression of the translated query.
	void Plan(const vector<unique_ptr<ParsedExpression>> &column_list,
	          const vector<unique_ptr<ParsedExpression>> &conditions);
	bool IsEliminated(const string &vertex_alias) const;
	//! Replace references to the key of an eliminated vertex by the representative edge key column. Unaliased
	//! references in the COLUMNS list keep their output name.
	void RewriteReferences(vector<unique_ptr<ParsedExpression>> &column_list,
	                       vector<unique_ptr<ParsedExpression>> &conditions);
	//! Append the vertex-edge join conditions. For an eliminated vertex the incident edges are joined to each other
	//! on their key columns, guarded by IS NOT NULL on the representative key when the column is nullable.
	void EmitJoinConditions(vector<unique_ptr<ParsedExpression>> &conditions);

private:
	struct EliminatedVertex {
		string representative_alias;
		//! vertex key column -> column of representative_alias that replaces it
		case_insensitive_map_t<Identifier> representative_column;
		//! vertex key column -> its name in the catalog, which is what the result column was called before
		case_insensitive_map_t<Identifier> output_name;
		//! vertex key column -> type to cast the replacement to, when the edge column type differs
		case_insensitive_map_t<LogicalType> cast_type;
		//! vertex key column -> whether the replacement column can be NULL
		case_insensitive_set_t nullable_keys;
	};

	void CollectReferences(const ParsedExpression &expression);
	void Disqualify(const string &vertex_alias);
	void DisqualifyAll();
	bool IsVertexKey(const VertexJoinInfo &info, const Identifier &column) const;
	bool TableHasColumn(const string &vertex_alias, const Identifier &column);
	optional_ptr<TableCatalogEntry> LookupTable(const PropertyGraphTable &table);
	bool TryPlanVertex(const string &vertex_alias, const VertexJoinInfo &info, EliminatedVertex &result);
	void RewriteExpression(unique_ptr<ParsedExpression> &expression, bool preserve_name);

	static bool SameKeySet(const vector<Identifier> &left, const vector<Identifier> &right);
	static idx_t KeyPosition(const vector<Identifier> &keys, const Identifier &key);
	static bool HasUniqueConstraint(const TableCatalogEntry &table, const vector<Identifier> &keys);
	static bool IsNotNull(const TableCatalogEntry &table, const Identifier &column);

	ClientContext &context;
	VertexJoinMap &vertex_joins;
	const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map;
	bool enabled = true;
	bool graph_verified = false;
	case_insensitive_set_t disqualified;
	case_insensitive_map_t<EliminatedVertex> eliminated;
	//! Catalog lookups, keyed by the qualified table name
	case_insensitive_map_t<optional_ptr<TableCatalogEntry>> table_cache;
};

} // namespace duckdb
