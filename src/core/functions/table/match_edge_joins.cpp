#include "duckpgq/core/functions/table/match_edge_joins.hpp"

#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"

namespace duckdb {

bool IsSameGraphVertexReference(const PropertyGraphTable &edge_table) {
	if (edge_table.source_pg_table || edge_table.destination_pg_table) {
		return edge_table.source_pg_table && edge_table.destination_pg_table &&
		       edge_table.source_pg_table->SameTableIdentity(*edge_table.destination_pg_table);
	}
	return edge_table.source_catalog == edge_table.destination_catalog &&
	       edge_table.source_schema == edge_table.destination_schema &&
	       edge_table.source_reference == edge_table.destination_reference;
}

unique_ptr<ParsedExpression> CreateMatchJoinExpression(vector<Identifier> vertex_keys, vector<Identifier> edge_keys,
                                                       const string &vertex_alias, const string &edge_alias) {
	vector<unique_ptr<ParsedExpression>> conditions;

	if (vertex_keys.size() != edge_keys.size()) {
		throw BinderException("Vertex columns and edge columns size mismatch");
	}
	for (idx_t i = 0; i < vertex_keys.size(); i++) {
		auto vertex_colref = CreateColumnRefExpression(vertex_keys[i], vertex_alias);
		auto edge_colref = CreateColumnRefExpression(edge_keys[i], edge_alias);
		conditions.push_back(make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, std::move(vertex_colref),
		                                                     std::move(edge_colref)));
	}
	unique_ptr<ParsedExpression> where_clause;

	for (auto &condition : conditions) {
		if (where_clause) {
			where_clause = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(where_clause),
			                                                std::move(condition));
		} else {
			where_clause = std::move(condition);
		}
	}

	return where_clause;
}

namespace {

// For each column of the source key, the position of the destination key column that references the same vertex key
// column, each destination column used once; empty when not every source key column has such a partner.
vector<idx_t> PairEdgeKeyColumnsByName(const PropertyGraphTable &edge_table) {
	vector<idx_t> pairs;
	vector<bool> paired(edge_table.destination_pk.size(), false);
	for (idx_t source_idx = 0; source_idx < edge_table.source_pk.size(); source_idx++) {
		for (idx_t destination_idx = 0; destination_idx < edge_table.destination_pk.size(); destination_idx++) {
			if (!paired[destination_idx] &&
			    edge_table.source_pk[source_idx] == edge_table.destination_pk[destination_idx]) {
				paired[destination_idx] = true;
				pairs.push_back(destination_idx);
				break;
			}
		}
		if (pairs.size() != source_idx + 1) {
			return {};
		}
	}
	return pairs;
}

// Keeps the reversed half of an undirected edge from matching a self-loop a second time. key_pairs is the result of
// PairEdgeKeyColumnsByName.
string CreateReverseSelfLoopFilter(const PropertyGraphTable &edge_table, const string &edge_binding,
                                   const vector<idx_t> &key_pairs) {
	if (!IsSameGraphVertexReference(edge_table) || key_pairs.empty()) {
		return "";
	}
	vector<string> equality_conditions;
	for (idx_t source_idx = 0; source_idx < key_pairs.size(); source_idx++) {
		equality_conditions.push_back(
		    DuckPGQSQL::Column(edge_table.source_fk[source_idx], edge_binding) + " IS NOT DISTINCT FROM " +
		    DuckPGQSQL::Column(edge_table.destination_fk[key_pairs[source_idx]], edge_binding));
	}
	return " WHERE NOT (" + StringUtil::Join(equality_conditions, " AND ") + ")";
}

// The pairs of key columns that reversing an undirected edge swaps: those of PairEdgeKeyColumnsByName, or the columns
// at the same position when the keys do not reference the same vertex key columns.
vector<idx_t> UndirectedEdgeSwapPairs(const PropertyGraphTable &edge_table, const vector<idx_t> &key_pairs) {
	if (edge_table.source_fk.size() != edge_table.destination_fk.size()) {
		throw NotImplementedException("Undirected edge pattern over edge table %s, whose source key has %llu "
		                              "columns and destination key %llu: the keys cannot be swapped",
		                              edge_table.table_name.GetIdentifierName(), edge_table.source_fk.size(),
		                              edge_table.destination_fk.size());
	}
	if (!key_pairs.empty()) {
		return key_pairs;
	}
	vector<idx_t> positional;
	for (idx_t source_idx = 0; source_idx < edge_table.source_fk.size(); source_idx++) {
		positional.push_back(source_idx);
	}
	return positional;
}

// The columns of the subquery of an undirected edge that hold its key as oriented in the match, one per column of
// [edge_keys]. They have names of their own, so that the edge's own columns keep their stored values.
vector<Identifier> UndirectedEdgeOrientedKeys(const vector<Identifier> &edge_keys, bool source) {
	const string prefix = source ? "__pgq_source_" : "__pgq_destination_";
	vector<Identifier> oriented_keys;
	for (auto &edge_key : edge_keys) {
		oriented_keys.emplace_back(prefix + edge_key.GetIdentifierName());
	}
	return oriented_keys;
}

// The key columns of the subquery of an undirected edge and the edge-table columns that feed them. Each oriented key
// column is fed by its own key column in the forward half and by its partner column of the other key in the reversed
// half, as paired by UndirectedEdgeSwapPairs; all four lists are aligned with the key they are named after.
struct UndirectedEdgeKeys {
	vector<Identifier> oriented_source;
	vector<Identifier> oriented_destination;
	//! The destination key column that feeds oriented_source[i] in the reversed half
	vector<Identifier> source_partners;
	//! The source key column that feeds oriented_destination[i] in the reversed half
	vector<Identifier> destination_partners;
};

UndirectedEdgeKeys GetUndirectedEdgeKeys(const PropertyGraphTable &edge_table, const vector<idx_t> &pairs) {
	UndirectedEdgeKeys keys;
	keys.oriented_source = UndirectedEdgeOrientedKeys(edge_table.source_fk, true);
	keys.oriented_destination = UndirectedEdgeOrientedKeys(edge_table.destination_fk, false);
	keys.destination_partners.resize(pairs.size());
	for (idx_t source_idx = 0; source_idx < pairs.size(); source_idx++) {
		keys.source_partners.push_back(edge_table.destination_fk[pairs[source_idx]]);
		keys.destination_partners[pairs[source_idx]] = edge_table.source_fk[source_idx];
	}
	return keys;
}

// The select list of one half of an undirected edge: the oriented source and destination key columns.
string UndirectedEdgeKeyColumns(const PropertyGraphTable &edge_table, const UndirectedEdgeKeys &keys,
                                const string &edge_binding, bool reversed) {
	vector<string> columns;
	auto append_columns = [&](const vector<Identifier> &own, const vector<Identifier> &partners,
	                          const vector<Identifier> &oriented) {
		for (idx_t key_idx = 0; key_idx < oriented.size(); key_idx++) {
			columns.push_back(DuckPGQSQL::Column(reversed ? partners[key_idx] : own[key_idx], edge_binding) + " AS " +
			                  DuckPGQSQL::Identifier(oriented[key_idx]));
		}
	};
	append_columns(edge_table.source_fk, keys.source_partners, keys.oriented_source);
	append_columns(edge_table.destination_fk, keys.destination_partners, keys.oriented_destination);
	return StringUtil::Join(columns, ", ");
}

void CheckEdgeTableConstraints(const Identifier &src_reference, const Identifier &dst_reference,
                               const shared_ptr<PropertyGraphTable> &edge_table) {
	if (src_reference != edge_table->source_reference) {
		throw BinderException("Label %s is not registered as a source reference "
		                      "for edge pattern of table %s",
		                      src_reference.GetIdentifierName(), edge_table->table_name.GetIdentifierName());
	}
	if (dst_reference != edge_table->destination_reference) {
		throw BinderException("Label %s is not registered as a destination "
		                      "reference for edge pattern of table %s",
		                      dst_reference.GetIdentifierName(), edge_table->table_name.GetIdentifierName());
	}
}

// Record that vertex_alias.vertex_keys = edge_alias.edge_keys. The condition itself is emitted later by the
// VertexEliminationPlanner, which may replace it when the vertex is eliminated.
void RecordVertexJoin(VertexJoinMap &vertex_joins, const string &vertex_alias, const vector<Identifier> &vertex_keys,
                      const string &edge_alias, const vector<Identifier> &edge_keys,
                      const shared_ptr<PropertyGraphTable> &edge_table,
                      const shared_ptr<PropertyGraphTable> &referenced_vertex_table,
                      vector<vector<Identifier>> backing_keys = {}) {
	if (vertex_keys.size() != edge_keys.size()) {
		throw BinderException("Vertex columns and edge columns size mismatch");
	}
	VertexEdgeKeyReference reference;
	reference.edge_alias = edge_alias;
	reference.edge_table = edge_table;
	reference.referenced_vertex_table = referenced_vertex_table;
	reference.edge_keys = edge_keys;
	reference.vertex_keys = vertex_keys;
	if (backing_keys.empty()) {
		backing_keys.push_back(edge_keys);
	}
	reference.backing_keys = std::move(backing_keys);
	vertex_joins.AddReference(vertex_alias, std::move(reference));
}

void EdgeTypeAny(const shared_ptr<PropertyGraphTable> &edge_table, const string &edge_binding,
                 const string &prev_binding, const string &next_binding, VertexJoinMap &vertex_joins,
                 unique_ptr<TableRef> &from_clause) {
	const auto key_pairs = PairEdgeKeyColumnsByName(*edge_table);
	auto keys = GetUndirectedEdgeKeys(*edge_table, UndirectedEdgeSwapPairs(*edge_table, key_pairs));
	// Each half carries the edge row as stored, with its rowid, after the oriented key columns. When the table has a
	// column named rowid, r.rowid reads that column, so both columns of the name hold the same value.
	const auto row_columns = ", *, " + DuckPGQSQL::Column(string("rowid"), edge_binding) + " AS rowid FROM ";
	std::ostringstream query;
	query << "SELECT " << UndirectedEdgeKeyColumns(*edge_table, keys, edge_binding, false) << row_columns
	      << DuckPGQSQL::TableRef(*edge_table, edge_binding) << " UNION ALL SELECT "
	      << UndirectedEdgeKeyColumns(*edge_table, keys, edge_binding, true) << row_columns
	      << DuckPGQSQL::TableRef(*edge_table, edge_binding)
	      << CreateReverseSelfLoopFilter(*edge_table, edge_binding, key_pairs);
	PGQAppendCrossJoin(from_clause, DuckPGQSQL::ParseSubqueryRef(query.str(), edge_binding));
	// The oriented key columns are fed by their own key in one half and by the partner columns in the other, so
	// constraints must hold for both tuples.
	// (a) src.key = edge.oriented_src
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->source_pk, edge_binding, keys.oriented_source, edge_table,
	                 edge_table->source_pg_table, {edge_table->source_fk, std::move(keys.source_partners)});
	// (b) dst.key = edge.oriented_dst
	RecordVertexJoin(vertex_joins, next_binding, edge_table->destination_pk, edge_binding, keys.oriented_destination,
	                 edge_table, edge_table->destination_pg_table,
	                 {edge_table->destination_fk, std::move(keys.destination_partners)});
}

void EdgeTypeLeft(const shared_ptr<PropertyGraphTable> &edge_table, const Identifier &next_table_name,
                  const Identifier &prev_table_name, const string &edge_binding, const string &prev_binding,
                  const string &next_binding, VertexJoinMap &vertex_joins) {
	CheckEdgeTableConstraints(next_table_name, prev_table_name, edge_table);
	RecordVertexJoin(vertex_joins, next_binding, edge_table->source_pk, edge_binding, edge_table->source_fk, edge_table,
	                 edge_table->source_pg_table);
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->destination_pk, edge_binding, edge_table->destination_fk,
	                 edge_table, edge_table->destination_pg_table);
}

void EdgeTypeRight(const shared_ptr<PropertyGraphTable> &edge_table, const Identifier &next_table_name,
                   const Identifier &prev_table_name, const string &edge_binding, const string &prev_binding,
                   const string &next_binding, VertexJoinMap &vertex_joins) {
	CheckEdgeTableConstraints(prev_table_name, next_table_name, edge_table);
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->source_pk, edge_binding, edge_table->source_fk, edge_table,
	                 edge_table->source_pg_table);
	RecordVertexJoin(vertex_joins, next_binding, edge_table->destination_pk, edge_binding, edge_table->destination_fk,
	                 edge_table, edge_table->destination_pg_table);
}

void EdgeTypeLeftRight(const shared_ptr<PropertyGraphTable> &edge_table, const string &edge_binding,
                       const string &prev_binding, const string &next_binding, VertexJoinMap &vertex_joins,
                       case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                       int32_t &extra_alias_counter) {
	// One copy of the edge table per direction: edge_binding points from next to prev ...
	RecordVertexJoin(vertex_joins, next_binding, edge_table->source_pk, edge_binding, edge_table->source_fk, edge_table,
	                 edge_table->source_pg_table);
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->destination_pk, edge_binding, edge_table->destination_fk,
	                 edge_table, edge_table->destination_pg_table);

	// The generated prefix keeps the second copy apart from the element variables, which the user names freely.
	const auto additional_edge_alias = "__pgq_reverse_" + edge_binding + "_" + std::to_string(extra_alias_counter);
	extra_alias_counter++;

	alias_map[additional_edge_alias] = edge_table;

	// ... and the additional alias from prev to next.
	RecordVertexJoin(vertex_joins, prev_binding, edge_table->source_pk, additional_edge_alias, edge_table->source_fk,
	                 edge_table, edge_table->source_pg_table);
	RecordVertexJoin(vertex_joins, next_binding, edge_table->destination_pk, additional_edge_alias,
	                 edge_table->destination_fk, edge_table, edge_table->destination_pg_table);
}

} // namespace

void PGQMatchFunction::AddEdgeJoins(const shared_ptr<PropertyGraphTable> &edge_table,
                                    const shared_ptr<PropertyGraphTable> &previous_vertex_table,
                                    const shared_ptr<PropertyGraphTable> &next_vertex_table, PGQMatchType edge_type,
                                    const string &edge_binding, const string &prev_binding, const string &next_binding,
                                    VertexJoinMap &vertex_joins,
                                    case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map,
                                    int32_t &extra_alias_counter, unique_ptr<TableRef> &from_clause) {
	if (edge_type != PGQMatchType::MATCH_EDGE_ANY) {
		alias_map[edge_binding] = edge_table;
	}
	switch (edge_type) {
	case PGQMatchType::MATCH_EDGE_ANY: {
		EdgeTypeAny(edge_table, edge_binding, prev_binding, next_binding, vertex_joins, from_clause);
		break;
	}
	case PGQMatchType::MATCH_EDGE_LEFT:
		EdgeTypeLeft(edge_table, next_vertex_table->table_name, previous_vertex_table->table_name, edge_binding,
		             prev_binding, next_binding, vertex_joins);
		break;
	case PGQMatchType::MATCH_EDGE_RIGHT:
		EdgeTypeRight(edge_table, next_vertex_table->table_name, previous_vertex_table->table_name, edge_binding,
		              prev_binding, next_binding, vertex_joins);
		break;
	case PGQMatchType::MATCH_EDGE_LEFT_RIGHT: {
		EdgeTypeLeftRight(edge_table, edge_binding, prev_binding, next_binding, vertex_joins, alias_map,
		                  extra_alias_counter);
		break;
	}
	default:
		throw InternalException("Unknown match type found");
	}
}

} // namespace duckdb
