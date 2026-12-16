#pragma once

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/parser/constraints/foreign_key_constraint.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/parser/property_graph_table.hpp"

namespace duckdb {

//! Whether DuckDB itself enforces edge_keys -> vertex_table(vertex_keys) through a FOREIGN KEY constraint.
inline bool HasEnforcedForeignKey(const TableCatalogEntry &edge_entry, const vector<Identifier> &edge_keys,
                                  const PropertyGraphTable &vertex_table, const vector<Identifier> &vertex_keys) {
	for (auto &constraint : edge_entry.GetConstraints()) {
		if (constraint->type != ConstraintType::FOREIGN_KEY) {
			continue;
		}
		auto &foreign_key = constraint->Cast<ForeignKeyConstraint>();
		if (foreign_key.info.type == ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE ||
		    foreign_key.info.table != vertex_table.table_name ||
		    (!foreign_key.info.schema.empty() && !vertex_table.schema_name.empty() &&
		     foreign_key.info.schema != vertex_table.schema_name) ||
		    foreign_key.fk_columns.size() != edge_keys.size() || foreign_key.pk_columns.size() != edge_keys.size()) {
			continue;
		}
		bool pairs_match = true;
		for (idx_t i = 0; i < edge_keys.size() && pairs_match; i++) {
			pairs_match = false;
			for (idx_t j = 0; j < foreign_key.fk_columns.size(); j++) {
				if (foreign_key.fk_columns[j] == edge_keys[i] && foreign_key.pk_columns[j] == vertex_keys[i]) {
					pairs_match = true;
					break;
				}
			}
		}
		if (pairs_match) {
			return true;
		}
	}
	return false;
}

//! Whether both ends of an edge table are held by foreign keys: source keys -> source vertex table and destination
//! keys -> destination vertex table. DuckDB then rejects an edge without its vertex row and the delete of a vertex
//! row that edges still reference, so the edge table holds no incomplete edge (ISO/IEC 9075-16, 9.5).
inline bool EdgeEndsHeldByForeignKeys(const TableCatalogEntry &edge_entry, const PropertyGraphTable &edge_table) {
	if (!edge_table.source_pg_table || !edge_table.destination_pg_table || edge_table.source_fk.empty() ||
	    edge_table.destination_fk.empty() || edge_table.source_fk.size() != edge_table.source_pk.size() ||
	    edge_table.destination_fk.size() != edge_table.destination_pk.size()) {
		return false;
	}
	return HasEnforcedForeignKey(edge_entry, edge_table.source_fk, *edge_table.source_pg_table,
	                             edge_table.source_pk) &&
	       HasEnforcedForeignKey(edge_entry, edge_table.destination_fk, *edge_table.destination_pg_table,
	                             edge_table.destination_pk);
}

} // namespace duckdb
