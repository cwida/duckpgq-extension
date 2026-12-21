#include "duckpgq/core/functions/table/match_vertex_elimination.hpp"

#include "duckpgq/core/functions/table/match_edge_joins.hpp"

#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"

namespace duckdb {

VertexJoinInfo &VertexJoinMap::GetOrCreate(const string &vertex_alias) {
	auto entry = entries.find(vertex_alias);
	if (entry == entries.end()) {
		order.push_back(vertex_alias);
		entry = entries.emplace(vertex_alias, VertexJoinInfo()).first;
	}
	return entry->second;
}

void VertexJoinMap::AddReference(const string &vertex_alias, VertexEdgeKeyReference reference) {
	GetOrCreate(vertex_alias).edge_references.push_back(std::move(reference));
}

void VertexJoinMap::MarkRequired(const string &vertex_alias) {
	GetOrCreate(vertex_alias).required = true;
}

VertexEliminationPlanner::VertexEliminationPlanner(
    ClientContext &context_p, VertexJoinMap &vertex_joins_p,
    const case_insensitive_map_t<shared_ptr<PropertyGraphTable>> &alias_map_p, bool graph_verified_p)
    : context(context_p), vertex_joins(vertex_joins_p), alias_map(alias_map_p), graph_verified(graph_verified_p) {
	Value value;
	if (context.TryGetCurrentSetting(Identifier(SETTING_NAME), value)) {
		enabled = BooleanValue::Get(value);
	}
}

bool VertexEliminationPlanner::IsEliminated(const string &vertex_alias) const {
	return eliminated.find(vertex_alias) != eliminated.end();
}

void VertexEliminationPlanner::Plan(const vector<unique_ptr<ParsedExpression>> &column_list,
                                    const vector<unique_ptr<ParsedExpression>> &conditions) {
	if (!enabled || !graph_verified || vertex_joins.entries.empty()) {
		return;
	}
	for (auto &expression : column_list) {
		CollectReferences(*expression);
	}
	for (auto &expression : conditions) {
		CollectReferences(*expression);
	}
	for (auto &vertex_alias : vertex_joins.order) {
		EliminatedVertex plan;
		if (TryPlanVertex(vertex_alias, vertex_joins.entries[vertex_alias], plan)) {
			eliminated[vertex_alias] = std::move(plan);
		}
	}
}

void VertexEliminationPlanner::Disqualify(const string &vertex_alias) {
	disqualified.insert(vertex_alias);
}

void VertexEliminationPlanner::DisqualifyAll() {
	for (auto &vertex_alias : vertex_joins.order) {
		disqualified.insert(vertex_alias);
	}
}

bool VertexEliminationPlanner::IsVertexKey(const VertexJoinInfo &info, const Identifier &column) const {
	for (auto &reference : info.edge_references) {
		if (KeyPosition(reference.vertex_keys, column) != DConstants::INVALID_INDEX) {
			return true;
		}
	}
	return false;
}

bool VertexEliminationPlanner::TableHasColumn(const string &vertex_alias, const Identifier &column) {
	auto table_entry = alias_map.find(vertex_alias);
	if (table_entry == alias_map.end()) {
		return true;
	}
	auto table = LookupTable(*table_entry->second);
	// Without catalog information assume the column may belong to the table.
	return !table || table->ColumnExists(column);
}

void VertexEliminationPlanner::CollectReferences(const ParsedExpression &expression) {
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &column_ref = expression.Cast<ColumnRefExpression>();
		auto &names = column_ref.ColumnNames();
		if (names.size() == 1) {
			auto &name = names[0].GetIdentifierName();
			if (vertex_joins.entries.find(name) != vertex_joins.entries.end()) {
				// The vertex itself, e.g. element_id(v) or v as a struct.
				Disqualify(name);
				return;
			}
			// An unqualified column may resolve to any vertex table that has a column of that name.
			for (auto &vertex_alias : vertex_joins.order) {
				if (TableHasColumn(vertex_alias, names[0])) {
					Disqualify(vertex_alias);
				}
			}
			return;
		}
		auto &vertex_alias = names[0].GetIdentifierName();
		auto entry = vertex_joins.entries.find(vertex_alias);
		if (entry == vertex_joins.entries.end()) {
			return;
		}
		if (names.size() != 2 || !IsVertexKey(entry->second, names[1])) {
			// A property, rowid, a struct field of a property, ...
			Disqualify(vertex_alias);
		}
		return;
	}
	case ExpressionClass::STAR: {
		auto &star = expression.Cast<StarExpression>();
		if (star.RelationName().empty()) {
			DisqualifyAll();
		} else {
			Disqualify(star.RelationName().GetIdentifierName());
		}
		// REPLACE / COLUMNS(...) expressions may reference other variables
		ParsedExpressionIterator::EnumerateChildren(expression,
		                                            [&](const ParsedExpression &child) { CollectReferences(child); });
		return;
	}
	case ExpressionClass::SUBQUERY:
	case ExpressionClass::LAMBDA:
		// A correlated subquery could reference anything, and a subquery alias or lambda parameter could shadow a
		// vertex variable, so references inside them cannot be classified.
		DisqualifyAll();
		return;
	default:
		ParsedExpressionIterator::EnumerateChildren(expression,
		                                            [&](const ParsedExpression &child) { CollectReferences(child); });
	}
}

optional_ptr<TableCatalogEntry> VertexEliminationPlanner::LookupTable(const PropertyGraphTable &table) {
	auto cache_key = DuckPGQSQL::QualifiedTableName(table);
	auto cached = table_cache.find(cache_key);
	if (cached != table_cache.end()) {
		return cached->second;
	}
	// Views and tables outside the catalog cannot be checked for constraints: the join is kept.
	auto result = TryGetPropertyGraphTableEntry(context, table);
	table_cache[cache_key] = result;
	return result;
}

bool VertexEliminationPlanner::SameKeySet(const vector<Identifier> &left, const vector<Identifier> &right) {
	if (left.size() != right.size()) {
		return false;
	}
	for (idx_t i = 0; i < left.size(); i++) {
		if (KeyPosition(right, left[i]) == DConstants::INVALID_INDEX) {
			return false;
		}
		for (idx_t j = i + 1; j < left.size(); j++) {
			if (left[i] == left[j]) {
				return false;
			}
		}
	}
	return true;
}

idx_t VertexEliminationPlanner::KeyPosition(const vector<Identifier> &keys, const Identifier &key) {
	for (idx_t i = 0; i < keys.size(); i++) {
		if (keys[i] == key) {
			return i;
		}
	}
	return DConstants::INVALID_INDEX;
}

bool VertexEliminationPlanner::HasUniqueConstraint(const TableCatalogEntry &table, const vector<Identifier> &keys) {
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type != ConstraintType::UNIQUE) {
			continue;
		}
		auto &unique = constraint->Cast<UniqueConstraint>();
		vector<Identifier> columns;
		if (unique.HasIndex()) {
			columns.push_back(table.GetColumn(unique.GetIndex()).Name());
		} else {
			columns = unique.GetColumnNames();
		}
		if (SameKeySet(columns, keys)) {
			return true;
		}
	}
	return false;
}

bool VertexEliminationPlanner::IsNotNull(const TableCatalogEntry &table, const Identifier &column) {
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type != ConstraintType::NOT_NULL) {
			continue;
		}
		auto &not_null = constraint->Cast<NotNullConstraint>();
		if (table.GetColumn(not_null.index).Name() == column) {
			return true;
		}
	}
	return false;
}

bool VertexEliminationPlanner::TryPlanVertex(const string &vertex_alias, const VertexJoinInfo &info,
                                             EliminatedVertex &result) {
	if (info.required || info.edge_references.empty() || disqualified.find(vertex_alias) != disqualified.end()) {
		return false;
	}
	auto table_entry = alias_map.find(vertex_alias);
	if (table_entry == alias_map.end() || !table_entry->second->is_vertex_table) {
		return false;
	}
	auto vertex_table = LookupTable(*table_entry->second);
	if (!vertex_table) {
		return false;
	}
	auto &representative = info.edge_references[0];
	auto &keys = representative.vertex_keys;
	// Every incident edge must reference this vertex table (undirected and bidirectional edges are not checked
	// against the labels when the pattern is translated; the join did that), join on the same vertex key, and the
	// key must be unique.
	for (auto &reference : info.edge_references) {
		if (!reference.referenced_vertex_table ||
		    !reference.referenced_vertex_table->SameTableIdentity(*table_entry->second)) {
			return false;
		}
		if (!SameKeySet(reference.vertex_keys, keys)) {
			return false;
		}
		for (auto &backing : reference.backing_keys) {
			if (backing.size() != reference.edge_keys.size()) {
				return false;
			}
		}
	}
	for (auto &key : keys) {
		if (!vertex_table->ColumnExists(key)) {
			return false;
		}
	}
	if (!HasUniqueConstraint(*vertex_table, keys)) {
		return false;
	}
	// Every edge column must exist in the catalog, for the type and NOT NULL checks below.
	for (auto &reference : info.edge_references) {
		auto edge_table = LookupTable(*reference.edge_table);
		if (!edge_table) {
			return false;
		}
		for (auto &backing : reference.backing_keys) {
			for (auto &column : backing) {
				if (!edge_table->ColumnExists(column)) {
					return false;
				}
			}
		}
	}
	// The first edge provides the replacement for the vertex key.
	result.representative_alias = representative.edge_alias;
	auto representative_table = LookupTable(*representative.edge_table);
	for (auto &key : keys) {
		auto position = KeyPosition(representative.vertex_keys, key);
		result.representative_column[key.GetIdentifierName()] = representative.edge_keys[position];
		auto &vertex_column = vertex_table->GetColumn(key);
		result.output_name[key.GetIdentifierName()] = vertex_column.Name();
		auto &vertex_type = vertex_column.Type();
		for (auto &backing : representative.backing_keys) {
			auto &column = representative_table->GetColumn(backing[position]);
			if (column.Type() != vertex_type) {
				result.cast_type[key.GetIdentifierName()] = vertex_type;
			}
			if (!IsNotNull(*representative_table, column.Name())) {
				result.nullable_keys.insert(key.GetIdentifierName());
			}
		}
	}
	return true;
}

void VertexEliminationPlanner::RewriteReferences(vector<unique_ptr<ParsedExpression>> &column_list,
                                                 vector<unique_ptr<ParsedExpression>> &conditions) {
	if (eliminated.empty()) {
		return;
	}
	for (auto &expression : column_list) {
		RewriteExpression(expression, true);
	}
	for (auto &expression : conditions) {
		RewriteExpression(expression, false);
	}
}

void VertexEliminationPlanner::RewriteExpression(unique_ptr<ParsedExpression> &expression, bool preserve_name) {
	if (expression->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		ParsedExpressionIterator::EnumerateChildren(
		    *expression, [&](unique_ptr<ParsedExpression> &child) { RewriteExpression(child, false); });
		return;
	}
	auto &column_ref = expression->Cast<ColumnRefExpression>();
	auto &names = column_ref.ColumnNames();
	if (names.size() != 2) {
		return;
	}
	auto plan = eliminated.find(names[0].GetIdentifierName());
	if (plan == eliminated.end()) {
		return;
	}
	auto replacement_column = plan->second.representative_column.find(names[1].GetIdentifierName());
	if (replacement_column == plan->second.representative_column.end()) {
		throw InternalException("Vertex-join elimination: %s.%s is not a key of the eliminated vertex %s",
		                        names[0].GetIdentifierName(), names[1].GetIdentifierName(),
		                        names[0].GetIdentifierName());
	}
	auto &key_name = names[1].GetIdentifierName();
	unique_ptr<ParsedExpression> replacement =
	    CreateColumnRefExpression(replacement_column->second, plan->second.representative_alias);
	auto cast_type = plan->second.cast_type.find(key_name);
	if (cast_type != plan->second.cast_type.end()) {
		replacement = make_uniq<CastExpression>(cast_type->second, std::move(replacement));
	}
	// Reproduce the result column name the vertex column would have had: the alias as written, or the catalog
	// spelling of the vertex column when the reference has no alias, so COLUMNS (v.ID) yields id and
	// COLUMNS (v.id AS ID) yields ID.
	if (expression->HasAlias()) {
		replacement->SetAlias(expression->GetAlias());
	} else if (preserve_name) {
		replacement->SetAlias(plan->second.output_name[key_name]);
	}
	expression = std::move(replacement);
}

void VertexEliminationPlanner::EmitJoinConditions(vector<unique_ptr<ParsedExpression>> &conditions) {
	for (auto &vertex_alias : vertex_joins.order) {
		auto &info = vertex_joins.entries[vertex_alias];
		auto plan = eliminated.find(vertex_alias);
		if (plan == eliminated.end()) {
			for (auto &reference : info.edge_references) {
				conditions.push_back(CreateMatchJoinExpression(reference.vertex_keys, reference.edge_keys, vertex_alias,
				                                               reference.edge_alias));
			}
			continue;
		}
		auto &representative = info.edge_references[0];
		for (auto &key : representative.vertex_keys) {
			auto &key_name = key.GetIdentifierName();
			auto representative_column = plan->second.representative_column[key_name];
			// A NULL edge key never joined with the vertex; keep dropping it.
			if (plan->second.nullable_keys.find(key_name) != plan->second.nullable_keys.end()) {
				conditions.push_back(make_uniq<OperatorExpression>(
				    ExpressionType::OPERATOR_IS_NOT_NULL,
				    CreateColumnRefExpression(representative_column, representative.edge_alias)));
			}
			// The other edges meet the representative at the vertex key.
			for (idx_t i = 1; i < info.edge_references.size(); i++) {
				auto &reference = info.edge_references[i];
				auto position = KeyPosition(reference.vertex_keys, key);
				conditions.push_back(make_uniq<ComparisonExpression>(
				    ExpressionType::COMPARE_EQUAL,
				    CreateColumnRefExpression(reference.edge_keys[position], reference.edge_alias),
				    CreateColumnRefExpression(representative_column, representative.edge_alias)));
			}
		}
	}
}

} // namespace duckdb
