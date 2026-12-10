#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq/common.hpp"
#include "duckdb/parser/statement/copy_statement.hpp"

#include "duckpgq/core/functions/table/describe_property_graph.hpp"
#include "duckpgq/core/functions/table/drop_property_graph.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"

namespace duckdb {

static QualifiedName PropertyGraphTableName(const PropertyGraphTable &table) {
	return QualifiedName(table.catalog_name, table.schema_name, table.table_name);
}

optional_ptr<TableCatalogEntry> GetPropertyGraphTableEntry(ClientContext &context, const PropertyGraphTable &table) {
	return Catalog::GetEntry<TableCatalogEntry>(context, PropertyGraphTableName(table), OnEntryNotFound::RETURN_NULL);
}

optional_ptr<TableCatalogEntry> TryGetTableEntry(ClientContext &context, const QualifiedName &name) {
	optional_ptr<CatalogEntry> entry;
	try {
		entry =
		    Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, name), OnEntryNotFound::RETURN_NULL);
	} catch (CatalogException &) {
		return nullptr;
	} catch (BinderException &) {
		return nullptr;
	}
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		return nullptr;
	}
	return &entry->Cast<TableCatalogEntry>();
}

optional_ptr<TableCatalogEntry> TryGetPropertyGraphTableEntry(ClientContext &context, const PropertyGraphTable &table) {
	return TryGetTableEntry(context, PropertyGraphTableName(table));
}

// Function to get DuckPGQState from ClientContext
shared_ptr<DuckPGQState> GetDuckPGQState(ClientContext &context, bool throw_not_found_error) {
	auto state = context.registered_state->Get<DuckPGQState>("duckpgq");
	if (!state) {
		if (throw_not_found_error) {
			throw Exception(ExceptionType::INVALID, "Registered DuckPGQ state not found");
		}
		// Atomic under the manager's lock: concurrent first callers all end up with the same state object.
		state = context.registered_state->GetOrCreate<DuckPGQState>("duckpgq");
	}
	// The state is registered before it is initialized, so every caller has to make sure that happened.
	state->EnsureInitialized(context);
	return state;
}

// Function to get PropertyGraphInfo from DuckPGQState
CreatePropertyGraphInfo *GetPropertyGraphInfo(const shared_ptr<DuckPGQState> &duckpgq_state, const string &pg_name) {
	auto property_graph = duckpgq_state->registered_property_graphs.find(pg_name);
	if (property_graph == duckpgq_state->registered_property_graphs.end()) {
		throw Exception(ExceptionType::INVALID, "Property graph " + pg_name + " not found");
	}
	return dynamic_cast<CreatePropertyGraphInfo *>(property_graph->second.get());
}

// Function to validate the source node and edge table
shared_ptr<PropertyGraphTable> ValidateSourceNodeAndEdgeTable(CreatePropertyGraphInfo *pg_info,
                                                              const std::string &node_label,
                                                              const std::string &edge_label) {
	auto source_node_pg_entry = pg_info->GetTableByLabel(node_label, true, true);
	if (!source_node_pg_entry->is_vertex_table) {
		throw Exception(ExceptionType::INVALID, node_label + " is an edge table, expected a vertex table");
	}
	auto edge_pg_entry = pg_info->GetTableByLabel(edge_label, true, false);
	if (edge_pg_entry->is_vertex_table) {
		throw Exception(ExceptionType::INVALID, edge_label + " is a vertex table, expected an edge table");
	}
	if (!edge_pg_entry->IsSourceTable(source_node_pg_entry->table_name)) {
		throw Exception(ExceptionType::INVALID,
		                "Vertex table " + node_label + " is not a source of edge table " + edge_label);
	}
	return edge_pg_entry;
}

// Function to create the SELECT node
unique_ptr<SelectNode> CreateSelectNode(const shared_ptr<PropertyGraphTable> &edge_pg_entry,
                                        const string &function_name, const string &function_alias) {
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(edge_pg_entry->source_pk[0], edge_pg_entry->source_reference) << ", add("
	      << DuckPGQSQL::Column(string("temp"), string("__x")) << ", " << DuckPGQSQL::Identifier(function_name)
	      << "(0, " << DuckPGQSQL::Column(string("rowid"), edge_pg_entry->source_reference) << ")) AS "
	      << DuckPGQSQL::Identifier(function_alias) << " FROM "
	      << DuckPGQSQL::TableRef(*edge_pg_entry->source_pg_table, edge_pg_entry->source_reference) << " CROSS JOIN "
	      << DuckPGQSQL::CSRCountTableRef("csr_cte", "__x");

	auto select_statement = DuckPGQSQL::ParseSelect(query.str());
	return unique_ptr_cast<QueryNode, SelectNode>(std::move(select_statement->node));
}

unique_ptr<TableRef> CreateTableFunctionSubquery(unique_ptr<SelectNode> select_node,
                                                 unique_ptr<CommonTableExpressionInfo> cte, const string &cte_name,
                                                 const string &alias) {
	select_node->cte_map.map[Identifier(cte_name)] = std::move(cte);

	auto subquery = make_uniq<SelectStatement>();
	subquery->node = std::move(select_node);

	auto result = make_uniq<SubqueryRef>(std::move(subquery));
	result->alias = Identifier(alias);
	return std::move(result);
}

unique_ptr<BaseTableRef> CreateBaseTableRef(const string &table_name, const string &alias) {
	auto base_table_ref = make_uniq<BaseTableRef>();
	base_table_ref->SetTable(Identifier(table_name));
	if (!alias.empty()) {
		base_table_ref->alias = Identifier(alias);
	}
	return base_table_ref;
}

unique_ptr<ColumnRefExpression> CreateColumnRefExpression(const string &column_name, const string &table_name,
                                                          const string &alias) {
	return CreateColumnRefExpression(Identifier(column_name), table_name, alias);
}

unique_ptr<ColumnRefExpression> CreateColumnRefExpression(const Identifier &column_name, const string &table_name,
                                                          const string &alias) {
	unique_ptr<ColumnRefExpression> column_ref;
	if (table_name.empty()) {
		column_ref = make_uniq<ColumnRefExpression>(column_name);
	} else {
		column_ref = make_uniq<ColumnRefExpression>(column_name, Identifier(table_name));
	}
	if (!alias.empty()) {
		column_ref->SetAlias(Identifier(alias));
	}
	return column_ref;
}

} // namespace duckdb
