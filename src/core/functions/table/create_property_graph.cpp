#include "duckpgq/core/functions/table/create_property_graph.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/parser/constraints/foreign_key_constraint.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckpgq/common.hpp"
#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include "duckdb/main/connection_manager.hpp"
#include <duckpgq/core/parser/duckpgq_parser.hpp>
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"

namespace duckdb {

static void BindPropertyGraphTable(ClientContext &context, const shared_ptr<PropertyGraphTable> &table) {
	auto catalog = table->catalog_name;
	auto schema = table->schema_name;
	Binder::BindSchemaOrCatalog(context, catalog, schema);
	table->catalog_name = catalog;
	table->schema_name = schema;
}

static void BindPropertyGraphReference(ClientContext &context, Identifier &catalog_name, Identifier &schema_name) {
	auto catalog = catalog_name;
	auto schema = schema_name;
	Binder::BindSchemaOrCatalog(context, catalog, schema);
	catalog_name = catalog;
	schema_name = schema;
}

static optional_ptr<CatalogEntry> GetPropertyGraphView(ClientContext &context,
                                                       const shared_ptr<PropertyGraphTable> &table) {
	auto &catalog = Catalog::GetCatalog(context, table->catalog_name);
	return catalog.GetEntry(context, CatalogType::VIEW_ENTRY, table->schema_name, table->table_name,
	                        OnEntryNotFound::RETURN_NULL);
}

//! Binds written qualifiers the way DuckDB binds table names, so that db2.person and memory.main.person compare to the
//! bound names stored in the graph.
static void BindQualifiers(ClientContext &context, Identifier &catalog, Identifier &schema) {
	try {
		Binder::BindSchemaOrCatalog(context, catalog, schema);
	} catch (CatalogException &) {
	} catch (BinderException &) {
	}
}

vector<shared_ptr<PropertyGraphTable>>
CreatePropertyGraphFunction::MatchElementTables(ClientContext &context,
                                                const vector<shared_ptr<PropertyGraphTable>> &tables,
                                                Identifier catalog, Identifier schema, const Identifier &name) {
	vector<shared_ptr<PropertyGraphTable>> result;
	if (catalog.empty() && schema.empty()) {
		for (auto &table : tables) {
			if (table->table_name == name) {
				result.push_back(table);
			}
		}
		return result;
	}
	BindQualifiers(context, catalog, schema);
	auto entry = TryGetTableEntry(context, QualifiedName(catalog, schema, name));
	for (auto &table : tables) {
		if (entry ? TryGetPropertyGraphTableEntry(context, *table).get() == entry.get()
		          : (table->catalog_name == catalog && table->schema_name == schema && table->table_name == name)) {
			result.push_back(table);
		}
	}
	return result;
}

void CreatePropertyGraphFunction::ResolveVertexReference(ClientContext &context, const CreatePropertyGraphInfo &info,
                                                         shared_ptr<PropertyGraphTable> &vertex_table,
                                                         Identifier &catalog, Identifier &schema,
                                                         Identifier &reference) {
	if (!vertex_table) {
		auto matches = MatchElementTables(context, info.vertex_tables, catalog, schema, reference);
		if (matches.size() > 1) {
			// A qualified name names one table, so it is ambiguous only when that table is listed more than once.
			auto hint = catalog.empty() && schema.empty()
			                ? "qualify it with its schema or catalog"
			                : "the table is listed more than once; reference it by its alias";
			throw BinderException("Vertex table name %s is ambiguous in property graph %s; %s", reference,
			                      info.property_graph_name, hint);
		}
		if (matches.empty()) {
			auto full_name = (catalog.empty() ? "" : catalog.GetIdentifierName() + ".") +
			                 (schema.empty() ? "" : schema.GetIdentifierName() + ".") + reference.GetIdentifierName();
			throw Exception(ExceptionType::INVALID, "Table '" + full_name + "' not found in the property graph " +
			                                            info.property_graph_name + ".");
		}
		vertex_table = matches[0];
	}
	catalog = vertex_table->catalog_name;
	schema = vertex_table->schema_name;
	reference = vertex_table->table_name;
}

static vector<Identifier> ExpandAllColumnsExcept(vector<string> column_names,
                                                 const vector<Identifier> &except_columns) {
	auto excluded_columns = IdentifiersToStrings(except_columns);
	vector<string> selected_columns;

	// Preserve the historical output order for expanded property columns.
	std::sort(column_names.begin(), column_names.end());
	std::sort(excluded_columns.begin(), excluded_columns.end());
	std::set_difference(column_names.begin(), column_names.end(), excluded_columns.begin(), excluded_columns.end(),
	                    std::back_inserter(selected_columns));
	return StringsToIdentifiers(selected_columns);
}

void CreatePropertyGraphFunction::CheckPropertyGraphTableLabels(const shared_ptr<PropertyGraphTable> &pg_table,
                                                                optional_ptr<TableCatalogEntry> &table) {
	if (!pg_table->discriminator.empty()) {
		if (!table->ColumnExists(pg_table->discriminator)) {
			throw Exception(ExceptionType::INVALID,
			                "Column " + pg_table->discriminator + " not found in table " + pg_table->table_name);
		}
		auto &column = table->GetColumn(pg_table->discriminator);
		if (!(column.GetType() == LogicalType::BIGINT || column.GetType() == LogicalType::INTEGER)) {
			throw Exception(ExceptionType::INVALID, "The discriminator column " + pg_table->discriminator +
			                                            " of table " + pg_table->table_name +
			                                            " should be of type BIGINT or INTEGER");
		}
	}
}

void CreatePropertyGraphFunction::CheckPropertyGraphTableColumns(const shared_ptr<PropertyGraphTable> &pg_table,
                                                                 optional_ptr<TableCatalogEntry> &table) {
	if (pg_table->no_columns) {
		return;
	}

	if (pg_table->all_columns) {
		for (auto &except_column : pg_table->except_columns) {
			if (!table->ColumnExists(except_column)) {
				throw Exception(ExceptionType::INVALID,
				                "EXCEPT column " + except_column + " not found in table " + pg_table->table_name);
			}
		}

		pg_table->column_names = ExpandAllColumnsExcept(table->GetColumns().GetColumnNames(), pg_table->except_columns);
		pg_table->column_aliases = pg_table->column_names;
		return;
	}

	for (auto &column : pg_table->column_names) {
		if (!table->ColumnExists(column)) {
			throw Exception(ExceptionType::INVALID, "Column " + column + " not found in table " + pg_table->table_name);
		}
	}
}

// Helper function to validate source/destination keys
void CreatePropertyGraphFunction::ValidateKeys(shared_ptr<PropertyGraphTable> &edge_table, const Identifier &reference,
                                               const string &key_type, vector<Identifier> &pk_columns,
                                               vector<Identifier> &fk_columns,
                                               const vector<unique_ptr<Constraint>> &table_constraints) {
	// todo(dtenwolde) add test case for attached databases or different schema that has pk-fk relationships
	if (fk_columns.empty() && pk_columns.empty()) {
		if (table_constraints.empty()) {
			throw Exception(ExceptionType::INVALID, "No primary key - foreign key relationship found in " +
			                                            edge_table->table_name + " with " +
			                                            StringUtil::Upper(key_type) + " table " + reference);
		}

		for (const auto &constraint : table_constraints) {
			if (constraint->type == ConstraintType::FOREIGN_KEY) {
				auto fk_constraint = constraint->Cast<ForeignKeyConstraint>();
				if (fk_constraint.info.table != reference) {
					continue;
				}
				// If a PK-FK relationship was found earlier, throw an ambiguity
				// exception
				if (!pk_columns.empty() && !fk_columns.empty()) {
					throw Exception(ExceptionType::INVALID, "Multiple primary key - foreign key relationships "
					                                        "detected between " +
					                                            edge_table->table_name + " and " + reference +
					                                            ". "
					                                            "Please explicitly define the primary key and "
					                                            "foreign key columns using `" +
					                                            StringUtil::Upper(key_type) +
					                                            " KEY <primary key> REFERENCES " + reference +
					                                            " <foreign key>`");
				}
				pk_columns = fk_constraint.pk_columns;
				fk_columns = fk_constraint.fk_columns;
			}
		}

		if (pk_columns.empty()) {
			throw Exception(ExceptionType::INVALID, "The primary key for the " + StringUtil::Upper(key_type) +
			                                            " table " + reference + " is not defined in the edge table " +
			                                            edge_table->table_name);
		}

		if (fk_columns.empty()) {
			throw Exception(ExceptionType::INVALID, "The foreign key for the " + StringUtil::Upper(key_type) +
			                                            " table " + reference + " is not defined in the edge table " +
			                                            edge_table->table_name);
		}
	}
}

//! Each edge key column pairs with one referenced vertex key column, so both lists must be equally long.
static void ValidateKeyColumnCount(const PropertyGraphTable &edge_table, const Identifier &reference,
                                   const string &key_type, const vector<Identifier> &pk_columns,
                                   const vector<Identifier> &fk_columns) {
	if (pk_columns.size() == fk_columns.size()) {
		return;
	}
	throw Exception(ExceptionType::INVALID,
	                "The " + StringUtil::Upper(key_type) + " KEY of edge table " + edge_table.table_name + " has " +
	                    to_string(fk_columns.size()) + " column(s) (" + StringUtil::Join(fk_columns, ", ") +
	                    "), but REFERENCES " + reference + " lists " + to_string(pk_columns.size()) + " column(s) (" +
	                    StringUtil::Join(pk_columns, ", ") + ")");
}

void CreatePropertyGraphFunction::ValidateForeignKeyColumns(shared_ptr<PropertyGraphTable> &edge_table,
                                                            const vector<Identifier> &fk_columns,
                                                            optional_ptr<TableCatalogEntry> &table) {
	for (const auto &fk : fk_columns) {
		if (!table->ColumnExists(fk)) {
			throw Exception(ExceptionType::INVALID,
			                "Foreign key " + fk + " does not exist in table " + edge_table->table_name);
		}
	}
}

// Helper function to check if the vertex table is registered
void CreatePropertyGraphFunction::ValidateVertexTableRegistration(shared_ptr<PropertyGraphTable> &pg_table,
                                                                  const case_insensitive_set_t &v_table_names) {
	if (v_table_names.find(pg_table->FullTableName()) == v_table_names.end()) {
		throw Exception(ExceptionType::INVALID, "Referenced vertex table " + pg_table->FullTableName() +
		                                            " is not registered in the vertex tables.");
	}
}

// Helper function to validate primary keys in the source or destination tables
void CreatePropertyGraphFunction::ValidatePrimaryKeyInTable(ClientContext &context,
                                                            shared_ptr<PropertyGraphTable> &pg_table,
                                                            const vector<Identifier> &pk_columns) {
	auto table = GetPropertyGraphTableEntry(context, *pg_table);
	if (!table) {
		throw Exception(ExceptionType::INVALID, "Table with name " + pg_table->table_name + " does not exist");
	}

	for (const auto &pk : pk_columns) {
		if (!table->ColumnExists(pk)) {
			throw Exception(ExceptionType::INVALID,
			                "Primary key " + pk + " does not exist in table " + pg_table->table_name);
		}
	}
}

void CreatePropertyGraphFunction::ValidateEdgeKeys(ClientContext &context, shared_ptr<PropertyGraphTable> &edge_table,
                                                   optional_ptr<TableCatalogEntry> &table,
                                                   const case_insensitive_set_t &v_table_names) {
	auto &table_constraints = table->GetConstraints();

	ValidateKeys(edge_table, edge_table->source_reference, "source", edge_table->source_pk, edge_table->source_fk,
	             table_constraints);
	ValidateKeyColumnCount(*edge_table, edge_table->source_reference, "source", edge_table->source_pk,
	                       edge_table->source_fk);
	ValidateForeignKeyColumns(edge_table, edge_table->source_fk, table);

	ValidateKeys(edge_table, edge_table->destination_reference, "destination", edge_table->destination_pk,
	             edge_table->destination_fk, table_constraints);
	ValidateKeyColumnCount(*edge_table, edge_table->destination_reference, "destination", edge_table->destination_pk,
	                       edge_table->destination_fk);
	ValidateForeignKeyColumns(edge_table, edge_table->destination_fk, table);

	ValidateVertexTableRegistration(edge_table->source_pg_table, v_table_names);
	ValidatePrimaryKeyInTable(context, edge_table->source_pg_table, edge_table->source_pk);
	ValidateVertexTableRegistration(edge_table->destination_pg_table, v_table_names);
	ValidatePrimaryKeyInTable(context, edge_table->destination_pg_table, edge_table->destination_pk);
}

unique_ptr<FunctionData> CreatePropertyGraphFunction::CreatePropertyGraphBind(ClientContext &context,
                                                                              TableFunctionBindInput &input,
                                                                              vector<LogicalType> &return_types,
                                                                              vector<Identifier> &names) {
	names.emplace_back("Success");
	return_types.emplace_back(LogicalType::BOOLEAN);
	auto duckpgq_state = GetDuckPGQState(context);

	// The bind data takes the statement: the connection's parse data is replaced by the next statement it plans.
	auto parse_data = duckpgq_state->TakeParseData("create_property_graph", "CREATE PROPERTY GRAPH");
	auto &duckpgq_parse_data = parse_data->Cast<DuckPGQParseData>();
	auto &statement = duckpgq_parse_data.statement->Cast<CreateStatement>();
	auto &info = statement.info->Cast<CreatePropertyGraphInfo>();
	// Record where the graph lives so qualified references can be checked; the schema must exist like for a table.
	auto graph_name = DuckPGQState::ResolvePropertyGraphName(context, info.GetQualifiedName());
	Catalog::GetSchema(context, graph_name.Catalog(), graph_name.Schema());
	info.SetQualifiedName(graph_name);
	auto pg_table = duckpgq_state->registered_property_graphs.find(info.property_graph_name);

	if (pg_table != duckpgq_state->registered_property_graphs.end() &&
	    info.on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
		throw Exception(ExceptionType::INVALID,
		                "Property graph table with name " + info.property_graph_name + " already exists");
	}

	ValidateTables(context, info, info.vertex_tables, info.edge_tables);
	return make_uniq<CreatePropertyGraphBindData>(std::move(parse_data), info);
}

void CreatePropertyGraphFunction::ValidateTables(ClientContext &context, CreatePropertyGraphInfo &info,
                                                 vector<shared_ptr<PropertyGraphTable>> &vertex_tables,
                                                 vector<shared_ptr<PropertyGraphTable>> &edge_tables) {
	for (auto &vertex_table : vertex_tables) {
		try {
			BindPropertyGraphTable(context, vertex_table);

			auto table = GetPropertyGraphTableEntry(context, *vertex_table);
			if (!table) {
				throw Exception(ExceptionType::INVALID,
				                "Table with name " + vertex_table->table_name + " does not exist");
			}
			CheckPropertyGraphTableColumns(vertex_table, table);
			CheckPropertyGraphTableLabels(vertex_table, table);
		} catch (CatalogException &e) {
			auto table = GetPropertyGraphView(context, vertex_table);
			if (table) {
				throw Exception(ExceptionType::INVALID, "Found a view with name " + vertex_table->table_name +
				                                            ". Creating property graph tables over views is "
				                                            "currently not supported.");
			}
			throw Exception(ExceptionType::INVALID, e.what());
		} catch (BinderException &e) {
			throw Exception(ExceptionType::INVALID, "Catalog '" + vertex_table->catalog_name + "' does not exist!");
		}
	}

	// Edge tables may reference every vertex table of the graph, including ones that were not validated here.
	case_insensitive_set_t v_table_names;
	for (auto &vertex_table : info.vertex_tables) {
		v_table_names.insert(vertex_table->FullTableName());
		if (vertex_table->hasTableNameAlias()) {
			v_table_names.insert(vertex_table->table_name_alias.GetIdentifierName());
		}
	}

	for (auto &edge_table : edge_tables) {
		optional_ptr<TableCatalogEntry> table;
		// Only the binding of the edge table itself is covered: its errors are reported as a missing catalog or a view.
		try {
			BindPropertyGraphTable(context, edge_table);
			table = GetPropertyGraphTableEntry(context, *edge_table);
			if (!table) {
				throw Exception(ExceptionType::INVALID,
				                "Table with name " + edge_table->table_name + " does not exist");
			}
			CheckPropertyGraphTableColumns(edge_table, table);
			CheckPropertyGraphTableLabels(edge_table, table);
			BindPropertyGraphReference(context, edge_table->source_catalog, edge_table->source_schema);
			BindPropertyGraphReference(context, edge_table->destination_catalog, edge_table->destination_schema);
		} catch (CatalogException &e) {
			auto view = GetPropertyGraphView(context, edge_table);
			if (view) {
				throw Exception(ExceptionType::INVALID, "Found a view with name " + edge_table->table_name +
				                                            ". Creating property graph tables over views is "
				                                            "currently not supported.");
			}
			throw Exception(ExceptionType::INVALID, e.what());
		} catch (BinderException &e) {
			throw Exception(ExceptionType::INVALID, "Catalog '" + edge_table->catalog_name + "' does not exist!");
		}
		// The transform links only references written with the qualifiers of their vertex table.
		ResolveVertexReference(context, info, edge_table->source_pg_table, edge_table->source_catalog,
		                       edge_table->source_schema, edge_table->source_reference);
		ResolveVertexReference(context, info, edge_table->destination_pg_table, edge_table->destination_catalog,
		                       edge_table->destination_schema, edge_table->destination_reference);
		ValidateEdgeKeys(context, edge_table, table, v_table_names);
	}
}

//! The check runs on a separate connection, so the table is named by the catalog entry it resolved to in the user's
//! context (the property graph itself keeps an unqualified name when the search path resolved it).
static string ResolvedTableRef(ClientContext &context, const shared_ptr<PropertyGraphTable> &table,
                               const string &alias) {
	auto entry = GetPropertyGraphTableEntry(context, *table);
	if (!entry) {
		return DuckPGQSQL::TableRef(*table, alias);
	}
	return DuckPGQSQL::TableRef(entry->ParentCatalog().GetName(), entry->ParentSchema().name, entry->name, alias);
}

//! Whether DuckDB itself enforces edge_keys -> vertex_table(vertex_keys) through a FOREIGN KEY constraint.
static bool HasEnforcedForeignKey(const TableCatalogEntry &edge_entry, const vector<Identifier> &edge_keys,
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

//! The property graph declares that every edge key references a vertex row (SOURCE KEY ... REFERENCES ...). SQL/PGQ
//! calls an edge whose key matches no vertex an "incomplete edge" (ISO/IEC 9075-16, 9.5). Verify the declaration once,
//! when the graph is created, so that the MATCH translation can rely on it (see VertexEliminationPlanner). Rows
//! modified after creation are not re-checked. An edge with a NULL key component references nothing and is never
//! matched; it is accepted. A FOREIGN KEY constraint already guarantees the reference and skips the scan.
//! Returns false when the data could not be inspected (tables that are not yet committed are invisible to the
//! separate connection); the graph is then created unverified and the MATCH translation keeps the vertex joins.
static bool CheckEdgeKeysReferenceVertices(ClientContext &context, Connection &connection,
                                           const shared_ptr<PropertyGraphTable> &edge_table_p, const string &side,
                                           const vector<Identifier> &edge_keys,
                                           const shared_ptr<PropertyGraphTable> &vertex_table_p,
                                           const vector<Identifier> &vertex_keys) {
	if (edge_keys.empty() || edge_keys.size() != vertex_keys.size()) {
		return true;
	}
	auto &edge_table = *edge_table_p;
	auto &vertex_table = *vertex_table_p;
	auto edge_entry = GetPropertyGraphTableEntry(context, *edge_table_p);
	if (edge_entry && HasEnforcedForeignKey(*edge_entry, edge_keys, vertex_table, vertex_keys)) {
		return true;
	}
	vector<string> not_null;
	vector<string> matches;
	vector<string> projections;
	for (idx_t i = 0; i < edge_keys.size(); i++) {
		auto edge_column = DuckPGQSQL::Column(edge_keys[i], string("e"));
		not_null.push_back(edge_column + " IS NOT NULL");
		matches.push_back(DuckPGQSQL::Column(vertex_keys[i], string("v")) + " = " + edge_column);
		projections.push_back(edge_column);
	}
	std::ostringstream query;
	query << "SELECT " << StringUtil::Join(projections, ", ") << " FROM "
	      << ResolvedTableRef(context, edge_table_p, "e") << " WHERE " << StringUtil::Join(not_null, " AND ")
	      << " AND NOT EXISTS (SELECT 1 FROM " << ResolvedTableRef(context, vertex_table_p, "v") << " WHERE "
	      << StringUtil::Join(matches, " AND ") << ") LIMIT 1";
	auto result = connection.Query(query.str());
	if (result->HasError()) {
		if (result->GetErrorObject().Type() == ExceptionType::CATALOG) {
			return false;
		}
		throw Exception(ExceptionType::INVALID, "Could not verify that the " + side + " key of edge table " +
		                                            edge_table.table_name + " references " + vertex_table.table_name +
		                                            ": " + result->GetError());
	}
	auto chunk = result->Fetch();
	if (!chunk || chunk->size() == 0) {
		return true;
	}
	vector<string> values;
	for (idx_t i = 0; i < edge_keys.size(); i++) {
		values.push_back(chunk->GetValue(i, 0).ToString());
	}
	throw ConstraintException("Incomplete edge: a row of edge table %s has %s key (%s) = (%s), which references no row "
	                          "in vertex table %s (%s). Every edge key must reference an existing vertex; fix or "
	                          "remove the row before creating the property graph.",
	                          edge_table.table_name.GetIdentifierName(), side, StringUtil::Join(edge_keys, ", "),
	                          StringUtil::Join(values, ", "), vertex_table.table_name.GetIdentifierName(),
	                          StringUtil::Join(vertex_keys, ", "));
}

unique_ptr<GlobalTableFunctionState>
CreatePropertyGraphFunction::CreatePropertyGraphInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<CreatePropertyGraphGlobalData>();
}

void CreatePropertyGraphFunction::CreatePropertyGraphFunc(ClientContext &context, TableFunctionInput &data_p,
                                                          DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<CreatePropertyGraphBindData>();
	auto pg_info = bind_data.create_pg_info;
	auto duckpgq_state = GetDuckPGQState(context);

	DuckPGQState::CheckPersistable(context, StatementType::CREATE_STATEMENT);
	duckpgq_state->InitializeInternalTable(context);
	auto new_conn = make_shared_ptr<Connection>(*context.db);
	// The registry of this connection includes the graphs created and dropped earlier in its transaction.
	auto &registry = duckpgq_state->registered_property_graphs;
	if (registry.find(pg_info->property_graph_name) != registry.end()) {
		if (pg_info->on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
			throw Exception(ExceptionType::INVALID,
			                "Property graph " + pg_info->property_graph_name + " is already registered");
		}
		if (pg_info->on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			return; // Do nothing and silently return
		}
	}

	// Verify the data before anything is registered, so that a failed CREATE leaves no trace and CREATE OR REPLACE
	// keeps the previous definition.
	pg_info->verified = true;
	for (auto &edge_table : pg_info->edge_tables) {
		pg_info->verified &= VerifyEdgeTable(context, *new_conn, edge_table);
	}
	StorePropertyGraph(context, *pg_info);
}

bool CreatePropertyGraphFunction::VerifyEdgeTable(ClientContext &context, Connection &connection,
                                                  const shared_ptr<PropertyGraphTable> &edge_table) {
	auto source_verified =
	    CheckEdgeKeysReferenceVertices(context, connection, edge_table, "source", edge_table->source_fk,
	                                   edge_table->source_pg_table, edge_table->source_pk);
	auto destination_verified =
	    CheckEdgeKeysReferenceVertices(context, connection, edge_table, "destination", edge_table->destination_fk,
	                                   edge_table->destination_pg_table, edge_table->destination_pk);
	return source_verified && destination_verified;
}

vector<string> CreatePropertyGraphFunction::PropertyGraphRows(const CreatePropertyGraphInfo &info,
                                                              const Identifier &holding_catalog) {
	auto pg_info = &info;
	// Every name is written as an escaped string literal: graph, table, label and column names may contain quotes.
	auto graph_name = DuckPGQSQL::StringLiteral(pg_info->property_graph_name);
	auto &catalog = pg_info->GetQualifiedName().Catalog();
	auto graph_catalog = DuckPGQSQL::StringLiteral(catalog == holding_catalog ? Identifier() : catalog);
	auto graph_schema = DuckPGQSQL::StringLiteral(pg_info->GetQualifiedName().Schema());
	auto verified = pg_info->verified ? "true" : "false";
	auto optional_literal = [](const Identifier &value) {
		return value.empty() ? string("NULL") : DuckPGQSQL::StringLiteral(value);
	};

	vector<string> rows;
	for (const auto &v_table : pg_info->vertex_tables) {
		vector<string> fields;
		fields.push_back(graph_name);
		fields.push_back(DuckPGQSQL::StringLiteral(v_table->table_name));
		fields.push_back(DuckPGQSQL::StringLiteral(v_table->main_label));
		fields.push_back("true"); // is_vertex_table
		for (idx_t i = 0; i < 6; i++) {
			fields.push_back("NULL"); // source_table, source_pk, source_fk, destination_table, destination_pk, _fk
		}
		fields.push_back(optional_literal(v_table->discriminator));
		fields.push_back(v_table->discriminator.empty() ? "NULL" : DuckPGQSQL::StringListLiteral(v_table->sub_labels));
		fields.push_back(DuckPGQSQL::StringLiteral(v_table->catalog_name));
		fields.push_back(DuckPGQSQL::StringLiteral(v_table->schema_name));
		for (idx_t i = 0; i < 4; i++) {
			fields.push_back("NULL"); // source and destination table catalog and schema
		}
		fields.push_back(DuckPGQSQL::StringListLiteral(v_table->column_names));
		fields.push_back(DuckPGQSQL::StringListLiteral(v_table->column_aliases));
		fields.push_back(graph_catalog);
		fields.push_back(graph_schema);
		fields.push_back(verified);
		rows.push_back("(" + StringUtil::Join(fields, ", ") + ")");
	}

	for (const auto &e_table : pg_info->edge_tables) {
		vector<string> fields;
		fields.push_back(graph_name);
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->table_name));
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->main_label));
		fields.push_back("false"); // is_vertex_table
		// Persist physical vertex names: table aliases only exist in the CREATE statement.
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->source_pg_table->table_name));
		fields.push_back(DuckPGQSQL::StringListLiteral(e_table->source_pk));
		fields.push_back(DuckPGQSQL::StringListLiteral(e_table->source_fk));
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->destination_pg_table->table_name));
		fields.push_back(DuckPGQSQL::StringListLiteral(e_table->destination_pk));
		fields.push_back(DuckPGQSQL::StringListLiteral(e_table->destination_fk));
		fields.push_back(optional_literal(e_table->discriminator));
		fields.push_back(e_table->discriminator.empty() ? "NULL" : DuckPGQSQL::StringListLiteral(e_table->sub_labels));
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->catalog_name));
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->schema_name));
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->source_pg_table->catalog_name));
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->source_pg_table->schema_name));
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->destination_pg_table->catalog_name));
		fields.push_back(DuckPGQSQL::StringLiteral(e_table->destination_pg_table->schema_name));
		fields.push_back(DuckPGQSQL::StringListLiteral(e_table->column_names));
		fields.push_back(DuckPGQSQL::StringListLiteral(e_table->column_aliases));
		fields.push_back(graph_catalog);
		fields.push_back(graph_schema);
		fields.push_back(verified);
		rows.push_back("(" + StringUtil::Join(fields, ", ") + ")");
	}

	return rows;
}

void CreatePropertyGraphFunction::StorePropertyGraph(ClientContext &context, CreatePropertyGraphInfo &info) {
	GetDuckPGQState(context)->StagePropertyGraph(info.property_graph_name, info.Copy());
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterCreatePropertyGraphTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(CreatePropertyGraphFunction());
}

} // namespace duckdb
