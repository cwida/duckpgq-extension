#include "duckpgq_state.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckpgq/core/functions/table/create_property_graph.hpp"
#include "duckpgq/core/utils/duckpgq_sql.hpp"
#include "duckdb/planner/binder.hpp"

namespace duckdb {

void DuckPGQState::EnsureInitialized(ClientContext &context) {
	if (initialized.load(std::memory_order_acquire)) {
		return;
	}
	// The state is created lazily by the first statement that needs it, possibly from several threads of one
	// connection at once. Only one of them initializes; the others wait here until it is done.
	std::lock_guard<std::mutex> guard(initialization_lock);
	if (initialized.load(std::memory_order_relaxed)) {
		return;
	}
	// An earlier attempt may have failed halfway through loading the persisted property graphs.
	registered_property_graphs.clear();
	// Run on a fresh connection: the calling context is in the middle of its own query.
	auto connection = make_shared_ptr<Connection>(*context.db);
	// Only reads: the internal table is created by the first statement that defines a graph, so that a query leaves a
	// database without property graphs unchanged.
	bool has_internal_table = false;
	connection->context->RunFunctionInTransaction(
	    [&]() { has_internal_table = InternalTableExists(*connection->context); });
	if (has_internal_table) {
		RetrievePropertyGraphs(connection);
	}
	initialized.store(true, std::memory_order_release);
}

bool DuckPGQState::InternalTableExists(ClientContext &context) {
	QualifiedName name(Identifier(), Identifier(), Identifier("__duckpgq_internal"));
	return Catalog::GetEntry<TableCatalogEntry>(context, name, OnEntryNotFound::RETURN_NULL) != nullptr;
}

void DuckPGQState::InitializeInternalTable(ClientContext &context) {
	Connection connection(*context.db);
	CreateInternalTable(connection);
}

Identifier DuckPGQState::InternalTableDatabase(ClientContext &context) {
	return DatabaseManager::Get(context).GetDefaultDatabase();
}

void DuckPGQState::CheckPersistable(ClientContext &context, StatementType type) {
	auto database_name = InternalTableDatabase(context);
	if (database_name.empty()) {
		return;
	}
	auto database = DatabaseManager::Get(context).GetDatabase(context, database_name);
	if (database && database->IsReadOnly()) {
		throw InvalidInputException(
		    "Cannot execute statement of type \"%s\" on database \"%s\" which is attached in read-only mode!",
		    StatementTypeToString(type), database_name.GetIdentifierName());
	}
}

void DuckPGQState::CreateInternalTable(Connection &connection) {
	// Connections initialize their state independently, so several of them can reach this statement at the same
	// time; without serialization all but one fail with a catalog write-write conflict on the table. The lock is
	// process-wide because the catalog conflict is per database and a per-database lock has no stable home in the
	// DuckDB API; it covers a few autocommitted statements per connection, so the contention is negligible.
	static std::mutex create_internal_table_lock;
	std::lock_guard<std::mutex> guard(create_internal_table_lock);
	auto query = connection.Query("CREATE TABLE IF NOT EXISTS __duckpgq_internal ("
	                              "property_graph varchar, "
	                              "table_name varchar, "
	                              "label varchar, "
	                              "is_vertex_table boolean, "
	                              "source_table varchar, "
	                              "source_pk varchar[], "
	                              "source_fk varchar[], "
	                              "destination_table varchar, "
	                              "destination_pk varchar[], "
	                              "destination_fk varchar[], "
	                              "discriminator varchar, "
	                              "sub_labels varchar[], "
	                              "catalog varchar, "
	                              "schema varchar,"
	                              "source_catalog varchar, "
	                              "source_schema varchar, "
	                              "destination_catalog varchar, "
	                              "destination_schema varchar, "
	                              "properties varchar[], "
	                              "column_aliases varchar[], "
	                              "graph_catalog varchar, "
	                              "graph_schema varchar, "
	                              "verified boolean"
	                              ")");
	if (query->HasError()) {
		throw TransactionException(query->GetError());
	}
	// Databases written before graphs recorded their qualification only have the first 20 columns, and databases
	// written before the incomplete-edge check have no verified column (NULL: not verified).
	for (auto column : {"graph_catalog VARCHAR", "graph_schema VARCHAR", "verified BOOLEAN"}) {
		auto alter =
		    connection.Query(StringUtil::Format("ALTER TABLE __duckpgq_internal ADD COLUMN IF NOT EXISTS %s", column));
		if (alter->HasError()) {
			throw TransactionException(alter->GetError());
		}
	}
}

void DuckPGQState::RetrievePropertyGraphs(const shared_ptr<Connection> &connection) {
	// Retrieve and process vertex property graphs
	auto vertex_property_graphs = connection->Query("SELECT * FROM __duckpgq_internal WHERE is_vertex_table");
	ProcessPropertyGraphs(*connection->context, vertex_property_graphs, true);

	// Retrieve and process edge property graphs
	auto edge_property_graphs = connection->Query("SELECT * FROM __duckpgq_internal WHERE NOT is_vertex_table");
	ProcessPropertyGraphs(*connection->context, edge_property_graphs, false);
}

void DuckPGQState::ProcessPropertyGraphs(ClientContext &context, unique_ptr<QueryResult> &property_graphs,
                                         bool is_vertex) {
	if (!property_graphs || property_graphs->HasError()) {
		throw std::runtime_error("Failed to fetch property graphs or invalid result type.");
	}

	while (auto chunk = property_graphs->Fetch()) {
		for (idx_t i = 0; i < chunk->size(); i++) {
			auto table = make_shared_ptr<PropertyGraphTable>();

			// Extract and validate common properties
			table->table_name = Identifier(chunk->GetValue(1, i).GetValue<string>());
			table->main_label = Identifier(chunk->GetValue(2, i).GetValue<string>());
			table->is_vertex_table = chunk->GetValue(3, i).GetValue<bool>();

			// Handle discriminator and sub-labels
			const auto &discriminator = chunk->GetValue(10, i).GetValue<string>();
			if (discriminator != "NULL") {
				table->discriminator = Identifier(discriminator);
				auto sublabels = ListValue::GetChildren(chunk->GetValue(11, i));
				for (const auto &sublabel : sublabels) {
					table->sub_labels.emplace_back(sublabel.GetValue<string>());
				}
			}

			// Extract catalog and schema names
			if (chunk->ColumnCount() > 12) {
				table->catalog_name = Identifier(chunk->GetValue(12, i).GetValue<string>());
				table->schema_name = Identifier(chunk->GetValue(13, i).GetValue<string>());
			} else {
				table->catalog_name = Identifier();
				table->schema_name = Identifier::DefaultSchema();
			}
			if (chunk->ColumnCount() > 14) {
				table->source_catalog = Identifier(chunk->GetValue(14, i).GetValue<string>());
				table->source_schema = Identifier(chunk->GetValue(15, i).GetValue<string>());
				table->destination_catalog = Identifier(chunk->GetValue(16, i).GetValue<string>());
				table->destination_schema = Identifier(chunk->GetValue(17, i).GetValue<string>());
			} else {
				table->source_catalog = Identifier();
				table->source_schema = Identifier::DefaultSchema();
				table->destination_catalog = Identifier();
				table->destination_schema = Identifier::DefaultSchema();
			}
			if (chunk->ColumnCount() > 18) {
				// read properties
				auto properties = ListValue::GetChildren(chunk->GetValue(18, i));
				for (const auto &property : properties) {
					table->column_names.emplace_back(property.GetValue<string>());
				}
				auto column_aliases = ListValue::GetChildren(chunk->GetValue(19, i));
				for (const auto &alias : column_aliases) {
					table->column_aliases.emplace_back(alias.GetValue<string>());
				}
			} else {
				table->all_columns = true;
			}

			// Additional edge-specific handling
			if (!is_vertex) {
				PopulateEdgeSpecificFields(chunk, i, *table);
			}

			// An empty catalog is the database that holds the row, under the name it has now; rows written before
			// graphs recorded their qualification have neither and resolve to the defaults.
			auto graph_catalog = DatabaseManager::GetDefaultDatabase(context);
			auto graph_schema = Identifier::DefaultSchema();
			if (chunk->ColumnCount() > 21) {
				auto catalog_value = chunk->GetValue(20, i);
				auto schema_value = chunk->GetValue(21, i);
				if (!catalog_value.IsNull() && !catalog_value.GetValue<string>().empty()) {
					graph_catalog = Identifier(catalog_value.GetValue<string>());
				}
				if (!schema_value.IsNull() && !schema_value.GetValue<string>().empty()) {
					graph_schema = Identifier(schema_value.GetValue<string>());
				}
			}
			bool verified = false;
			if (chunk->ColumnCount() > 22) {
				auto verified_value = chunk->GetValue(22, i);
				verified = !verified_value.IsNull() && verified_value.GetValue<bool>();
			}
			QualifiedName graph_name(graph_catalog, graph_schema, Identifier(chunk->GetValue(0, i).GetValue<string>()));
			RegisterPropertyGraph(table, graph_name, is_vertex, verified);
		}
	}
}

void DuckPGQState::PopulateEdgeSpecificFields(unique_ptr<DataChunk> &chunk, idx_t row_idx, PropertyGraphTable &table) {
	table.source_reference = Identifier(chunk->GetValue(4, row_idx).GetValue<string>());
	ExtractListValues(chunk->GetValue(5, row_idx), table.source_pk);
	ExtractListValues(chunk->GetValue(6, row_idx), table.source_fk);
	table.destination_reference = Identifier(chunk->GetValue(7, row_idx).GetValue<string>());
	ExtractListValues(chunk->GetValue(8, row_idx), table.destination_pk);
	ExtractListValues(chunk->GetValue(9, row_idx), table.destination_fk);
}

void DuckPGQState::ExtractListValues(const Value &list_value, vector<Identifier> &output) {
	auto children = ListValue::GetChildren(list_value);
	output.reserve(output.size() + children.size());
	for (const auto &child : children) {
		output.emplace_back(child.GetValue<string>());
	}
}

void DuckPGQState::RegisterPropertyGraph(const shared_ptr<PropertyGraphTable> &table, const QualifiedName &graph_name,
                                         bool is_vertex, bool verified) {
	auto name = graph_name.Name().GetIdentifierName();
	// Ensure the property graph exists in the registry
	if (registered_property_graphs.find(name) == registered_property_graphs.end()) {
		auto info = make_uniq<CreatePropertyGraphInfo>(name);
		info->SetQualifiedName(graph_name);
		info->verified = true;
		registered_property_graphs[name] = std::move(info);
	}

	auto &pg_info = registered_property_graphs[name]->Cast<CreatePropertyGraphInfo>();
	// A graph is verified only if every persisted row says so.
	pg_info.verified = pg_info.verified && verified;
	pg_info.label_map[table->main_label.GetIdentifierName()] = table;

	if (!table->discriminator.empty()) {
		for (const auto &label : table->sub_labels) {
			pg_info.label_map[label.GetIdentifierName()] = table;
		}
	}

	if (is_vertex) {
		pg_info.vertex_tables.push_back(table);
	} else {
		table->source_pg_table =
		    pg_info.GetTableByName(table->source_catalog.GetIdentifierName(), table->source_schema.GetIdentifierName(),
		                           table->source_reference.GetIdentifierName());
		D_ASSERT(table->source_pg_table);
		table->destination_pg_table = pg_info.GetTableByName(table->destination_catalog.GetIdentifierName(),
		                                                     table->destination_schema.GetIdentifierName(),
		                                                     table->destination_reference.GetIdentifierName());
		D_ASSERT(table->destination_pg_table);
		pg_info.edge_tables.push_back(table);
	}
}

unique_ptr<ParserExtensionParseData> DuckPGQState::TakeParseData(const string &function_name, const string &statement) {
	if (!parse_data) {
		throw BinderException("%s cannot be called directly, use the %s statement", function_name, statement);
	}
	return std::move(parse_data);
}

void DuckPGQState::QueryEnd() {
	parse_data.reset();
	for (const auto &csr_id : csr_to_delete) {
		csr_list.erase(csr_id);
		csr_vertex_values.erase(csr_id);
	}
	csr_to_delete.clear();
	next_csr_id = 0;
}

void DuckPGQState::StagePropertyGraph(const string &name, unique_ptr<CreateInfo> info) {
	auto entry = registered_property_graphs.find(name);
	// Only the first change of a graph in a transaction records its pre-image.
	if (undo_log.find(name) == undo_log.end()) {
		undo_log[name] = entry == registered_property_graphs.end() ? nullptr : entry->second->Copy();
	}
	if (info) {
		registered_property_graphs[name] = std::move(info);
	} else if (entry != registered_property_graphs.end()) {
		registered_property_graphs.erase(entry);
	}
}

void DuckPGQState::TransactionBegin(MetaTransaction &, ClientContext &) {
	undo_log.clear();
}

void DuckPGQState::TransactionCommit(MetaTransaction &, ClientContext &context) {
	if (undo_log.empty()) {
		return;
	}
	auto changed = std::move(undo_log);
	undo_log.clear();
	// Persist before publishing: a connection that initializes its state meanwhile loads the graphs from the table.
	PersistPropertyGraphs(context, changed);
	for (auto &other_context : ConnectionManager::Get(*context.db).GetConnectionList()) {
		if (other_context.get() == &context) {
			continue;
		}
		auto other_state = other_context->registered_state->Get<DuckPGQState>("duckpgq");
		if (!other_state) {
			continue;
		}
		for (auto &change : changed) {
			auto entry = registered_property_graphs.find(change.first);
			if (entry == registered_property_graphs.end()) {
				other_state->registered_property_graphs.erase(change.first);
			} else {
				other_state->registered_property_graphs[change.first] = entry->second->Copy();
			}
		}
	}
}

void DuckPGQState::TransactionRollback(MetaTransaction &, ClientContext &) {
	for (auto &change : undo_log) {
		if (change.second) {
			registered_property_graphs[change.first] = std::move(change.second);
		} else {
			registered_property_graphs.erase(change.first);
		}
	}
	undo_log.clear();
}

void DuckPGQState::PersistPropertyGraphs(ClientContext &context,
                                         const case_insensitive_map_t<unique_ptr<CreateInfo>> &changed) {
	// The user's transaction has already committed and its context is still busy, so a separate connection writes the
	// rows. A failure here cannot undo that commit; it is reported as the error of the committing statement.
	Connection connection(*context.db);
	auto holding_catalog = InternalTableDatabase(context);
	connection.BeginTransaction();
	auto run = [&](const string &query) {
		auto result = connection.Query(query);
		if (result->HasError()) {
			connection.Rollback();
			throw TransactionException("Could not persist the property graphs of the committed transaction: %s",
			                           result->GetError());
		}
	};
	for (auto &change : changed) {
		// Graph names are case-insensitive, like the keys of the registry.
		run("DELETE FROM __duckpgq_internal WHERE lower(property_graph) = lower(" +
		    DuckPGQSQL::StringLiteral(change.first) + ")");
		auto entry = registered_property_graphs.find(change.first);
		if (entry == registered_property_graphs.end()) {
			continue;
		}
		auto rows = CreatePropertyGraphFunction::PropertyGraphRows(entry->second->Cast<CreatePropertyGraphInfo>(),
		                                                           holding_catalog);
		if (rows.empty()) {
			continue;
		}
		run("INSERT INTO __duckpgq_internal VALUES " + StringUtil::Join(rows, ", "));
	}
	connection.Commit();
}

QualifiedName DuckPGQState::ResolvePropertyGraphName(ClientContext &context, const QualifiedName &pg_name) {
	auto resolved = pg_name;
	// A lone qualifier ("x.g") is a schema unless x names a catalog, like DuckDB does for tables.
	Binder::BindSchemaOrCatalog(context, resolved);
	auto catalog = resolved.Catalog();
	auto schema = resolved.Schema();
	if (catalog.empty()) {
		catalog = DatabaseManager::GetDefaultDatabase(context);
	}
	if (schema.empty()) {
		schema = Identifier::DefaultSchema();
	}
	return QualifiedName(std::move(catalog), std::move(schema), resolved.Name());
}

optional_ptr<CreatePropertyGraphInfo> DuckPGQState::TryGetPropertyGraph(ClientContext &context,
                                                                        const QualifiedName &pg_name) {
	auto entry = registered_property_graphs.find(pg_name.Name().GetIdentifierName());
	if (entry == registered_property_graphs.end()) {
		return nullptr;
	}
	auto &info = entry->second->Cast<CreatePropertyGraphInfo>();
	if (pg_name.Path().size() > 1) {
		// Graph names are unique per database, but a qualifier must match where the graph was created.
		auto requested = ResolvePropertyGraphName(context, pg_name);
		auto &stored = info.GetQualifiedName();
		if (requested.Catalog() != stored.Catalog() || requested.Schema() != stored.Schema()) {
			return nullptr;
		}
	}
	return &info;
}

CreatePropertyGraphInfo *DuckPGQState::GetPropertyGraph(ClientContext &context, const QualifiedName &pg_name) {
	auto info = TryGetPropertyGraph(context, pg_name);
	if (!info) {
		throw BinderException("Property graph %s does not exist", pg_name.ToString());
	}
	return info.get();
}

CreatePropertyGraphInfo *DuckPGQState::GetPropertyGraph(const string &pg_name) {
	auto pg_table_entry = registered_property_graphs.find(pg_name);
	if (pg_table_entry == registered_property_graphs.end()) {
		throw BinderException("Property graph %s does not exist", pg_name);
	}
	return reinterpret_cast<CreatePropertyGraphInfo *>(pg_table_entry->second.get());
}

CSR &DuckPGQState::FindCSR(int32_t id, const string &function_name) {
	auto csr_entry = csr_list.find(id);
	if (csr_entry == csr_list.end()) {
		throw InvalidInputException("CSR not found. Is the graph populated?");
	}
	auto &csr = *csr_entry->second;
	// create_csr_vertex enters a CSR into csr_list only once its vertices are built
	if (!csr.initialized_v) {
		throw InternalException("CSR %d read by %s has no vertices", id, function_name);
	}
	return csr;
}

CSR &DuckPGQState::GetCSR(int32_t id, const string &function_name) {
	lock_guard<mutex> guard(csr_lock);
	return FindCSR(id, function_name);
}

void DuckPGQState::ResetPathFindingStrategy() {
	lock_guard<mutex> lock(path_finding_strategy_lock);
	path_finding_strategy.clear();
}

void DuckPGQState::RecordPathFindingStrategy(const string &key, const string &value) {
	lock_guard<mutex> lock(path_finding_strategy_lock);
	for (auto &entry : path_finding_strategy) {
		if (entry.first == key) {
			entry.second = value;
			return;
		}
	}
	path_finding_strategy.emplace_back(key, value);
}

string DuckPGQState::GetPathFindingStrategy() {
	lock_guard<mutex> lock(path_finding_strategy_lock);
	string result;
	for (auto &entry : path_finding_strategy) {
		if (!result.empty()) {
			result += ";";
		}
		result += entry.first + "=" + entry.second;
	}
	return result;
}

CSRVertexValuesBase &DuckPGQState::GetCSRVertexValues(int32_t id, const string &function_name,
                                                      const std::function<unique_ptr<CSRVertexValuesBase>()> &make) {
	lock_guard<mutex> guard(csr_lock);
	csr_to_delete.insert(id);
	auto &slot = csr_vertex_values[id][function_name];
	if (!slot) {
		slot = make();
	}
	return *slot;
}

optional_ptr<CSR> DuckPGQState::TryGetCSR(int32_t id) {
	lock_guard<mutex> guard(csr_lock);
	auto csr_entry = csr_list.find(id);
	if (csr_entry == csr_list.end()) {
		return nullptr;
	}
	return csr_entry->second.get();
}

CSR &DuckPGQState::GetCompleteCSR(int32_t id, const string &function_name) {
	lock_guard<mutex> guard(csr_lock);
	auto &csr = FindCSR(id, function_name);
	if (!csr.initialized_e) {
		csr.InitializeWithoutEdges();
	}
	return csr;
}

} // namespace duckdb
