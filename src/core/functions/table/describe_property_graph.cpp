#include "duckpgq/core/functions/table/describe_property_graph.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include <duckpgq/core/functions/table.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/parser/parsed_data/create_property_graph_info.hpp>
#include <duckpgq_state.hpp>

#include <algorithm>

namespace duckdb {

static LogicalType PropertyType() {
	child_list_t<LogicalType> children;
	children.emplace_back("name", LogicalType::VARCHAR);
	children.emplace_back("column_name", LogicalType::VARCHAR);
	children.emplace_back("type", LogicalType::VARCHAR);
	return LogicalType::STRUCT(std::move(children));
}

static Value NullableValue(const Identifier &identifier) {
	return identifier.empty() ? Value() : Value(identifier.GetIdentifierName());
}

static Value IdentifierList(const vector<Identifier> &identifiers) {
	vector<Value> values;
	for (const auto &identifier : identifiers) {
		values.emplace_back(identifier.GetIdentifierName());
	}
	return Value::LIST(LogicalType::VARCHAR, std::move(values));
}

//! The table behind an element table, or nullptr when it no longer exists or is no longer a table.
static optional_ptr<TableCatalogEntry> TryGetElementTable(ClientContext &context, const PropertyGraphTable &table) {
	try {
		return GetPropertyGraphTableEntry(context, table);
	} catch (CatalogException &) {
		return nullptr;
	} catch (BinderException &) {
		return nullptr;
	}
}

//! Adds the catalog and schema of [table]: those of the table its name resolves to, or the stored qualification
//! when it no longer resolves to one (an unqualified name is stored without them).
static void AddTableQualification(vector<Value> &row, const PropertyGraphTable &table,
                                  optional_ptr<TableCatalogEntry> entry) {
	if (entry) {
		row.push_back(Value(entry->ParentCatalog().GetName().GetIdentifierName()));
		row.push_back(Value(entry->ParentSchema().name.GetIdentifierName()));
	} else {
		row.push_back(NullableValue(table.catalog_name));
		row.push_back(NullableValue(table.schema_name));
	}
}

static Value PropertyList(const PropertyGraphTable &table, optional_ptr<TableCatalogEntry> entry) {
	auto struct_type = PropertyType();
	vector<Value> properties;
	if (table.no_columns) {
		return Value::LIST(struct_type, std::move(properties));
	}
	vector<Identifier> columns = table.column_names;
	vector<Identifier> names;
	for (idx_t i = 0; i < table.column_names.size(); i++) {
		names.push_back(table.PropertyName(i));
	}
	if (table.all_columns && columns.empty() && entry) {
		// Graphs persisted before the properties were stored expose every column, in the order CREATE uses.
		for (auto &column : entry->GetColumns().Logical()) {
			columns.push_back(column.GetName());
		}
		std::sort(columns.begin(), columns.end(), [](const Identifier &a, const Identifier &b) {
			return a.GetIdentifierName() < b.GetIdentifierName();
		});
		names = columns;
	}
	for (idx_t i = 0; i < columns.size(); i++) {
		Value type;
		if (entry && entry->ColumnExists(columns[i])) {
			type = Value(entry->GetColumn(columns[i]).GetType().ToString());
		}
		properties.push_back(Value::STRUCT(
		    struct_type, {Value(names[i].GetIdentifierName()), Value(columns[i].GetIdentifierName()), type}));
	}
	return Value::LIST(struct_type, std::move(properties));
}

static void AddEndpoint(ClientContext &context, vector<Value> &row, const PropertyGraphTable &edge, bool source) {
	auto &vertex = source ? edge.source_pg_table : edge.destination_pg_table;
	if (vertex) {
		AddTableQualification(row, *vertex, TryGetElementTable(context, *vertex));
		row.push_back(Value(vertex->table_name.GetIdentifierName()));
		row.push_back(Value(vertex->main_label.GetIdentifierName()));
	} else {
		row.push_back(NullableValue(source ? edge.source_catalog : edge.destination_catalog));
		row.push_back(NullableValue(source ? edge.source_schema : edge.destination_schema));
		row.push_back(Value((source ? edge.source_reference : edge.destination_reference).GetIdentifierName()));
		row.push_back(Value());
	}
	row.push_back(IdentifierList(source ? edge.source_pk : edge.destination_pk));
	row.push_back(IdentifierList(source ? edge.source_fk : edge.destination_fk));
}

static vector<Value> ElementRow(ClientContext &context, const CreatePropertyGraphInfo &info,
                                const PropertyGraphTable &table) {
	vector<Value> row;
	auto &graph_name = info.GetQualifiedName();
	row.push_back(Value(info.property_graph_name));
	row.push_back(NullableValue(graph_name.Catalog()));
	row.push_back(NullableValue(graph_name.Schema()));
	row.push_back(Value::BOOLEAN(table.is_vertex_table));
	auto entry = TryGetElementTable(context, table);
	AddTableQualification(row, table, entry);
	row.push_back(Value(table.table_name.GetIdentifierName()));
	row.push_back(Value(table.main_label.GetIdentifierName()));
	if (table.discriminator.empty()) {
		row.push_back(Value());
		row.push_back(Value());
	} else {
		row.push_back(Value(table.discriminator.GetIdentifierName()));
		row.push_back(IdentifierList(table.sub_labels));
	}
	if (table.is_vertex_table) {
		for (idx_t i = 0; i < 12; i++) {
			row.push_back(Value());
		}
	} else {
		AddEndpoint(context, row, table, true);
		AddEndpoint(context, row, table, false);
	}
	row.push_back(PropertyList(table, entry));
	return row;
}

unique_ptr<FunctionData> DescribePropertyGraphFunction::DescribePropertyGraphBind(ClientContext &context,
                                                                                  TableFunctionBindInput &input,
                                                                                  vector<LogicalType> &return_types,
                                                                                  vector<Identifier> &names) {
	auto duckpgq_state = GetDuckPGQState(context);
	auto result = make_uniq<DescribePropertyGraphBindData>();

	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("describe_property_graph: the property graph name must not be NULL");
	}
	auto property_graph_name = QualifiedName::Parse(input.inputs[0].GetValue<string>());
	auto property_graph = duckpgq_state->TryGetPropertyGraph(context, property_graph_name);
	if (!property_graph) {
		throw Exception(ExceptionType::INVALID,
		                "Property graph " + property_graph_name.ToString() + " does not exist.");
	}
	for (const auto &vertex_table : property_graph->vertex_tables) {
		result->rows.push_back(ElementRow(context, *property_graph, *vertex_table));
	}
	for (const auto &edge_table : property_graph->edge_tables) {
		result->rows.push_back(ElementRow(context, *property_graph, *edge_table));
	}

	auto add_column = [&](const char *name, const LogicalType &type) {
		names.emplace_back(name);
		return_types.push_back(type);
	};
	auto varchar_list = LogicalType::LIST(LogicalType::VARCHAR);
	add_column("property_graph", LogicalType::VARCHAR);
	add_column("property_graph_catalog", LogicalType::VARCHAR);
	add_column("property_graph_schema", LogicalType::VARCHAR);
	add_column("is_vertex_table", LogicalType::BOOLEAN);
	add_column("table_catalog", LogicalType::VARCHAR);
	add_column("table_schema", LogicalType::VARCHAR);
	add_column("table_name", LogicalType::VARCHAR);
	add_column("label", LogicalType::VARCHAR);
	add_column("discriminator", LogicalType::VARCHAR);
	add_column("sub_labels", varchar_list);
	for (auto endpoint : {"source", "destination"}) {
		auto prefix = string(endpoint);
		add_column((prefix + "_table_catalog").c_str(), LogicalType::VARCHAR);
		add_column((prefix + "_table_schema").c_str(), LogicalType::VARCHAR);
		add_column((prefix + "_table").c_str(), LogicalType::VARCHAR);
		add_column((prefix + "_label").c_str(), LogicalType::VARCHAR);
		add_column((prefix + "_pk").c_str(), varchar_list);
		add_column((prefix + "_fk").c_str(), varchar_list);
	}
	add_column("properties", LogicalType::LIST(PropertyType()));
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState>
DescribePropertyGraphFunction::DescribePropertyGraphInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<DescribePropertyGraphGlobalData>();
}

void DescribePropertyGraphFunction::DescribePropertyGraphFunc(ClientContext &context, TableFunctionInput &data_p,
                                                              DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<DescribePropertyGraphBindData>();
	auto &state = data_p.global_state->Cast<DescribePropertyGraphGlobalData>();
	idx_t count = 0;
	while (state.offset < bind_data.rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &row = bind_data.rows[state.offset];
		for (idx_t col = 0; col < row.size(); col++) {
			output.data[col].SetValue(count, row[col]);
		}
		state.offset++;
		count++;
	}
	output.SetChildCardinality(count);
	output.CheckCardinality(count);
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreTableFunctions::RegisterDescribePropertyGraphTableFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(DescribePropertyGraphFunction());
}

} // namespace duckdb
