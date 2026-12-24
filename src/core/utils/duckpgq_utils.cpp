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
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/scalar_function.hpp"

namespace duckdb {

int32_t BindCSRId(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}
	auto id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]);
	if (id.IsNull()) {
		throw InvalidInputException("Id must not be NULL.");
	}
	auto csr_id = id.GetValue<int32_t>();
	GetDuckPGQState(context)->csr_to_delete.insert(csr_id);
	return csr_id;
}

Value BindConstantArgument(BindScalarFunctionInput &input, idx_t index, const string &function_name,
                           const string &argument_name) {
	auto &arguments = input.GetArguments();
	if (!arguments[index]->IsFoldable()) {
		throw InvalidInputException("The %s of %s must be constant.", argument_name, function_name);
	}
	return ExpressionExecutor::EvaluateScalar(input.GetClientContext(), *arguments[index]);
}

static QualifiedName PropertyGraphTableName(const PropertyGraphTable &table) {
	return QualifiedName(table.catalog_name, table.schema_name, table.table_name);
}

optional_ptr<TableCatalogEntry> GetPropertyGraphTableEntry(ClientContext &context, const PropertyGraphTable &table) {
	return Catalog::GetEntry<TableCatalogEntry>(context, PropertyGraphTableName(table), OnEntryNotFound::RETURN_NULL);
}

optional_ptr<CatalogEntry> TryGetCatalogEntry(ClientContext &context, CatalogType type, const QualifiedName &name) {
	try {
		return Catalog::GetEntry(context, EntryLookupInfo(type, name), OnEntryNotFound::RETURN_NULL);
	} catch (CatalogException &) {
		return nullptr;
	} catch (BinderException &) {
		return nullptr;
	}
}

optional_ptr<TableCatalogEntry> TryGetTableEntry(ClientContext &context, const QualifiedName &name) {
	auto entry = TryGetCatalogEntry(context, CatalogType::TABLE_ENTRY, name);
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

static void CheckEdgeEndpoint(const PropertyGraphTable &edge_table, const string &side,
                              const PropertyGraphTable &endpoint_table, const PropertyGraphTable &vertex_table) {
	if (endpoint_table.SameTableIdentity(vertex_table)) {
		return;
	}
	throw BinderException("Edge table %s has %s table %s, expected %s", edge_table.table_name.GetIdentifierName(), side,
	                      endpoint_table.table_name.GetIdentifierName(), vertex_table.table_name.GetIdentifierName());
}

string GetStringArgument(const TableFunctionBindInput &input, idx_t index, const string &function_name,
                         const string &argument_name) {
	auto &value = input.inputs[index];
	if (value.IsNull()) {
		throw InvalidInputException("%s: the %s must not be NULL", function_name, argument_name);
	}
	return StringValue::Get(value);
}

Value GetNamedParameter(const TableFunctionBindInput &input, const string &name, const Value &default_value) {
	auto entry = input.named_parameters.find(Identifier(name));
	if (entry == input.named_parameters.end()) {
		return default_value;
	}
	return entry->second.DefaultCastAs(default_value.type());
}

//! The graph, vertex label and edge label of a graph algorithm: its first three arguments
struct AlgorithmInputNames {
	string graph_name;
	string node_label;
	string edge_label;
};

static AlgorithmInputNames GetAlgorithmInputNames(const TableFunctionBindInput &input, const string &function_name) {
	return {GetStringArgument(input, 0, function_name, "property graph name"),
	        StringUtil::Lower(GetStringArgument(input, 1, function_name, "vertex label")),
	        StringUtil::Lower(GetStringArgument(input, 2, function_name, "edge label"))};
}

static shared_ptr<PropertyGraphTable> LookUpAlgorithmEdgeTable(ClientContext &context,
                                                               const AlgorithmInputNames &names) {
	auto &pg_info = *GetDuckPGQState(context)->GetPropertyGraph(context, QualifiedName::Parse(names.graph_name));
	auto vertex_pg_entry = pg_info.GetTableByLabel(names.node_label, true, true);
	auto edge_pg_entry = pg_info.GetTableByLabel(names.edge_label, true, false);
	// The algorithms build the CSR of one vertex table, indexed by its rowid on both ends of an edge
	CheckEdgeEndpoint(*edge_pg_entry, "source", *edge_pg_entry->source_pg_table, *vertex_pg_entry);
	CheckEdgeEndpoint(*edge_pg_entry, "destination", *edge_pg_entry->destination_pg_table, *vertex_pg_entry);
	return edge_pg_entry;
}

shared_ptr<PropertyGraphTable> ValidateVertexAndEdgeTable(ClientContext &context, const TableFunctionBindInput &input,
                                                          const string &function_name) {
	return LookUpAlgorithmEdgeTable(context, GetAlgorithmInputNames(input, function_name));
}

shared_ptr<PropertyGraphTable> ValidateSingleSourceEdgeTable(ClientContext &context,
                                                             const TableFunctionBindInput &input,
                                                             const string &function_name, idx_t source_index) {
	auto names = GetAlgorithmInputNames(input, function_name);
	if (input.inputs[source_index].IsNull()) {
		throw InvalidInputException("%s: the source vertex must not be NULL", function_name);
	}
	return LookUpAlgorithmEdgeTable(context, names);
}

string SourceVertexRowidSQL(const PropertyGraphTable &vertex_table, const Identifier &key, const Value &source) {
	return "(SELECT " + DuckPGQSQL::Column(string("rowid"), string("__src")) + " FROM " +
	       DuckPGQSQL::TableRef(vertex_table, string("__src")) + " WHERE " + DuckPGQSQL::Column(key, string("__src")) +
	       " = " + source.ToSQLString() + ")";
}

unique_ptr<SelectNode> CreateSelectNode(const shared_ptr<PropertyGraphTable> &edge_pg_entry,
                                        const string &function_name, const string &function_alias, int32_t csr_id,
                                        const string &extra_arguments) {
	return CreateSelectNode(edge_pg_entry, vector<AlgorithmColumn> {{function_name, function_alias}}, csr_id,
	                        extra_arguments);
}

unique_ptr<SelectNode> CreateSelectNode(const shared_ptr<PropertyGraphTable> &edge_pg_entry,
                                        const vector<AlgorithmColumn> &columns, int32_t csr_id,
                                        const string &extra_arguments) {
	std::ostringstream query;
	query << "SELECT " << DuckPGQSQL::Column(edge_pg_entry->source_pk[0], edge_pg_entry->source_reference);
	for (auto &column : columns) {
		query << ", add(" << DuckPGQSQL::CSRCountColumn("__x") << ", " << DuckPGQSQL::Identifier(column.function_name)
		      << "(" << csr_id << ", " << DuckPGQSQL::Column(string("rowid"), edge_pg_entry->source_reference)
		      << (extra_arguments.empty() ? "" : ", " + extra_arguments) << ")) AS "
		      << DuckPGQSQL::Identifier(column.alias);
	}
	query << " FROM " << DuckPGQSQL::TableRef(*edge_pg_entry->source_pg_table, edge_pg_entry->source_reference)
	      << " CROSS JOIN " << DuckPGQSQL::CSRCountTableRef("csr_cte", "__x");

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
