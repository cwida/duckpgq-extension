//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/functions/tablefunctions/create_property_graph.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckpgq/common.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/parser/parser_extension.hpp"
#include <duckpgq/parser/parsed_data/create_property_graph_info.hpp>
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"

namespace duckdb {

class CreatePropertyGraphFunction : public TableFunction {
public:
	CreatePropertyGraphFunction() {
		name = "create_property_graph";
		bind = CreatePropertyGraphBind;
		init_global = CreatePropertyGraphInit;
		function = CreatePropertyGraphFunc;
	}

	struct CreatePropertyGraphBindData : public TableFunctionData {
		CreatePropertyGraphBindData(unique_ptr<ParserExtensionParseData> parse_data_p, CreatePropertyGraphInfo &pg_info)
		    : parse_data(std::move(parse_data_p)), create_pg_info(&pg_info) {
		}

		//! Owns the statement [create_pg_info] points into, so a prepared statement can run after later statements.
		unique_ptr<ParserExtensionParseData> parse_data;
		CreatePropertyGraphInfo *create_pg_info;
	};

	struct CreatePropertyGraphGlobalData : public GlobalTableFunctionState {
		CreatePropertyGraphGlobalData() = default;
	};

	static void CheckPropertyGraphTableLabels(const shared_ptr<PropertyGraphTable> &pg_table,
	                                          optional_ptr<TableCatalogEntry> &table);

	static void CheckPropertyGraphTableColumns(const shared_ptr<PropertyGraphTable> &pg_table,
	                                           optional_ptr<TableCatalogEntry> &table);

	static reference<TableCatalogEntry> GetTableCatalogEntry(ClientContext &context,
	                                                         shared_ptr<PropertyGraphTable> &pg_table);

	static unique_ptr<FunctionData> CreatePropertyGraphBind(ClientContext &context, TableFunctionBindInput &input,
	                                                        vector<LogicalType> &return_types,
	                                                        vector<Identifier> &names);

	static void ValidateVertexTableRegistration(shared_ptr<PropertyGraphTable> &pg_table,
	                                            const case_insensitive_set_t &v_table_names);

	static void ValidatePrimaryKeyInTable(ClientContext &context, shared_ptr<PropertyGraphTable> &pg_table,
	                                      const vector<Identifier> &pk_columns);

	static void ValidateKeys(shared_ptr<PropertyGraphTable> &edge_table, const Identifier &reference,
	                         const string &key_type, vector<Identifier> &pk_columns, vector<Identifier> &fk_columns,
	                         const vector<unique_ptr<Constraint>> &table_constraints);

	static void ValidateForeignKeyColumns(shared_ptr<PropertyGraphTable> &edge_table,
	                                      const vector<Identifier> &fk_columns, optional_ptr<TableCatalogEntry> &table);

	//! Binds the given element tables of [info] and checks their columns, labels and keys. Edge tables may reference
	//! any vertex table of [info].
	static void ValidateTables(ClientContext &context, CreatePropertyGraphInfo &info,
	                           vector<shared_ptr<PropertyGraphTable>> &vertex_tables,
	                           vector<shared_ptr<PropertyGraphTable>> &edge_tables);

	//! Checks that every key of the edge table references a vertex row. Returns false when the data could not be read.
	static bool VerifyEdgeTable(ClientContext &context, Connection &connection,
	                            const shared_ptr<PropertyGraphTable> &edge_table);

	//! Registers the graph, replacing one with the same name, in the transaction of [context]: other connections and
	//! __duckpgq_internal get it when the transaction commits.
	static void StorePropertyGraph(ClientContext &context, CreatePropertyGraphInfo &info);
	//! The rows of __duckpgq_internal that describe the graph, as SQL tuples. [holding_catalog] is the database the
	//! rows are written to; a graph in that database is stored without its catalog, so that it belongs to the database
	//! under whatever name it is opened later.
	static vector<string> PropertyGraphRows(const CreatePropertyGraphInfo &info, const Identifier &holding_catalog);

	static unique_ptr<GlobalTableFunctionState> CreatePropertyGraphInit(ClientContext &context,
	                                                                    TableFunctionInitInput &input);

	static void CreatePropertyGraphFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output);
};

} // namespace duckdb
