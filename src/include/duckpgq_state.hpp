#pragma once

#include "duckpgq/common.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include "duckpgq/core/utils/csr_vertex_values.hpp"
#include "duckdb/parser/parser_extension.hpp"
#include <duckpgq/parser/parsed_data/create_property_graph_info.hpp>

#include <atomic>
#include <mutex>

namespace duckdb {

class DuckPGQState : public ClientContextState {
public:
	explicit DuckPGQState() {};

	//! Loads the persisted property graphs into this state, if the internal table exists; it does not create it.
	//! Idempotent and thread-safe: the first caller initializes, concurrent callers wait for it, later callers return
	//! immediately. A failed attempt leaves the state uninitialized so the next caller retries.
	void EnsureInitialized(ClientContext &context);
	//! Creates __duckpgq_internal, or adds the columns an older database lacks. Called by the statements that define
	//! graphs, never by a read.
	static void InitializeInternalTable(ClientContext &context);
	//! The database that holds __duckpgq_internal: the default database of new connections, which is where
	//! PersistPropertyGraphs writes. Empty when none is set.
	static Identifier InternalTableDatabase(ClientContext &context);
	//! Throws an InvalidInputException, in DuckDB's words for a write to a read-only database, when a statement of
	//! [type] that is about to change a graph could not persist the change because InternalTableDatabase is read-only.
	//! Called before the change, so that the session's graphs stay as they are.
	static void CheckPersistable(ClientContext &context, StatementType type);
	//! Whether __duckpgq_internal is visible on the search path of [context]. Needs an active transaction.
	static bool InternalTableExists(ClientContext &context);
	void QueryEnd() override;
	//! Hands the statement that duckpgq_plan left in [parse_data] to the bind of the table function [function_name].
	//! Throws a BinderException when there is none: the function was called from SQL instead of planned by [statement].
	unique_ptr<ParserExtensionParseData> TakeParseData(const string &function_name, const string &statement);
	//! Sets graph [name] in this connection's registry, or removes it when [info] is null. Other connections and
	//! __duckpgq_internal get the change when the transaction commits; a rollback undoes it.
	void StagePropertyGraph(const string &name, unique_ptr<CreateInfo> info);
	void TransactionBegin(MetaTransaction &transaction, ClientContext &context) override;
	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override;
	void TransactionRollback(MetaTransaction &transaction, ClientContext &context) override;
	CreatePropertyGraphInfo *GetPropertyGraph(const string &pg_name);
	//! Looks up a graph by name and, when the name is qualified, checks the catalog/schema it was created in.
	CreatePropertyGraphInfo *GetPropertyGraph(ClientContext &context, const QualifiedName &pg_name);
	optional_ptr<CreatePropertyGraphInfo> TryGetPropertyGraph(ClientContext &context, const QualifiedName &pg_name);
	//! Fills in the default catalog and schema, deciding whether a lone qualifier is a schema or a catalog.
	static QualifiedName ResolvePropertyGraphName(ClientContext &context, const QualifiedName &pg_name);
	//! CSR [id] for the function [function_name], as it is: for the functions that inspect a CSR. Throws an
	//! InvalidInputException when there is no CSR [id]; csr_list only holds CSRs whose vertices are built. Takes
	//! csr_lock.
	CSR &GetCSR(int32_t id, const string &function_name);
	//! Like GetCSR, but returns nullptr when no CSR with this id exists, for a kernel that checks its other arguments
	//! before it reports a missing CSR. Takes csr_lock for the lookup.
	optional_ptr<CSR> TryGetCSR(int32_t id);
	//! Like GetCSR, with the edges in place: for the kernels that search the CSR. create_csr_edge runs once per edge,
	//! so a CSR that no edge reached is completed here as a graph without edges. Takes csr_lock.
	CSR &GetCompleteCSR(int32_t id, const string &function_name);
	//! The per-vertex values kernel [function_name] computes from CSR [id] in the running query, made empty by [make]
	//! on first use and dropped with the CSR at the end of the query. Takes csr_lock.
	CSRVertexValuesBase &GetCSRVertexValues(int32_t id, const string &function_name,
	                                        const std::function<unique_ptr<CSRVertexValuesBase>()> &make);

	//! Execution decisions of the most recent path-finding operator in this connection, for benchmark harnesses
	void ResetPathFindingStrategy();
	void RecordPathFindingStrategy(const string &key, const string &value);
	string GetPathFindingStrategy();

	void RetrievePropertyGraphs(const shared_ptr<Connection> &context);
	void ProcessPropertyGraphs(ClientContext &context, unique_ptr<QueryResult> &property_graphs, bool is_vertex);
	void PopulateEdgeSpecificFields(unique_ptr<DataChunk> &chunk, idx_t row_idx, PropertyGraphTable &table);
	static void ExtractListValues(const Value &list_value, vector<Identifier> &output);
	void RegisterPropertyGraph(const shared_ptr<PropertyGraphTable> &table, const QualifiedName &graph_name,
	                           bool is_vertex, bool verified);

public:
	unique_ptr<ParserExtensionParseData> parse_data;

	//! Property graphs that are registered
	case_insensitive_map_t<unique_ptr<CreateInfo>> registered_property_graphs;

	//! Used to build the CSR data structures required for path-finding queries
	std::unordered_map<int32_t, unique_ptr<CSR>> csr_list;
	std::mutex csr_lock;
	std::unordered_set<int32_t> csr_to_delete;

	//! key=value pairs in the order they were recorded, see duckpgq_path_finding_strategy()
	vector<std::pair<string, string>> path_finding_strategy;
	std::mutex path_finding_strategy_lock;

	//! Results of the algorithm kernels, keyed by the id of the CSR they were computed from and the kernel
	std::unordered_map<int32_t, std::unordered_map<string, unique_ptr<CSRVertexValuesBase>>> csr_vertex_values;

	//! Returns a CSR id that no other GRAPH_TABLE of the current query uses. Reset at the end of every query.
	int32_t NextCSRId() {
		return next_csr_id++;
	}

private:
	std::atomic<int32_t> next_csr_id {0};

	//! The lookup of GetCSR, for a caller that holds csr_lock.
	CSR &FindCSR(int32_t id, const string &function_name);

	static void CreateInternalTable(Connection &connection);
	//! Writes the committed state of the graphs in [changed] to __duckpgq_internal in one transaction.
	void PersistPropertyGraphs(ClientContext &context, const case_insensitive_map_t<unique_ptr<CreateInfo>> &changed);

	//! Graphs changed by the active transaction, with their definition before it (null: did not exist)
	case_insensitive_map_t<unique_ptr<CreateInfo>> undo_log;

	std::mutex initialization_lock;
	std::atomic<bool> initialized {false};
};

} // namespace duckdb
