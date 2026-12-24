#include "duckpgq/core/functions/scalar.hpp"
#include "duckpgq/core/index/csr_index.hpp"

#include "duckpgq/core/utils/duckpgq_utils.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {

namespace {

struct ResolvedCSRIndex {
	optional_ptr<DuckTableEntry> table;
	shared_ptr<IndexEntry> entry;
};

ResolvedCSRIndex ResolveCSRIndex(ClientContext &context, const string &table_name, const string &index_name) {
	auto table = CSRIndex::FindTable(context, table_name);
	if (!table) {
		throw CatalogException("Table '%s' does not exist", table_name);
	}
	auto entry = CSRIndex::FindIndexEntry(context, *table, index_name);
	if (!entry) {
		throw CatalogException("Table '%s' has no CSR index named '%s'", table_name, index_name);
	}
	return {table, entry};
}

//! Runs fn(context, index) for the table and index name of every row and writes what it returns; a row with a NULL
//! name is NULL
template <class RESULT_TYPE, class FN>
void ExecutePerCSRIndex(DataChunk &args, ExpressionState &state, Vector &result, FN &&fn) {
	auto &context = state.GetContext();
	BinaryExecutor::Execute<string_t, string_t, RESULT_TYPE>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t table_name, string_t index_name) {
		    return fn(context, ResolveCSRIndex(context, table_name.GetString(), index_name.GetString()));
	    });
}

//! ExecutePerCSRIndex for the functions that describe the index in a string
template <class FN>
void DescribePerCSRIndex(DataChunk &args, ExpressionState &state, Vector &result, FN &&fn) {
	ExecutePerCSRIndex<string_t>(args, state, result, [&](ClientContext &, const ResolvedCSRIndex &resolved) {
		auto handle = resolved.entry->GetReadHandle<CSRIndex>();
		return StringVector::AddString(result, fn(*handle.operator->()));
	});
}

//! duckpgq_csr_index_fold(table, index): builds a new epoch now and compacts the change log
void CSRIndexFoldFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	ExecutePerCSRIndex<bool>(args, state, result, [](ClientContext &context, ResolvedCSRIndex resolved) {
		CSRIndex::RunFold(context, resolved.entry, *resolved.table, 0);
		return true;
	});
}

//! duckpgq_csr_index_size(table, index): 'edges=..;bytes=..' (edges of the newest epoch, bytes held in memory by
//! the retained epochs and the change log; the fixed-costs table reports bytes per edge from it)
void CSRIndexSizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	DescribePerCSRIndex(args, state, result, [](const CSRIndex &index) {
		return StringUtil::Format("edges=%llu;bytes=%llu", index.EpochEdgeCount(), index.InMemoryBytes());
	});
}

//! duckpgq_csr_index_stats(table, index): 'epochs=..;delta=..;tombstones=..'
void CSRIndexStatsFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	DescribePerCSRIndex(args, state, result, [](const CSRIndex &index) {
		return StringUtil::Format("epochs=%llu;delta=%llu;tombstones=%llu", index.EpochCount(), index.DeltaSize(),
		                          index.TombstoneCount());
	});
}

//! duckpgq_csr_index_fold_stats(table, index): 'folds=..;last_fold_ms=..;last_fold_scan_ms=..;fold_ms=..' (folds run
//! since the index was bound and the table-scan part of the last; the update experiments report the fold latency a
//! reader pays)
void CSRIndexFoldStatsFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	DescribePerCSRIndex(args, state, result, [](const CSRIndex &index) { return index.FoldStats(); });
}

//! duckpgq_csr_index_snapshot_stats(table, index): where the last snapshot a reader built spent its time (see
//! CSRIndex::SnapshotStats)
void CSRIndexSnapshotStatsFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	DescribePerCSRIndex(args, state, result, [](const CSRIndex &index) { return index.SnapshotStats(); });
}

//! What duckpgq_path_vertex_keys binds: its constant arguments. A vertex table is [catalog, schema, table, key
//! column], the first two empty when the graph did not name them
struct PathVertexKeysFunctionData final : FunctionData {
	PathVertexKeysFunctionData(vector<string> source_p, vector<string> destination_p, bool interleaved_p)
	    : source(std::move(source_p)), destination(std::move(destination_p)), interleaved(interleaved_p) {
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<PathVertexKeysFunctionData>(source, destination, interleaved);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<PathVertexKeysFunctionData>();
		return source == other.source && destination == other.destination && interleaved == other.interleaved;
	}

	vector<string> source;
	vector<string> destination;
	bool interleaved;
};

constexpr const char *PATH_VERTEX_KEYS_NAME = "duckpgq_path_vertex_keys";
//! Parts of a vertex table argument: catalog, schema, table, key column
constexpr idx_t PATH_VERTEX_TABLE_PARTS = 4;

vector<string> BindPathVertexTable(BindScalarFunctionInput &input, idx_t index, const string &argument_name) {
	auto name = BindConstantArgument(input, index, PATH_VERTEX_KEYS_NAME, argument_name);
	vector<string> parts;
	if (!name.IsNull()) {
		for (auto &part : ListValue::GetChildren(name)) {
			if (!part.IsNull()) {
				parts.push_back(part.GetValue<string>());
			}
		}
	}
	if (parts.size() != PATH_VERTEX_TABLE_PARTS) {
		throw InvalidInputException("duckpgq_path_vertex_keys: a vertex table is [catalog, schema, table, key column]");
	}
	return parts;
}

unique_ptr<FunctionData> PathVertexKeysBind(BindScalarFunctionInput &input) {
	auto source = BindPathVertexTable(input, 1, "source vertex table");
	auto destination = BindPathVertexTable(input, 2, "destination vertex table");
	auto interleaved = BindConstantArgument(input, 3, PATH_VERTEX_KEYS_NAME, "interleaved flag");
	if (interleaved.IsNull()) {
		throw InvalidInputException("duckpgq_path_vertex_keys: the interleaved flag is true or false");
	}
	return make_uniq<PathVertexKeysFunctionData>(std::move(source), std::move(destination),
	                                             interleaved.GetValue<bool>());
}

//! One end of an edge table for PathVertexKeysFunction: the vertex table and its key column
struct PathVertexTable {
	optional_ptr<DuckTableEntry> table;
	vector<StorageIndex> column;
	//! Row ids of the path vertices looked up in this table, in the order they appear in the input
	vector<row_t> rows;
	//! The key of each of `rows` once fetched, and whether it is not NULL
	vector<int64_t> keys;
	vector<bool> valid;
	//! The next of `rows` the output takes
	idx_t next = 0;
};

//! name: [catalog, schema, table, key column], the first two empty when the graph did not name them
PathVertexTable ResolvePathVertexTable(ClientContext &context, const vector<string> &parts) {
	auto &table_name = parts[2];
	auto &column_name = parts[3];
	PathVertexTable side;
	side.table =
	    CSRIndex::FindTable(context, QualifiedName(Identifier(parts[0]), Identifier(parts[1]), Identifier(table_name)));
	if (!side.table) {
		throw CatalogException("Table '%s' does not exist", table_name);
	}
	Identifier column_identifier(column_name);
	auto logical = side.table->GetColumnIndex(column_identifier, true);
	if (!logical.IsValid()) {
		throw CatalogException("Table '%s' has no column '%s'", table_name, column_name);
	}
	side.column.emplace_back(side.table->GetColumns().LogicalToPhysical(logical).index);
	return side;
}

//! Fetches the key of every row id in side.rows. A key that a BIGINT list cannot hold is not fetched: the row ids
//! stand in for the keys
void FetchPathVertexKeys(ClientContext &context, PathVertexTable &side) {
	auto key_type = side.table->GetColumns().GetColumn(PhysicalIndex(side.column[0].GetPrimaryIndex())).GetType();
	auto physical = key_type.InternalType();
	if (!key_type.IsIntegral() || physical == PhysicalType::UINT64 || physical == PhysicalType::INT128 ||
	    physical == PhysicalType::UINT128) {
		side.keys.assign(side.rows.begin(), side.rows.end());
		side.valid.assign(side.rows.size(), true);
		return;
	}
	auto &storage = side.table->GetStorage();
	auto &transaction = DuckTransaction::Get(context, side.table->ParentCatalog());
	side.keys.reserve(side.rows.size());
	side.valid.reserve(side.rows.size());
	Vector row_ids(LogicalType::ROW_TYPE, STANDARD_VECTOR_SIZE);
	DataChunk fetched;
	fetched.Initialize(Allocator::Get(context), {key_type});
	Vector keys(LogicalType::BIGINT, STANDARD_VECTOR_SIZE);
	for (idx_t begin = 0; begin < side.rows.size(); begin += STANDARD_VECTOR_SIZE) {
		auto batch = MinValue<idx_t>(STANDARD_VECTOR_SIZE, side.rows.size() - begin);
		{
			auto row_writer = FlatVector::Writer<row_t>(row_ids, batch);
			for (idx_t i = 0; i < batch; i++) {
				row_writer.WriteValue(side.rows[begin + i]);
			}
		}
		fetched.Reset();
		ColumnFetchState fetch_state;
		storage.Fetch(transaction, fetched, side.column, row_ids, batch, fetch_state);
		if (fetched.size() != batch) {
			throw InvalidInputException(
			    "duckpgq_path_vertex_keys: %llu of %llu path vertices have no visible row in %s",
			    batch - fetched.size(), batch, side.table->name);
		}
		VectorOperations::Cast(context, fetched.data[0], keys, batch);
		auto key_values = keys.Values<int64_t>();
		for (idx_t i = 0; i < batch; i++) {
			auto key = key_values[i];
			side.valid.push_back(key.IsValid());
			side.keys.push_back(key.IsValid() ? key.GetValue() : 0);
		}
	}
}

//! duckpgq_path_vertex_keys(path, source vertex table, destination vertex table, interleaved), each table as
//! [catalog, schema, table, key column] and, like interleaved, a constant:
//! a path of the build route or of the SQL translation names its vertices by their row ids in the vertex table; the
//! index route names them by key. This returns the path with every vertex row id replaced by the vertex's key, so
//! that vertices(p) and element_id(p) are the same on every route (for keys 30, 10, 20, 40 in that row order
//! the index gives [10, 20, 30, 40], and the row ids would be [1, 2, 0, 3]). interleaved: the list is [v0, e0, v1, ...]
//! and only its even positions are vertices (element_id); otherwise every entry is a vertex. The first vertex is
//! looked up in the source table, the others in the destination table. Edges stay row ids: an edge table has no
//! key. Keys are integers that fit a BIGINT, as the CSR index requires; other key types are future work.
void PathVertexKeysFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto &info = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<PathVertexKeysFunctionData>();
	auto count = args.size();
	auto source = ResolvePathVertexTable(context, info.source);
	auto destination = ResolvePathVertexTable(context, info.destination);
	auto is_vertex = [&](idx_t position) {
		return !info.interleaved || position % 2 == 0;
	};

	// The vertex row ids of the paths, per vertex table. The list iterator reads flat and constant lists; a
	// dictionary vector it requires flattened (vector_iterator.hpp).
	if (args.data[0].GetVectorType() == VectorType::DICTIONARY_VECTOR) {
		args.data[0].Flatten();
	}
	auto paths = args.data[0].Values<VectorListType<int64_t>>();
	for (idx_t row = 0; row < count; row++) {
		auto path = paths[row];
		if (!path.IsValid()) {
			continue;
		}
		for (idx_t position = 0; position < path.GetListLength(); position++) {
			auto element = path.GetChildValue(position);
			if (element.IsValid() && is_vertex(position)) {
				(position == 0 ? source : destination).rows.push_back(element.GetValue());
			}
		}
	}
	FetchPathVertexKeys(context, source);
	FetchPathVertexKeys(context, destination);

	// The paths again, with the fetched key in place of every vertex row id
	auto writer = FlatVector::Writer<VectorListType<int64_t>>(result, count);
	for (idx_t row = 0; row < count; row++) {
		auto path = paths[row];
		if (!path.IsValid()) {
			writer.WriteNull();
			continue;
		}
		idx_t position = 0;
		for (auto &element_writer : writer.WriteList(path.GetListLength())) {
			auto element = path.GetChildValue(position);
			if (!element.IsValid()) {
				element_writer.WriteNull();
			} else if (!is_vertex(position)) {
				element_writer.WriteValue(element.GetValue());
			} else {
				auto &side = position == 0 ? source : destination;
				if (side.valid[side.next]) {
					element_writer.WriteValue(side.keys[side.next]);
				} else {
					element_writer.WriteNull();
				}
				side.next++;
			}
			position++;
		}
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

} // namespace

void CoreScalarFunctions::RegisterCSRIndexScalarFunctions(ExtensionLoader &loader) {
	auto path_vertex_keys =
	    ScalarFunction("duckpgq_path_vertex_keys",
	                   {LogicalType::LIST(LogicalType::BIGINT), LogicalType::LIST(LogicalType::VARCHAR),
	                    LogicalType::LIST(LogicalType::VARCHAR), LogicalType::BOOLEAN},
	                   LogicalType::LIST(LogicalType::BIGINT), PathVertexKeysFunction, PathVertexKeysBind);
	// The keys are those of the query's transaction, so another column can use the alias of a column with a call
	path_vertex_keys.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	path_vertex_keys.SetFallible();
	loader.RegisterFunction(path_vertex_keys);
	auto snapshot_stats =
	    ScalarFunction("duckpgq_csr_index_snapshot_stats", {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                   LogicalType::VARCHAR, CSRIndexSnapshotStatsFunction);
	snapshot_stats.SetStability(FunctionStability::VOLATILE);
	snapshot_stats.SetFallible();
	loader.RegisterFunction(snapshot_stats);
	auto fold_stats = ScalarFunction("duckpgq_csr_index_fold_stats", {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                 LogicalType::VARCHAR, CSRIndexFoldStatsFunction);
	fold_stats.SetStability(FunctionStability::VOLATILE);
	fold_stats.SetFallible();
	loader.RegisterFunction(fold_stats);
	auto fold = ScalarFunction("duckpgq_csr_index_fold", {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                           LogicalType::BOOLEAN, CSRIndexFoldFunction);
	fold.SetStability(FunctionStability::VOLATILE);
	fold.SetFallible();
	loader.RegisterFunction(fold);
	auto stats = ScalarFunction("duckpgq_csr_index_stats", {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                            LogicalType::VARCHAR, CSRIndexStatsFunction);
	stats.SetStability(FunctionStability::VOLATILE);
	stats.SetFallible();
	loader.RegisterFunction(stats);
	auto size = ScalarFunction("duckpgq_csr_index_size", {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                           LogicalType::VARCHAR, CSRIndexSizeFunction);
	size.SetStability(FunctionStability::VOLATILE);
	size.SetFallible();
	loader.RegisterFunction(size);
}

} // namespace duckdb
