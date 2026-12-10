#include "duckpgq/core/functions/scalar.hpp"
#include "duckpgq/core/index/csr_index.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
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

//! duckpgq_csr_index_fold(table, index): builds a new epoch now and compacts the change log
void CSRIndexFoldFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto table_name = args.data[0].GetValue(0).GetValue<string>();
	auto index_name = args.data[1].GetValue(0).GetValue<string>();
	auto resolved = ResolveCSRIndex(context, table_name, index_name);
	CSRIndex::RunFold(context, resolved.entry, *resolved.table, 0);
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	result.SetValue(0, Value::BOOLEAN(true));
}

//! duckpgq_csr_index_size(table, index): 'edges=..;bytes=..' (edges of the newest epoch, bytes held in memory by
//! the retained epochs and the change log; the fixed-costs table reports bytes per edge from it)
void CSRIndexSizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto table_name = args.data[0].GetValue(0).GetValue<string>();
	auto index_name = args.data[1].GetValue(0).GetValue<string>();
	auto resolved = ResolveCSRIndex(context, table_name, index_name);
	auto handle = resolved.entry->GetReadHandle<CSRIndex>();
	auto size = StringUtil::Format("edges=%llu;bytes=%llu", handle->EpochEdgeCount(), handle->InMemoryBytes());
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	result.SetValue(0, Value(size));
}

//! duckpgq_csr_index_stats(table, index): 'epochs=..;delta=..;tombstones=..'
void CSRIndexStatsFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto table_name = args.data[0].GetValue(0).GetValue<string>();
	auto index_name = args.data[1].GetValue(0).GetValue<string>();
	auto resolved = ResolveCSRIndex(context, table_name, index_name);
	auto handle = resolved.entry->GetReadHandle<CSRIndex>();
	auto stats = StringUtil::Format("epochs=%llu;delta=%llu;tombstones=%llu", handle->EpochCount(),
	                                handle->DeltaSize(), handle->TombstoneCount());
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	result.SetValue(0, Value(stats));
}

//! duckpgq_csr_index_fold_stats(table, index): 'folds=..;last_fold_ms=..;last_fold_scan_ms=..;fold_ms=..' (folds run
//! since the index was bound and the table-scan part of the last; the update experiments report the fold latency a
//! reader pays)
void CSRIndexFoldStatsFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto table_name = args.data[0].GetValue(0).GetValue<string>();
	auto index_name = args.data[1].GetValue(0).GetValue<string>();
	auto resolved = ResolveCSRIndex(context, table_name, index_name);
	auto handle = resolved.entry->GetReadHandle<CSRIndex>();
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	result.SetValue(0, Value(handle->FoldStats()));
}

//! duckpgq_csr_index_snapshot_stats(table, index): where the last snapshot a reader built spent its time (see
//! CSRIndex::SnapshotStats)
void CSRIndexSnapshotStatsFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto table_name = args.data[0].GetValue(0).GetValue<string>();
	auto index_name = args.data[1].GetValue(0).GetValue<string>();
	auto resolved = ResolveCSRIndex(context, table_name, index_name);
	auto handle = resolved.entry->GetReadHandle<CSRIndex>();
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	result.SetValue(0, Value(handle->SnapshotStats()));
}

//! One end of an edge table for PathVertexKeysFunction: the vertex table and its key column
struct PathVertexTable {
	optional_ptr<DuckTableEntry> table;
	vector<StorageIndex> column;
};

//! name: [catalog, schema, table, key column], the first two empty when the graph did not name them
PathVertexTable ResolvePathVertexTable(ClientContext &context, const Value &name) {
	if (name.IsNull() || ListValue::GetChildren(name).size() != 4) {
		throw InvalidInputException("duckpgq_path_vertex_keys: a vertex table is [catalog, schema, table, key column]");
	}
	auto &parts = ListValue::GetChildren(name);
	auto table_name = parts[2].GetValue<string>();
	auto column_name = parts[3].GetValue<string>();
	PathVertexTable side;
	side.table = CSRIndex::FindTable(context, QualifiedName(Identifier(parts[0].GetValue<string>()),
	                                                        Identifier(parts[1].GetValue<string>()),
	                                                        Identifier(table_name)));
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

//! duckpgq_path_vertex_keys(path, source vertex table, destination vertex table, interleaved), each table as
//! [catalog, schema, table, key column]:
//! a path of the build route or of the SQL translation names its vertices by their row ids in the vertex table; the
//! index route names them by key. This returns the path with every vertex row id replaced by the vertex's key, so
//! that vertices(p) and element_id(p) are the same on every route (10 Dec: keys 30, 10, 20, 40 in that row order
//! gave [10, 20, 30, 40] over the index and [1, 2, 0, 3] without it). interleaved: the list is [v0, e0, v1, ...]
//! and only its even positions are vertices (element_id); otherwise every entry is a vertex. The first vertex is
//! looked up in the source table, the others in the destination table. Edges stay row ids: an edge table has no
//! key. Keys are integers that fit a BIGINT, as the CSR index requires; other key types are future work.
void PathVertexKeysFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto count = args.size();
	auto source = ResolvePathVertexTable(context, args.data[1].GetValue(0));
	auto destination = ResolvePathVertexTable(context, args.data[2].GetValue(0));
	auto interleaved = args.data[3].GetValue(0).GetValue<bool>();

	UnifiedVectorFormat list_format;
	args.data[0].ToUnifiedFormat(count, list_format);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(list_format);
	auto &child = ListVector::GetChildMutable(args.data[0]);
	UnifiedVectorFormat child_format;
	child.ToUnifiedFormat(ListVector::GetListSize(args.data[0]), child_format);
	auto child_data = UnifiedVectorFormat::GetData<int64_t>(child_format);

	idx_t total = 0;
	for (idx_t row = 0; row < count; row++) {
		auto idx = list_format.sel->get_index(row);
		if (list_format.validity.RowIsValid(idx)) {
			total += entries[idx].length;
		}
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	ListVector::Reserve(result, total);
	auto result_entries = FlatVector::GetDataMutable<list_entry_t>(result);
	auto &result_child = ListVector::GetChildMutable(result);
	auto result_data = FlatVector::GetDataMutable<int64_t>(result_child);
	auto &result_child_validity = FlatVector::ValidityMutable(result_child);
	//! Positions in the result that hold a vertex row id, per vertex table
	vector<idx_t> source_positions;
	vector<idx_t> destination_positions;
	idx_t offset = 0;
	for (idx_t row = 0; row < count; row++) {
		auto idx = list_format.sel->get_index(row);
		if (!list_format.validity.RowIsValid(idx)) {
			FlatVector::SetNull(result, row, true);
			continue;
		}
		result_entries[row].offset = offset;
		result_entries[row].length = entries[idx].length;
		for (idx_t k = 0; k < entries[idx].length; k++) {
			auto child_idx = child_format.sel->get_index(entries[idx].offset + k);
			if (!child_format.validity.RowIsValid(child_idx)) {
				result_child_validity.SetInvalid(offset);
			} else {
				result_data[offset] = child_data[child_idx];
				if (!interleaved || k % 2 == 0) {
					(k == 0 ? source_positions : destination_positions).push_back(offset);
				}
			}
			offset++;
		}
	}
	ListVector::SetListSize(result, offset);

	auto replace = [&](PathVertexTable &side, vector<idx_t> &positions) {
		auto &storage = side.table->GetStorage();
		auto &transaction = DuckTransaction::Get(context, side.table->ParentCatalog());
		auto key_type = side.table->GetColumns().GetColumn(PhysicalIndex(side.column[0].GetPrimaryIndex())).GetType();
		auto physical = key_type.InternalType();
		if (!key_type.IsIntegral() || physical == PhysicalType::UINT64 || physical == PhysicalType::INT128 ||
		    physical == PhysicalType::UINT128) {
			return; // not a key a BIGINT list can hold: the row ids stay
		}
		Vector row_ids(LogicalType::ROW_TYPE, STANDARD_VECTOR_SIZE);
		auto row_data = FlatVector::GetDataMutable<row_t>(row_ids);
		DataChunk keys;
		keys.Initialize(Allocator::Get(context), {key_type});
		for (idx_t begin = 0; begin < positions.size(); begin += STANDARD_VECTOR_SIZE) {
			auto batch = std::min<idx_t>(STANDARD_VECTOR_SIZE, positions.size() - begin);
			for (idx_t i = 0; i < batch; i++) {
				row_data[i] = result_data[positions[begin + i]];
			}
			keys.Reset();
			ColumnFetchState fetch_state;
			storage.Fetch(transaction, keys, side.column, row_ids, batch, fetch_state);
			if (keys.size() != batch) {
				throw InvalidInputException("duckpgq_path_vertex_keys: %llu of %llu path vertices have no visible row in %s",
				                        batch - keys.size(), batch, side.table->name);
			}
			for (idx_t i = 0; i < batch; i++) {
				auto key = keys.data[0].GetValue(i);
				if (key.IsNull()) {
					result_child_validity.SetInvalid(positions[begin + i]);
				} else {
					result_data[positions[begin + i]] = key.GetValue<int64_t>();
				}
			}
		}
	};
	replace(source, source_positions);
	replace(destination, destination_positions);
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

} // namespace

void CoreScalarFunctions::RegisterCSRIndexScalarFunctions(ExtensionLoader &loader) {
	auto path_vertex_keys = ScalarFunction(
	    "duckpgq_path_vertex_keys",
	    {LogicalType::LIST(LogicalType::BIGINT), LogicalType::LIST(LogicalType::VARCHAR),
	     LogicalType::LIST(LogicalType::VARCHAR), LogicalType::BOOLEAN},
	    LogicalType::LIST(LogicalType::BIGINT), PathVertexKeysFunction);
	path_vertex_keys.SetStability(FunctionStability::VOLATILE);
	path_vertex_keys.SetFallible();
	loader.RegisterFunction(path_vertex_keys);
	auto snapshot_stats = ScalarFunction("duckpgq_csr_index_snapshot_stats",
	                                     {LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                     CSRIndexSnapshotStatsFunction);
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
