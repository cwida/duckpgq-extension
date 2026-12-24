#include "duckdb/common/vector_operations/generic_executor.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/utils/compressed_sparse_row.hpp"
#include <cmath>
#include <duckpgq/core/functions/scalar.hpp>
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq/core/utils/interrupt_checker.hpp>
#include <duckpgq_extension.hpp>
#include <mutex>

namespace duckdb {

static void CsrInitializeVertex(ClientContext &client, DuckPGQState &context, int32_t id, int64_t v_size) {
	lock_guard<mutex> csr_init_lock(context.csr_lock);

	auto csr_entry = context.csr_list.find(id);
	if (csr_entry != context.csr_list.end()) {
		if (csr_entry->second->initialized_v) {
			return;
		}
	}
	try {
		auto csr = make_uniq<CSR>(client);
		// extra 2 spaces required for CSR padding
		// data contains a vector of elements so will need an anonymous function to
		// apply the first element id is repeated across, can I access the value
		// directly?
		csr->memory.Reserve<std::atomic<int64_t>>(v_size + 2);
		csr->v = make_unsafe_uniq_array<std::atomic<int64_t>>(v_size + 2);
		csr->vsize = v_size + 2;

		for (idx_t i = 0; i < (idx_t)v_size + 2; i++) {
			csr->v[i] = 0;
		}
		csr->initialized_v = true;
		context.csr_list[id] = std::move(csr);
	} catch (std::bad_alloc const &) {
		throw Exception(ExceptionType::INTERNAL, "Unable to initialize vector of size for csr vertex table "
		                                         "representation");
	}
}

static void CsrInitializeEdge(ClientContext &client, DuckPGQState &context, CSR &csr, int64_t v_size, int64_t e_size) {
	const lock_guard<mutex> csr_init_lock(context.csr_lock);
	if (csr.initialized_e) {
		return;
	}
	// e and edge_ids
	csr.memory.Reserve<int64_t>(2 * e_size);
	try {
		csr.e.resize(e_size, 0);
		csr.edge_ids.resize(e_size, 0);
	} catch (std::bad_alloc const &) {
		throw Exception(ExceptionType::INTERNAL, "Unable to initialize vector of size for csr edge table "
		                                         "representation");
	}
	InterruptChecker interrupt(client);
	for (auto i = 1; i < v_size + 2; i++) {
		interrupt.Step();
		csr.v[i] += csr.v[i - 1];
	}
	csr.initialized_e = true;
}

static void CsrInitializeWeight(DuckPGQState &context, CSR &csr, int64_t e_size, PhysicalType weight_type) {
	const lock_guard<mutex> csr_init_lock(context.csr_lock);
	if (csr.initialized_w) {
		return;
	}
	try {
		if (weight_type == PhysicalType::INT64) {
			csr.memory.Reserve<int64_t>(e_size);
			csr.w.resize(e_size, 0);
		} else if (weight_type == PhysicalType::DOUBLE) {
			csr.memory.Reserve<double>(e_size);
			csr.w_double.resize(e_size, 0);
		} else {
			throw NotImplementedException("Unrecognized weight type detected.");
		}
	} catch (std::bad_alloc const &) {
		throw Exception(ExceptionType::INTERNAL, "Unable to initialize vector of size for csr weight table "
		                                         "representation");
	}

	csr.initialized_w = true;
}

//! create_csr_vertex(csr_id, vertex count, inserted edges): creates the CSR with every degree 0, unless it exists.
//! Returns the CSR id. The last argument is there to run this after the edges are inserted.
static void CreateCsrFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CSRFunctionData>();
	auto &context = state.GetContext();
	auto duckpgq_state = GetDuckPGQState(context);
	UnaryExecutor::Execute<int64_t, int32_t>(args.data[1], result, args.size(), [&](int64_t vertex_count) {
		CsrInitializeVertex(context, *duckpgq_state, info.id, vertex_count);
		return info.id;
	});
}

static void CreateCsrVertexFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CSRFunctionData>();

	auto duckpgq_state = GetDuckPGQState(info.context);
	int64_t input_size = args.data[1].GetValue(0).GetValue<int64_t>();
	// Other threads may be inserting into csr_list concurrently, so look the entry up under the lock; this runs
	// once per chunk, not per row
	CSR *csr = nullptr;
	{
		lock_guard<mutex> csr_lookup_lock(duckpgq_state->csr_lock);
		auto csr_entry = duckpgq_state->csr_list.find(info.id);
		if (csr_entry != duckpgq_state->csr_list.end() && csr_entry->second->initialized_v) {
			csr = csr_entry->second.get();
		}
	}
	if (!csr) {
		CsrInitializeVertex(info.context, *duckpgq_state, info.id, input_size);
		lock_guard<mutex> csr_lookup_lock(duckpgq_state->csr_lock);
		auto csr_entry = duckpgq_state->csr_list.find(info.id);
		if (csr_entry == duckpgq_state->csr_list.end() || !csr_entry->second) {
			throw InternalException("CSR %d disappeared while it was being initialized", info.id);
		}
		csr = csr_entry->second.get();
	}

	BinaryExecutor::Execute<int64_t, int64_t, int64_t>(args.data[2], args.data[3], result, args.size(),
	                                                   [&](int64_t src, int64_t cnt) {
		                                                   int64_t edge_count = 0;
		                                                   csr->v[src + 2] = cnt;
		                                                   edge_count = edge_count + cnt;
		                                                   return edge_count;
	                                                   });
}

// Places each edge of the chunk (arguments 4 to 7: source, destination, edge id, weight) in the CSR; a row with a
// NULL argument is left out and answered with NULL
template <class T>
static void InsertWeightedEdges(DataChunk &args, CSR &csr, vector<T> &weights, Vector &result) {
	GenericExecutor::ExecuteQuaternary<PrimitiveType<int64_t>, PrimitiveType<int64_t>, PrimitiveType<int64_t>,
	                                   PrimitiveType<T>, PrimitiveType<int32_t>>(
	    args.data[4], args.data[5], args.data[6], args.data[7], result, args.size(),
	    [&](PrimitiveType<int64_t> src, PrimitiveType<int64_t> dst, PrimitiveType<int64_t> edge_id,
	        PrimitiveType<T> weight) {
		    auto pos = static_cast<int64_t>(++csr.v[src.val + 1]) - 1;
		    csr.e[pos] = dst.val;
		    csr.edge_ids[pos] = edge_id.val;
		    weights[pos] = weight.val;
		    return PrimitiveType<int32_t>(static_cast<int32_t>(weight.val));
	    });
}

//! Erases the CSR when the query ends, so that a failed build does not leave it behind for the next query.
static void DeleteCSRAtQueryEnd(DuckPGQState &duckpgq_state, int32_t id) {
	lock_guard<mutex> csr_delete_lock(duckpgq_state.csr_lock);
	duckpgq_state.csr_to_delete.insert(id);
}

static void CreateCsrEdgeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CSRFunctionData>();

	auto duckpgq_state = GetDuckPGQState(info.context, true);

	int64_t vertex_size = args.data[1].GetValue(0).GetValue<int64_t>();
	int64_t edge_size = args.data[2].GetValue(0).GetValue<int64_t>();
	int64_t edge_size_count = args.data[3].GetValue(0).GetValue<int64_t>();
	if (edge_size != edge_size_count) {
		DeleteCSRAtQueryEnd(*duckpgq_state, info.id);
		throw ConstraintException("Non-existent/non-unique vertices detected. Make sure all "
		                          "vertices referred by edge tables exist and are unique for path-finding queries.");
	}

	auto &csr = duckpgq_state->GetCSR(info.id, "create_csr_edge");
	try {
		CsrInitializeEdge(state.GetContext(), *duckpgq_state, csr, vertex_size, edge_size);
	} catch (OutOfMemoryException &) {
		// Do not keep a CSR without edges (and its reservation) beyond this query
		DeleteCSRAtQueryEnd(*duckpgq_state, info.id);
		throw;
	} catch (InterruptException &) {
		// Nor one whose vertex offsets are only partly summed
		DeleteCSRAtQueryEnd(*duckpgq_state, info.id);
		throw;
	}
	if (info.weight_type == LogicalType::SQLNULL) {
		TernaryExecutor::Execute<int64_t, int64_t, int64_t, int32_t>(
		    args.data[4], args.data[5], args.data[6], result, [&](int64_t src, int64_t dst, int64_t edge_id) {
			    auto pos = static_cast<int64_t>(++csr.v[src + 1]) - 1;
			    csr.e[pos] = dst;
			    csr.edge_ids[pos] = edge_id;
			    // The CSR id, for a query that passes the CSR on to a function that reads it
			    return info.id;
		    });
		return;
	}
	auto weight_type = args.data[7].GetType().InternalType();
	try {
		CsrInitializeWeight(*duckpgq_state, csr, edge_size, weight_type);
	} catch (OutOfMemoryException &) {
		DeleteCSRAtQueryEnd(*duckpgq_state, info.id);
		throw;
	}
	if (weight_type == PhysicalType::INT64) {
		InsertWeightedEdges<int64_t>(args, csr, csr.w, result);
		return;
	}
	InsertWeightedEdges<double>(args, csr, csr.w_double, result);
}

ScalarFunctionSet GetCSRVertexFunction() {
	ScalarFunctionSet set("create_csr_vertex");

	set.AddFunction(ScalarFunction(
	    "create_csr_vertex", {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	    LogicalType::BIGINT, CreateCsrVertexFunction, CSRFunctionData::CSRVertexBind));

	ScalarFunction create_csr("create_csr_vertex", {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT},
	                          LogicalType::INTEGER, CreateCsrFunction, CSRFunctionData::CSRBind);
	// Volatile, so that the optimizer does not run it while planning when the counts are constants.
	create_csr.SetVolatile();
	create_csr.SetFallible();
	set.AddFunction(create_csr);

	return set;
}

ScalarFunctionSet GetCSREdgeFunction() {
	ScalarFunctionSet set("create_csr_edge");
	/* 1. CSR ID
	 * 2. Vertex size
	 * 3. Sum of the edges (assuming all unique vertices)
	 * 4. Edge size (to ensure all vertices are unique this should equal point 3)
	 * 4. source rowid
	 * 5. destination rowid
	 * 6. edge rowid
	 * 7. <optional> edge weight (INT OR DOUBLE)
	 */

	//! No edge weight
	set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT,
	                                LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	                               LogicalType::INTEGER, CreateCsrEdgeFunction, CSRFunctionData::CSREdgeBind));

	//! Integer for edge weight
	set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT,
	                                LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	                               LogicalType::INTEGER, CreateCsrEdgeFunction, CSRFunctionData::CSREdgeBind));

	//! Double for edge weight
	set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT,
	                                LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::DOUBLE},
	                               LogicalType::INTEGER, CreateCsrEdgeFunction, CSRFunctionData::CSREdgeBind));

	// A CSR id without a vertex CSR, duplicate vertices, or edges over the memory limit are reported as an error.
	set.SetFallible();
	return set;
}

//------------------------------------------------------------------------------
// Register functions
//------------------------------------------------------------------------------
void CoreScalarFunctions::RegisterCSRCreationScalarFunctions(ExtensionLoader &loader) {
	loader.RegisterFunction(GetCSREdgeFunction());
	loader.RegisterFunction(GetCSRVertexFunction());
}

} // namespace duckdb
