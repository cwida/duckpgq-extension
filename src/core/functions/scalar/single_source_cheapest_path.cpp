#include "duckpgq/core/functions/scalar/single_source_cheapest_path.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include <duckpgq/core/utils/duckpgq_utils.hpp>
#include <duckpgq_extension.hpp>

namespace duckdb {

struct SingleSourceCheapestPathFunctionData final : FunctionData {
	SingleSourceCheapestPathFunctionData(ClientContext &context, string name, int32_t csr_id, bool integer_weights,
	                                     SingleSourceCheapestPathInfo search,
	                                     shared_ptr<SingleSourceCheapestPathState> state)
	    : context(context), name(std::move(name)), csr_id(csr_id), integer_weights(integer_weights),
	      search(std::move(search)), state(std::move(state)) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<SingleSourceCheapestPathFunctionData>(context, name, csr_id, integer_weights, search, state);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<SingleSourceCheapestPathFunctionData>();
		return name == other.name && csr_id == other.csr_id && integer_weights == other.integer_weights;
	}

	ClientContext &context;
	//! The name of the function, for its error messages.
	string name;
	int32_t csr_id;
	bool integer_weights;
	SingleSourceCheapestPathInfo search;
	shared_ptr<SingleSourceCheapestPathState> state;
};

static unique_ptr<FunctionData> SingleSourceCheapestPathBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	auto &bound_function = input.GetBoundFunction();
	auto name = bound_function.GetName().GetIdentifierName();
	if (!arguments[0]->IsFoldable()) {
		throw InvalidInputException("Id must be constant.");
	}
	if (!arguments[3]->IsFoldable()) {
		throw InvalidInputException("The weight type of %s must be constant.", name);
	}
	auto csr_id = ExpressionExecutor::EvaluateScalar(context, *arguments[0]).GetValue<int32_t>();
	auto integer_weights = ExpressionExecutor::EvaluateScalar(context, *arguments[3]).GetValue<bool>();
	bound_function.SetReturnType(integer_weights ? LogicalType::BIGINT : LogicalType::DOUBLE);
	GetDuckPGQState(context)->csr_to_delete.insert(csr_id);
	auto &search = bound_function.GetExtraFunctionInfo().Cast<SingleSourceCheapestPathInfo>();
	return make_uniq<SingleSourceCheapestPathFunctionData>(context, name, csr_id, integer_weights, search,
	                                                       make_shared_ptr<SingleSourceCheapestPathState>(context));
}

static void ComputeDistances(DuckPGQState &duckpgq_state, const SingleSourceCheapestPathFunctionData &info,
                             int64_t source) {
	auto &state = *info.state;
	auto csr = duckpgq_state.TryGetCSR(info.csr_id);
	state.source = source;
	state.computed = true;
	if (!csr || !csr->initialized_e) {
		// create_csr_edge never ran a row: the edge table has no edge with a weight, so the source reaches only itself.
		if (info.integer_weights) {
			state.Allocate(source + 1, state.dist_bigint);
		} else {
			state.Allocate(source + 1, state.dist_double);
		}
		state.reached[source] = true;
		return;
	}
	auto vertex_count = NumericCast<int64_t>(csr->VertexCount());
	if (!csr->IsVertex(source)) {
		throw InvalidInputException("%s: source vertex %d is outside the vertex range", info.name, source);
	}
	if (info.integer_weights) {
		if (csr->w.size() != csr->e.size()) {
			throw InternalException("%s: the CSR has no integer weight for every edge", info.name);
		}
		info.search.search_bigint(info.context, *csr, vertex_count, source, csr->w, state, state.dist_bigint);
	} else {
		if (csr->w_double.size() != csr->e.size()) {
			throw InternalException("%s: the CSR has no floating-point weight for every edge", info.name);
		}
		info.search.search_double(info.context, *csr, vertex_count, source, csr->w_double, state, state.dist_double);
	}
}

template <class T>
static void WriteDistances(const SingleSourceCheapestPathState &state, const vector<T> &dist, Vector &vertices,
                           idx_t count, Vector &result) {
	UnaryExecutor::Execute<int64_t, T>(vertices, result, count, [&](int64_t vertex) {
		if (vertex < 0 || vertex >= static_cast<int64_t>(state.reached.size()) || !state.reached[vertex]) {
			return optional<T>();
		}
		return optional<T>(dist[vertex]);
	});
}

static void SingleSourceCheapestPathFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<SingleSourceCheapestPathFunctionData>();
	auto duckpgq_state = GetDuckPGQState(info.context);

	auto source_values = args.data[1].Values<int64_t>();

	auto &search = *info.state;
	lock_guard<mutex> guard(search.lock);
	for (auto entry : source_values) {
		if (!entry.IsValid()) {
			throw InvalidInputException("%s: the source vertex does not exist", info.name);
		}
		auto source = entry.GetValue();
		if (!search.computed || search.source != source) {
			if (search.computed) {
				throw InvalidInputException("%s: the source vertex must be the same for every row", info.name);
			}
			ComputeDistances(*duckpgq_state, info, source);
		}
	}
	if (info.integer_weights) {
		WriteDistances<int64_t>(search, search.dist_bigint, args.data[2], args.size(), result);
	} else {
		WriteDistances<double>(search, search.dist_double, args.data[2], args.size(), result);
	}
	duckpgq_state->csr_to_delete.insert(info.csr_id);
}

ScalarFunction CreateSingleSourceCheapestPathFunction(Identifier name,
                                                      SingleSourceCheapestPathSearch<int64_t> search_bigint,
                                                      SingleSourceCheapestPathSearch<double> search_double) {
	ScalarFunction function(std::move(name),
	                        {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BOOLEAN},
	                        LogicalType::ANY, SingleSourceCheapestPathFunction, SingleSourceCheapestPathBind);
	function.SetExtraFunctionInfo<SingleSourceCheapestPathInfo>(search_bigint, search_double);
	// Invalid weights, an unknown source and an overflowing path length are reported as errors.
	function.SetFallible();
	return function;
}

} // namespace duckdb
