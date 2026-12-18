#include "duckpgq/core/operator/physical_path_finding_operator.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/logical_path_finding_operator.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq_state.hpp"

namespace duckdb {

//! Vertices of the CSR the kernels index, including the two padding vertices
idx_t GetPathFindingVSize(const PathFindingGlobalSinkState &gstate) {
	return gstate.route == PathFindingInputRoute::GLOBAL_CSR ? gstate.csr->vsize : gstate.vertex_count + 2;
}

idx_t GetPathFindingEdgeCount(const PathFindingGlobalSinkState &gstate) {
	switch (gstate.route) {
	case PathFindingInputRoute::GLOBAL_CSR:
		return gstate.csr->e.size();
	case PathFindingInputRoute::CSR_INDEX:
		return gstate.expected_edge_count;
	default:
		return gstate.endpoint_count;
	}
}

void RecordStrategy(ClientContext &context, const string &key, const string &value) {
	GetDuckPGQState(context)->RecordPathFindingStrategy(key, value);
}

const char *OrientationName(PathFindingSearchOrientation orientation) {
	return orientation == PathFindingSearchOrientation::REVERSE ? "reverse" : "forward";
}

PhysicalPathFinding::PhysicalPathFinding(PhysicalPlan &physical_plan, LogicalExtensionOperator &op,
                                         PhysicalOperator &pairs, PhysicalOperator *csr, PhysicalOperator *counts)
    : PhysicalComparisonJoin(physical_plan, op, TYPE, {}, JoinType::INNER, op.estimated_cardinality) {
	children.push_back(pairs);
	if (counts) {
		children.push_back(*counts);
	}
	if (csr) {
		children.push_back(*csr);
	}
	expressions = std::move(op.expressions);
	estimated_cardinality = op.estimated_cardinality;
	auto &path_finding_op = op.Cast<LogicalPathFindingOperator>();
	mode = path_finding_op.mode;
	input = path_finding_op.input;
}

vector<LogicalType> PhysicalPathFinding::PairTypes() const {
	vector<LogicalType> types(PAIR_PREFIX_COLUMNS, LogicalType::BIGINT);
	auto &input_types = children[0].get().GetTypes();
	types.insert(types.end(), input_types.begin(), input_types.end());
	return types;
}

static bool IsPathFindingFunction(const Expression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	       IsPathFindingMarkerName(expr.Cast<BoundFunctionExpression>().Function().GetName().GetIdentifierName());
}

static BoundFunctionExpression *FindPathFindingFunction(Expression &expr) {
	if (IsPathFindingFunction(expr)) {
		return &expr.Cast<BoundFunctionExpression>();
	}
	BoundFunctionExpression *result = nullptr;
	ExpressionIterator::EnumerateChildren(expr, [&](unique_ptr<Expression> &child) {
		if (!result) {
			result = FindPathFindingFunction(*child);
		}
	});
	return result;
}

BoundFunctionExpression &PhysicalPathFinding::PathFindingFunction(Expression &expr) {
	auto result = FindPathFindingFunction(expr);
	if (!result) {
		throw InternalException("Path-finding operator expression does not contain a path-finding function");
	}
	return *result;
}

static const BoundFunctionExpression *FindPathFindingFunction(const Expression &expr) {
	if (IsPathFindingFunction(expr)) {
		return &expr.Cast<BoundFunctionExpression>();
	}
	const BoundFunctionExpression *result = nullptr;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (!result) {
			result = FindPathFindingFunction(child);
		}
	});
	return result;
}

const BoundFunctionExpression &PhysicalPathFinding::PathFindingFunction(const Expression &expr) {
	auto result = FindPathFindingFunction(expr);
	if (!result) {
		throw InternalException("Path-finding operator expression does not contain a path-finding function");
	}
	return *result;
}

InsertionOrderPreservingMap<string> PhysicalPathFinding::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Mode"] = PathFindingModeName(mode);
	if (input.route == PathFindingInputRoute::BUFFERED_ENDPOINTS) {
		result["CSR Input"] = "radix-partitioned endpoints";
	}
	if (input.route == PathFindingInputRoute::CSR_INDEX) {
		result["CSR Input"] = "cached PartitionCSR";
	}
	if (!input.cache_key.empty()) {
		result["CSR Cache Key"] = input.cache_key;
	}
	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
OperatorResultType PhysicalPathFinding::ExecuteInternal(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                                        GlobalOperatorState &gstate, OperatorState &state) const {
	return OperatorResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
void PhysicalPathFinding::BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) {
	D_ASSERT(children.size() == 1 || children.size() == 2 || children.size() == 3);
	if (meta_pipeline.HasRecursiveCTE()) {
		throw NotImplementedException("Path Finding is not supported in recursive CTEs yet");
	}

	// becomes a source after both children fully sink their data
	meta_pipeline.GetState().SetPipelineSource(current, *this);

	// Create one child meta pipeline that will hold the LHS and RHS pipelines
	auto &child_meta_pipeline = meta_pipeline.CreateChildMetaPipeline(current, *this);
	switch (input.route) {
	case PathFindingInputRoute::CSR_INDEX: {
		D_ASSERT(children.size() == 1);
		auto pair_pipeline = child_meta_pipeline.GetBasePipeline();
		children[0].get().BuildPipelines(*pair_pipeline, child_meta_pipeline);
		return;
	}
	case PathFindingInputRoute::PRECOUNTED_ENDPOINTS: {
		// Nest the phases in reverse dependency order. Each meta-pipeline has its own finalize event, so the
		// count prefix sums and exact allocation complete before the fill scan starts.
		auto fill_pipeline = child_meta_pipeline.GetBasePipeline();
		children[2].get().BuildPipelines(*fill_pipeline, child_meta_pipeline);

		auto &count_meta_pipeline = child_meta_pipeline.CreateChildMetaPipeline(*fill_pipeline, *this);
		auto count_pipeline = count_meta_pipeline.GetBasePipeline();
		children[1].get().BuildPipelines(*count_pipeline, count_meta_pipeline);

		auto &pair_meta_pipeline = count_meta_pipeline.CreateChildMetaPipeline(*count_pipeline, *this);
		auto pair_pipeline = pair_meta_pipeline.GetBasePipeline();
		children[0].get().BuildPipelines(*pair_pipeline, pair_meta_pipeline);
		return;
	}
	default: {
		// The global CSR is sunk before the pairs; an endpoint input after them
		idx_t first = input.route == PathFindingInputRoute::GLOBAL_CSR ? 1 : 0;
		auto first_pipeline = child_meta_pipeline.GetBasePipeline();
		children[first].get().BuildPipelines(*first_pipeline, child_meta_pipeline);
		auto &second_pipeline = child_meta_pipeline.CreatePipeline();
		children[1 - first].get().BuildPipelines(second_pipeline, child_meta_pipeline);
		child_meta_pipeline.AddFinishEvent(second_pipeline);
		return;
	}
	}
}
} // namespace duckdb
