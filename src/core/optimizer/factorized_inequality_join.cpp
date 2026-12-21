#include "duckpgq/core/optimizer/factorized_join_optimizer.hpp"

#include "duckpgq/core/operator/logical_factorized_group_join.hpp"

#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/logical_operator_deep_copy.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

// An aggregate over a join with `a <> b` among its equalities equals the aggregate over the join without it, restricted
// to non-NULL `a` and `b`, minus the aggregate over the join with `a = b`. Both of those can be factorized.

static bool IsInequalityJoin(const LogicalComparisonJoin &join, idx_t &inequality) {
	if (join.join_type != JoinType::INNER || !join.duplicate_eliminated_columns.empty()) {
		return false;
	}
	idx_t equalities = 0;
	idx_t inequalities = 0;
	for (idx_t i = 0; i < join.conditions.size(); i++) {
		auto &condition = join.conditions[i];
		if (!condition.IsComparison()) {
			return false;
		}
		if (condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL) {
			equalities++;
		} else if (condition.GetComparisonType() == ExpressionType::COMPARE_NOTEQUAL) {
			inequalities++;
			inequality = i;
		} else {
			return false;
		}
	}
	return equalities > 0 && inequalities == 1;
}

//! Collects the inequality joins on the part of the plan the aggregate is linear in: each row of such a join
//! contributes to the aggregate independently of the other rows
static void CollectInequalityJoins(LogicalOperator &op, vector<reference<LogicalComparisonJoin>> &joins) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
		CollectInequalityJoins(*op.children[0], joins);
		return;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto &join = op.Cast<LogicalComparisonJoin>();
		idx_t inequality;
		if (IsInequalityJoin(join, inequality)) {
			joins.push_back(join);
		}
		// Only the preserved side of an outer join emits a row per input row
		if (join.join_type == JoinType::INNER || join.join_type == JoinType::LEFT) {
			CollectInequalityJoins(*join.children[0], joins);
		}
		if (join.join_type == JoinType::INNER || join.join_type == JoinType::RIGHT) {
			CollectInequalityJoins(*join.children[1], joins);
		}
		return;
	}
	default:
		return;
	}
}

static optional_ptr<LogicalComparisonJoin> FindInequalityJoin(LogicalOperator &op) {
	vector<reference<LogicalComparisonJoin>> joins;
	CollectInequalityJoins(op, joins);
	// One subtraction per aggregate, so that k inequalities do not become 2^k branches
	if (joins.size() != 1) {
		return nullptr;
	}
	return &joins[0].get();
}

//! Whether evaluating the subtree twice gives the same rows both times
static bool IsRepeatable(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		if (!op.Cast<LogicalGet>().GetTable()) {
			return false;
		}
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		break;
	default:
		return false;
	}
	bool is_volatile = false;
	LogicalOperatorVisitor::EnumerateExpressions(
	    op, [&](const unique_ptr<Expression> *expr) { is_volatile = is_volatile || (*expr)->IsVolatile(); });
	if (is_volatile) {
		return false;
	}
	for (auto &child : op.children) {
		if (!IsRepeatable(*child)) {
			return false;
		}
	}
	return true;
}

//! The estimated number of rows the leaves of the subtree read; false when an estimate is missing
static bool GetLeafRows(const LogicalOperator &op, idx_t &rows) {
	if (op.children.empty()) {
		if (!op.has_estimated_cardinality) {
			return false;
		}
		rows += op.estimated_cardinality;
		return true;
	}
	for (auto &child : op.children) {
		if (!GetLeafRows(*child, rows)) {
			return false;
		}
	}
	return true;
}

//! A copied plan loses the cardinality estimates and the join statistics that the factorization decides by
static void CopyEstimates(const LogicalOperator &source, LogicalOperator &target) {
	if (source.type != target.type || source.children.size() != target.children.size()) {
		throw InternalException("FactorizedJoinOptimizer: the copied plan differs from the original");
	}
	target.estimated_cardinality = source.estimated_cardinality;
	target.has_estimated_cardinality = source.has_estimated_cardinality;
	if (source.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &source_conditions = source.Cast<LogicalComparisonJoin>().conditions;
		auto &target_conditions = target.Cast<LogicalComparisonJoin>().conditions;
		for (idx_t i = 0; i < source_conditions.size(); i++) {
			auto &condition = source_conditions[i];
			if (!condition.IsComparison()) {
				continue;
			}
			if (condition.GetLeftStats()) {
				target_conditions[i].SetLeftStats(condition.GetLeftStats()->ToUnique());
			}
			if (condition.GetRightStats()) {
				target_conditions[i].SetRightStats(condition.GetRightStats()->ToUnique());
			}
		}
	}
	for (idx_t i = 0; i < source.children.size(); i++) {
		CopyEstimates(*source.children[i], *target.children[i]);
	}
}

static unique_ptr<LogicalOperator> FilterNotNull(unique_ptr<LogicalOperator> child, const Expression &expr) {
	auto is_not_null = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
	is_not_null->GetChildrenMutable().push_back(expr.Copy());
	auto filter = make_uniq<LogicalFilter>(std::move(is_not_null));
	filter->estimated_cardinality = child->estimated_cardinality;
	filter->has_estimated_cardinality = child->has_estimated_cardinality;
	filter->children.push_back(std::move(child));
	filter->ResolveOperatorTypes();
	return std::move(filter);
}

//! Drops the inequality and keeps only the rows where both of its sides are non-NULL, as `<>` does
static void DropInequality(LogicalComparisonJoin &join, idx_t inequality) {
	// The statistics of a join condition describe the rows that pass it, so they cannot tell whether a side has NULLs
	auto &condition = join.conditions[inequality];
	join.children[0] = FilterNotNull(std::move(join.children[0]), condition.GetLHS());
	join.children[1] = FilterNotNull(std::move(join.children[1]), condition.GetRHS());
	join.conditions.erase(join.conditions.begin() + NumericCast<int64_t>(inequality));
}

static void InvertInequality(LogicalComparisonJoin &join, idx_t inequality) {
	auto &condition = join.conditions[inequality];
	JoinCondition equality(condition.GetLHS().Copy(), condition.GetRHS().Copy(), ExpressionType::COMPARE_EQUAL);
	if (condition.GetLeftStats()) {
		equality.SetLeftStats(condition.GetLeftStats()->ToUnique());
	}
	if (condition.GetRightStats()) {
		equality.SetRightStats(condition.GetRightStats()->ToUnique());
	}
	condition = std::move(equality);
}

bool FactorizedJoinOptimizer::HasRepeatableInequalityJoin(LogicalOperator &child) {
	auto join = FindInequalityJoin(child);
	return join && join->has_estimated_cardinality && IsRepeatable(child);
}

//! The subtraction pays when the inequality join emits at least as many rows as its branches read together
static bool InequalityPays(const LogicalComparisonJoin &join, const unique_ptr<LogicalOperator> (&branches)[2]) {
	idx_t branch_rows = 0;
	for (auto &branch : branches) {
		if (!GetLeafRows(*branch, branch_rows)) {
			return false;
		}
	}
	return join.estimated_cardinality >= branch_rows;
}

unique_ptr<Expression> FactorizedJoinOptimizer::Subtract(unique_ptr<Expression> left, unique_ptr<Expression> right) {
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(left));
	children.push_back(std::move(right));
	return BindBuiltinScalarFunction(context, Identifier("-"), std::move(children));
}

bool FactorizedJoinOptimizer::CanSubtractInequality(const LogicalAggregate &aggr,
                                                    const vector<FactorizedAggregateKind> &kinds) {
	if (!aggr.groups.empty() || aggr.expressions.empty()) {
		return false;
	}
	for (idx_t i = 0; i < kinds.size(); i++) {
		if (kinds[i] == FactorizedAggregateKind::MIN_MAX) {
			return false;
		}
		if (kinds[i] != FactorizedAggregateKind::SUM) {
			continue;
		}
		// A floating-point difference loses the precision of the smaller sum
		auto &input = *aggr.expressions[i]->Cast<BoundAggregateExpression>().GetChildren()[0];
		if (!FactorizedKeyFitsInBigint(input.GetReturnType())) {
			return false;
		}
	}
	return HasRepeatableInequalityJoin(*aggr.children[0]);
}

unique_ptr<LogicalOperator>
FactorizedJoinOptimizer::CreateInequalityBranch(unique_ptr<LogicalOperator> &op, bool equal,
                                                const vector<FactorizedAggregateKind> &kinds, vector<idx_t> &sum_counts,
                                                optional_ptr<LogicalComparisonJoin> &join) {
	unique_ptr<LogicalOperator> branch;
	LogicalOperatorDeepCopy deep_copy(optimizer.binder, nullptr);
	try {
		branch = deep_copy.DeepCopy(op);
	} catch (NotImplementedException &) {
		// An operator the copy does not support: leave the plan as it is
		return nullptr;
	}
	CopyEstimates(*op, *branch);
	auto &aggr = branch->Cast<LogicalAggregate>();
	// A sum over rows whose inputs are all NULL is NULL, so the difference needs the difference of the counts
	for (idx_t i = 0; i < kinds.size(); i++) {
		if (kinds[i] != FactorizedAggregateKind::SUM) {
			continue;
		}
		vector<unique_ptr<Expression>> children;
		children.push_back(aggr.expressions[i]->Cast<BoundAggregateExpression>().GetChildren()[0]->Copy());
		auto count = BindAggregate("count", std::move(children));
		if (!count) {
			throw InternalException("FactorizedJoinOptimizer: could not bind the count of a summed column");
		}
		sum_counts[i] = aggr.expressions.size();
		aggr.expressions.push_back(std::move(count));
	}
	aggr.ResolveOperatorTypes();
	join = FindInequalityJoin(*aggr.children[0]);
	idx_t inequality = 0;
	if (!join || !IsInequalityJoin(*join, inequality)) {
		throw InternalException("FactorizedJoinOptimizer: the copied plan has no inequality join");
	}
	if (equal) {
		InvertInequality(*join, inequality);
	} else {
		DropInequality(*join, inequality);
	}
	return branch;
}

bool FactorizedJoinOptimizer::FactorizeInequalityBranch(unique_ptr<LogicalOperator> &branch,
                                                        const vector<FactorizedAggregateKind> &kinds,
                                                        LogicalComparisonJoin &join) {
	// References created by factorizing a branch only live inside that branch; a nested rewrite watches its own join
	auto plan_root = root;
	auto outer_join = watched_join;
	auto outer_factorized = watched_join_factorized;
	root = &branch;
	watched_join = &join;
	watched_join_factorized = false;
	auto factorized = FactorizeAggregate(branch, kinds) && watched_join_factorized;
	root = plan_root;
	watched_join = outer_join;
	watched_join_factorized = outer_factorized;
	return factorized;
}

unique_ptr<Expression> FactorizedJoinOptimizer::SubtractSums(unique_ptr<Expression> sums[2],
                                                             unique_ptr<Expression> counts[2],
                                                             const LogicalType &type) {
	auto subtrahend = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, type);
	subtrahend->GetChildrenMutable().push_back(std::move(sums[1]));
	subtrahend->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::Numeric(type, 0)));
	auto no_rows = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
	                                                 Subtract(std::move(counts[0]), std::move(counts[1])),
	                                                 make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	unique_ptr<Expression> null_value = make_uniq<BoundConstantExpression>(Value(type));
	return make_uniq<BoundCaseExpression>(std::move(no_rows), std::move(null_value),
	                                      Subtract(std::move(sums[0]), std::move(subtrahend)));
}

bool FactorizedJoinOptimizer::TrySubtractInequality(unique_ptr<LogicalOperator> &op,
                                                    const vector<FactorizedAggregateKind> &kinds) {
	auto &aggr = op->Cast<LogicalAggregate>();
	if (!CanSubtractInequality(aggr, kinds)) {
		return false;
	}
	// Branch 0 drops the inequality, branch 1 turns it into an equality
	auto aggregate_count = aggr.expressions.size();
	vector<idx_t> sum_counts(aggregate_count, DConstants::INVALID_INDEX);
	unique_ptr<LogicalOperator> branches[2];
	optional_ptr<LogicalComparisonJoin> joins[2];
	for (idx_t b = 0; b < 2; b++) {
		branches[b] = CreateInequalityBranch(op, b == 1, kinds, sum_counts, joins[b]);
		if (!branches[b]) {
			return false;
		}
	}
	if (!InequalityPays(*FindInequalityJoin(*aggr.children[0]), branches)) {
		return false;
	}
	auto branch_kinds = kinds;
	for (auto &count : sum_counts) {
		if (count != DConstants::INVALID_INDEX) {
			branch_kinds.push_back(FactorizedAggregateKind::COUNT);
		}
	}
	// The cost rule measured the expansion of the inequality join, so the rewrite pays only when both branches
	// factorize that join; otherwise the original plan, which enumerates it once, is kept
	for (idx_t b = 0; b < 2; b++) {
		if (!FactorizeInequalityBranch(branches[b], branch_kinds, *joins[b])) {
			return false;
		}
	}

	vector<ColumnBinding> bindings[2];
	for (idx_t b = 0; b < 2; b++) {
		branches[b]->ResolveOperatorTypes();
		bindings[b] = branches[b]->GetColumnBindings();
	}
	auto column = [&](idx_t b, idx_t i) -> unique_ptr<Expression> {
		return make_uniq<BoundColumnRefExpression>(branches[b]->types[i], bindings[b][i]);
	};
	vector<unique_ptr<Expression>> projection_list;
	for (idx_t i = 0; i < aggregate_count; i++) {
		auto &old_type = aggr.expressions[i]->GetReturnType();
		unique_ptr<Expression> difference;
		if (kinds[i] == FactorizedAggregateKind::SUM) {
			unique_ptr<Expression> sums[2] = {column(0, i), column(1, i)};
			unique_ptr<Expression> counts[2] = {column(0, sum_counts[i]), column(1, sum_counts[i])};
			difference = SubtractSums(sums, counts, old_type);
		} else {
			difference = Subtract(column(0, i), column(1, i));
		}
		projection_list.push_back(BoundCastExpression::AddCastToType(context, std::move(difference), old_type));
	}
	auto old_bindings = aggr.GetColumnBindings();
	auto cross_product = LogicalCrossProduct::Create(std::move(branches[0]), std::move(branches[1]));
	cross_product->SetEstimatedCardinality(1);
	ProjectOutput(op, std::move(cross_product), old_bindings, std::move(projection_list));
	changed = true;
	return true;
}

} // namespace duckdb
