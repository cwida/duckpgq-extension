//===----------------------------------------------------------------------===//
//                         DuckPGQ
//
// duckpgq/core/optimizer/factorized_join_optimizer.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckpgq/common.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/column_binding_map.hpp"

namespace duckdb {

class BoundAggregateExpression;
class LogicalAggregate;
class LogicalComparisonJoin;
class Optimizer;

//! A column telling how many flattened rows each row of a factorized subtree stands for
struct FactorizedMultiplicity {
	ColumnBinding binding;
	LogicalType type;
	//! The column comes from the side of an outer join that may have no match; a NULL there stands for one row
	bool null_is_one = false;
};

//! Aggregates that can be computed from a factorized join result
enum class FactorizedAggregateKind : uint8_t { COUNT_STAR, COUNT, SUM, MIN_MAX };

//! Rewrites aggregates over n:m joins into factorized form: a join side whose columns are not needed above the join
//! is pre-aggregated by its join keys, and the aggregate above is corrected with the resulting multiplicities.
//! For a path pattern (a)->(b)->(c) this turns count(*) into sum(in_degree(b) * out_degree(b)).
class FactorizedJoinOptimizer {
public:
	static constexpr const char *SETTING_NAME = "duckpgq_factorized_joins";
	static constexpr const char *OPERATOR_SETTING_NAME = "duckpgq_factorized_join_operator";
	static constexpr const char *DIRECTORY_SETTING_NAME = "duckpgq_factorized_join_directory";

	FactorizedJoinOptimizer(ClientContext &context, Optimizer &optimizer);

	static void Optimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan);
	void Run(unique_ptr<LogicalOperator> &plan);

private:
	void VisitOperator(unique_ptr<LogicalOperator> &op);
	//! Returns true when the subtree below the aggregate has been visited, whether or not it was rewritten
	bool TryFactorizeAggregate(unique_ptr<LogicalOperator> &op);
	//! Whether every aggregate of `aggr` has a factorized form, and which
	static bool GetAggregateKinds(const LogicalAggregate &aggr, vector<FactorizedAggregateKind> &kinds);
	//! Factorizes the subtree below the aggregate `op` and corrects its aggregates; false when nothing was factorized
	bool FactorizeAggregate(unique_ptr<LogicalOperator> &op, const vector<FactorizedAggregateKind> &kinds);
	//! Computes an ungrouped aggregate over a join with one `<>` condition as the factorized aggregate over the join
	//! without it minus the one over the join with `=` in its place (factorized_inequality_join.cpp)
	bool TrySubtractInequality(unique_ptr<LogicalOperator> &op, const vector<FactorizedAggregateKind> &kinds);
	static bool CanSubtractInequality(const LogicalAggregate &aggr, const vector<FactorizedAggregateKind> &kinds);
	//! Whether the subtree has one such join, with an estimate of its output, and gives the same rows when read twice
	static bool HasRepeatableInequalityJoin(LogicalOperator &child);
	//! A copy of the aggregate `op` over the join without the inequality, or with `=` in its place when `equal`;
	//! appends the count of the input of each sum and records its position in `sum_counts`. `join` is set to that join
	//! in the copy. Null when the plan cannot be copied
	unique_ptr<LogicalOperator> CreateInequalityBranch(unique_ptr<LogicalOperator> &op, bool equal,
	                                                   const vector<FactorizedAggregateKind> &kinds,
	                                                   vector<idx_t> &sum_counts,
	                                                   optional_ptr<LogicalComparisonJoin> &join);
	//! Factorizes the aggregate of a branch; true when `join`, the former inequality join, was factorized
	bool FactorizeInequalityBranch(unique_ptr<LogicalOperator> &branch, const vector<FactorizedAggregateKind> &kinds,
	                               LogicalComparisonJoin &join);
	//! The sum over the first branch minus the one over the second, NULL when no counted input is left
	unique_ptr<Expression> SubtractSums(unique_ptr<Expression> sums[2], unique_ptr<Expression> counts[2],
	                                    const LogicalType &type);
	unique_ptr<Expression> Subtract(unique_ptr<Expression> left, unique_ptr<Expression> right);
	//! Replaces `op` by a projection of `projection_list` over `child`, and rebinds the references to `old_bindings`
	//! in the plan to the columns of that projection
	void ProjectOutput(unique_ptr<LogicalOperator> &op, unique_ptr<LogicalOperator> child,
	                   const vector<ColumnBinding> &old_bindings, vector<unique_ptr<Expression>> projection_list);
	//! Rewrites `op` so that it still emits the `required` columns under their current bindings, but possibly with
	//! fewer rows; returns the multiplicity columns that were added to the output (empty when nothing changed)
	vector<FactorizedMultiplicity> Factorize(unique_ptr<LogicalOperator> &op, const column_binding_set_t &required);
	vector<FactorizedMultiplicity> FactorizeJoin(unique_ptr<LogicalOperator> &op, const column_binding_set_t &required);
	//! Replaces a join whose two sides are both only counted by a FACTORIZED_GROUP_JOIN
	vector<FactorizedMultiplicity> FactorizeBothSides(unique_ptr<LogicalOperator> &op,
	                                                  const column_binding_set_t (&key_bindings)[2],
	                                                  idx_t key_estimate);
	vector<FactorizedMultiplicity> FactorizeProjection(unique_ptr<LogicalOperator> &op,
	                                                   const column_binding_set_t &required);
	vector<FactorizedMultiplicity> FactorizeFilter(unique_ptr<LogicalOperator> &op,
	                                               const column_binding_set_t &required);
	//! Fallback for operators that are not factorized: look for further aggregates below them
	vector<FactorizedMultiplicity> VisitChildren(unique_ptr<LogicalOperator> &op);

	//! Wraps `child` in GROUP BY keys with a single count or multiplicity sum
	unique_ptr<LogicalAggregate> CreateKeyAggregate(unique_ptr<LogicalOperator> child,
	                                                vector<unique_ptr<Expression>> keys,
	                                                const vector<FactorizedMultiplicity> &multiplicities,
	                                                vector<idx_t> &key_to_group, FactorizedMultiplicity &result);
	unique_ptr<Expression> RewriteAggregate(const BoundAggregateExpression &aggregate, FactorizedAggregateKind kind,
	                                        const Expression &product);
	//! The product of all multiplicities as a BIGINT expression
	unique_ptr<Expression> MultiplicityProduct(const vector<FactorizedMultiplicity> &multiplicities);
	unique_ptr<Expression> Multiply(unique_ptr<Expression> left, unique_ptr<Expression> right);
	unique_ptr<BoundAggregateExpression> BindAggregate(const string &name, vector<unique_ptr<Expression>> children);

	static bool GetAggregateKind(const BoundAggregateExpression &aggregate, FactorizedAggregateKind &kind);
	//! Whether pre-aggregating `side` by the join keys is expected to shrink it
	static bool SideCollapses(const LogicalComparisonJoin &join, idx_t side);
	static idx_t EstimateKeyCount(const LogicalComparisonJoin &join);
	//! Bounds of a single integer join key from the statistics of both sides; false when unknown or too wide
	bool GetDirectoryBounds(const LogicalComparisonJoin &join, Value &directory_min, idx_t &directory_range) const;

private:
	ClientContext &context;
	Optimizer &optimizer;
	unique_ptr<LogicalOperator> *root = nullptr;
	bool changed = false;
	//! The join whose factorization `FactorizeJoin` reports in `watched_join_factorized`
	optional_ptr<LogicalComparisonJoin> watched_join;
	bool watched_join_factorized = false;
	//! Use the dedicated operator instead of GROUP BY + hash join when both join sides collapse
	bool use_operator = true;
	//! Let the operator count into a dense array when the key bounds are known
	bool use_directory = true;
};

struct CoreOptimizer {
	static void Register(ExtensionLoader &loader);
};

} // namespace duckdb
