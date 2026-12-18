#pragma once

#include "duckpgq/common.hpp"

namespace duckdb {

//! The settings of the path-finding operator and the CSR index. The translation of MATCH, the optimizer rule, the
//! operator and the index all depend on them, so this one component registers them and is the only code that reads
//! them from the context; the others call the typed getters below.
struct CorePGQOptions {
	//! Search the quantified edges of GRAPH_TABLE with the path-finding operator
	static constexpr const char *PATH_FINDING_OPERATOR_SETTING_NAME = "duckpgq_path_finding_operator";
	//! A CSR index is created and used only when foreign keys hold both ends of its edge table
	static constexpr const char *CSR_INDEX_REQUIRES_FOREIGN_KEY_SETTING_NAME = "duckpgq_csr_index_requires_foreign_key";
	//! The fraction of an epoch's edges at which a CSR index folds its change log
	static constexpr const char *CSR_INDEX_FOLD_RATIO_SETTING_NAME = "duckpgq_csr_index_fold_ratio";
	//! For tests only: 'key=value,key=value' overrides of the internal parameters, so that a small graph reaches the
	//! code a threshold reserves for a large one
	static constexpr const char *DEBUG_SETTING_NAME = "duckpgq_path_finding_debug";

	static void Register(ExtensionLoader &loader);
};

bool GetPathFindingOption(ClientContext &context);
int32_t GetLightPartitionMultiplier(ClientContext &context);
double_t GetHeavyPartitionFraction(ClientContext &context);
int32_t GetPathFindingPushPullFrontierGate(ClientContext &context);
bool GetPathFindingReachOption(ClientContext &context);
int32_t GetPathFindingThreadsPerBatch(ClientContext &context);
int32_t GetPathFindingMaxConcurrentBatches(ClientContext &context);
int32_t GetPathFindingReverseOrientationRatio(ClientContext &context);
int32_t GetPathFindingSourceGroupRatio(ClientContext &context);
double_t GetCSRIndexFoldRatio(ClientContext &context);

bool GetCSRIndexMergeFold(ClientContext &context);

bool GetCSRIndexRequiresForeignKey(ClientContext &context);
bool GetCSRIndexMergeFoldVerify(ClientContext &context);

double_t GetCSRIndexRenumberRatio(ClientContext &context);

bool GetPathFindingBidirectionalPair(ClientContext &context);
int32_t GetPathFindingSparseFrontierDivisor(ClientContext &context);
int32_t GetPathFindingFewSourcesLimit(ClientContext &context);
int32_t GetPathFindingFewSourcesLimitPairs(ClientContext &context);
bool GetPathFindingPairSearchDirectory(ClientContext &context);
bool GetPathFindingPairsCostRule(ClientContext &context);
int32_t GetPathFindingPairsCostSample(ClientContext &context);
int32_t GetPathFindingPairsCostRatioPercent(ClientContext &context);
int32_t GetPathFindingFewSourcesLimitLengths(ClientContext &context);
int32_t GetPathFindingFewSourcesLimitReach(ClientContext &context);
//! Level limit of the graph shape probe (GraphShapeProbe); 0 = no probe
int32_t GetPathFindingDeepGraphLevels(ClientContext &context);
//! Most CSR partitions for which a deep graph is searched source by source; 0 = no limit
int32_t GetPathFindingDeepGraphPartitions(ClientContext &context);
int64_t GetPathFindingWorkingSetCapSetting(ClientContext &context);
int64_t GetPathFindingTaskEdges(ClientContext &context);
int64_t GetPathFindingBitmapFilterWorkingSet(ClientContext &context);
int32_t GetPathFindingFrontierBitmapFilter(ClientContext &context);
int32_t GetPathFindingSparseLevelDivisor(ClientContext &context);
bool GetPathFindingSparseCheck(ClientContext &context);
int32_t GetPathFindingPartitionVertices(ClientContext &context);
//! Fewest CSR partitions of a graph when the partition width follows from partition_vertices
int32_t GetPathFindingMinimumPartitions(ClientContext &context);
int32_t GetPathFindingRowBucketRows(ClientContext &context);
bool GetPathFindingLaneWaves(ClientContext &context);
bool GetPathFindingSortSourceGroups(ClientContext &context);
bool GetPathFindingReachLanes(ClientContext &context);
int32_t GetPathFindingReachDenseDivisor(ClientContext &context);

} // namespace duckdb
