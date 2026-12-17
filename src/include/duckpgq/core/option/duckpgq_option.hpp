#pragma once

#include "duckpgq/common.hpp"

namespace duckdb {

//! The extension's settings, registered from one table (duckpgq_option.cpp) and read through the typed getters
struct CorePGQOptions {
	static void Register(ExtensionLoader &loader);
};

bool GetPathFindingOption(ClientContext &context);
int32_t GetLightPartitionMultiplier(ClientContext &context);
double_t GetHeavyPartitionFraction(ClientContext &context);
bool GetPathFindingBenchmarkOption(ClientContext &context);
string GetPathFindingBenchmarkPrefix(ClientContext &context);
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
int32_t GetPathFindingRowBucketRows(ClientContext &context);
bool GetPathFindingLaneWaves(ClientContext &context);
bool GetPathFindingSortSourceGroups(ClientContext &context);
bool GetPathFindingReachLanes(ClientContext &context);
int32_t GetPathFindingReachDenseDivisor(ClientContext &context);

} // namespace duckdb
