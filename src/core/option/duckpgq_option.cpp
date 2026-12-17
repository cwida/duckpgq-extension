#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/common.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

namespace {

struct DuckPGQSetting {
	const char *name;
	const char *description;
	LogicalType type;
	Value default_value;
};

//! Every setting of the extension: name, description, type and default. The defaults are the behaviour the paper
//! measures; the microbenchmark switches (snapshot cache onwards) each turn one mechanism off or move a threshold.
const vector<DuckPGQSetting> &Settings() {
	static const vector<DuckPGQSetting> settings = {
	    {"experimental_path_finding_operator", "Enables the experimental path finding operator to be triggered",
	     LogicalType::BOOLEAN, Value(false)},
	    {"experimental_path_finding_operator_light_partition_multiplier",
	     "Multiplier used for the light partitions of the local CSR partitioning", LogicalType::INTEGER, Value(1)},
	    {"experimental_path_finding_operator_heavy_partition_fraction",
	     "Fraction of edges part of the heavy partitions for the local CSR partitioning", LogicalType::DOUBLE,
	     Value(0.75)},
	    {"experimental_path_finding_operator_benchmark", "Write experimental path-finding operator benchmark CSV files",
	     LogicalType::BOOLEAN, Value(false)},
	    {"experimental_path_finding_operator_benchmark_lane_activity",
	     "Include per-iteration lane activity CSV output for the experimental path-finding operator",
	     LogicalType::BOOLEAN, Value(false)},
	    {"experimental_path_finding_operator_benchmark_prefix",
	     "Prefix for experimental path-finding operator benchmark CSV files", LogicalType::VARCHAR,
	     Value("path_finding_operator")},
	    {"experimental_path_finding_operator_build_reverse_csr",
	     "Build reverse local CSR partitions for path-finding operator experiments", LogicalType::BOOLEAN,
	     Value(false)},
	    {"experimental_path_finding_operator_push_pull_frontier_gate",
	     "Use pull in push/pull MS-BFS when frontier_vertices * gate is at least the vertex count",
	     LogicalType::INTEGER, Value(2)},
	    {"experimental_path_finding_operator_deduplicate_pairs",
	     "Deduplicate exact source/destination pairs inside each experimental path-finding operator batch",
	     LogicalType::BOOLEAN, Value(false)},
	    {"experimental_path_finding_operator_grouped_batches",
	     "Run MS-BFS batches on min(batches, threads) worker groups that reuse their working sets instead of "
	     "one event per batch (the microbenchmark baseline)",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_reach",
	     "Plan a path pattern whose destination is unbound or only filtered as a reach query: "
	     "the operator emits every vertex each source reaches instead of matching a pair list",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_reach_filtered",
	     "Also plan a destination with a non-key predicate as a reach query (the predicate is "
	     "applied after the reach); off, because a selective predicate lets the pair mode stop "
	     "each search early (LDBC BI19 at SF100: 5.9 s pair mode vs 7.1 s reach)",
	     LogicalType::BOOLEAN, Value(false)},
	    {"experimental_path_finding_operator_threads_per_batch",
	     "Tasks per phase of one MS-BFS worker group (a microbenchmark switch); values <= 0 derive them: the "
	     "group's share of the threads (threads / groups), each split into one task per task_edges edges of the "
	     "graph, at most the threads",
	     LogicalType::INTEGER, Value(0)},
	    {"experimental_path_finding_operator_max_concurrent_batches",
	     "Worker groups of the MS-BFS batch scheduler, each running one batch at a time on its own working set (a "
	     "microbenchmark switch); values <= 0 derive min(batches, threads), bounded by working_set_cap",
	     LogicalType::INTEGER, Value(0)},
	    {"experimental_path_finding_operator_reverse_orientation_ratio",
	     "Use reverse MS-BFS for regular path-finding when estimated distinct_src >= ratio * estimated distinct_dst; "
	     "values <= 0 disable adaptive reverse orientation",
	     LogicalType::INTEGER, Value(4)},
	    {"experimental_path_finding_operator_source_group_ratio",
	     "Group length queries by source (a few sources run the per-source frontier kernel, more run as MS-BFS waves "
	     "of "
	     "one lane per source); values <= 0 switch grouping off and run the former MS-BFS batches of one lane per pair",
	     LogicalType::INTEGER, Value(4)},
	    {"duckpgq_csr_index_fold_ratio",
	     "A CSR index folds its change log into a new epoch when the log exceeds this fraction of "
	     "the epoch's edges; 0 disables automatic folding. A thousandth since 18 Nov (a tenth before): with the "
	     "merge fold a fold costs a copy of the epoch, and under 16 readers the readers' throughput at a thousandth "
	     "was 1.4x to 5x that at a tenth (repro/results/probes_18nov_fold_policies)",
	     LogicalType::DOUBLE, Value(0.001)},
	    {"duckpgq_csr_index_snapshot_fast_path",
	     "A reader takes the cached snapshot of a CSR index without copying the change log and checking row "
	     "versions when the log has not changed since a reader that started no later saw every change in it as "
	     "committed",
	     LogicalType::BOOLEAN, Value(true)},
	    {"duckpgq_csr_index_merge_fold",
	     "A CSR index folds by merging its newest epoch with the folding transaction's overlay, sharing "
	     "the partitions that did not change, instead of scanning the table; vertex ids are not renumbered. Indexes "
	     "with a stored reverse side always scan",
	     LogicalType::BOOLEAN, Value(true)},
	    {"duckpgq_csr_index_renumber_ratio",
	     "With duckpgq_csr_index_merge_fold, a fold scans the table instead of merging once the vertices that are "
	     "numbered out of key order exceed this fraction of the vertices in key order; 0 never scans for that",
	     LogicalType::DOUBLE, Value(0.1)},
	    {"duckpgq_csr_index_fold_by_cost",
	     "A CSR index also folds when its readers have spent as long building snapshots of the change log since "
	     "the last fold as a fold takes; duckpgq_csr_index_fold_ratio stays the upper bound on the log",
	     LogicalType::BOOLEAN, Value(false)},
	    {"duckpgq_csr_index_requires_foreign_key",
	     "CREATE INDEX ... USING CSR fails unless each key column of the edge table has a FOREIGN KEY, and a path "
	     "query uses a CSR index only when FOREIGN KEY constraints hold both ends of the edge table (source keys "
	     "-> source vertex table, destination keys -> destination vertex table); without them the query builds "
	     "its CSR, whose join with the vertex table drops an edge that has no vertex row. With the keys DuckDB "
	     "refuses an edge without its vertex row and the delete of a vertex row that edges reference, so every "
	     "edge in the index has both of its vertices. false: the index is created and used without the keys, as "
	     "up to 10 Dec (an edge whose vertex row is missing is then a hop on the index route only)",
	     LogicalType::BOOLEAN, Value(true)},
	    {"duckpgq_csr_index_merge_fold_verify",
	     "Test switch: after a merge fold, also build the epoch from the table and fail unless both hold the same "
	     "edges",
	     LogicalType::BOOLEAN, Value(false)},
	    {"experimental_path_finding_operator_snapshot_cache",
	     "Reuse a CSR index snapshot across queries while the epoch, its change log and the "
	     "visible change groups are unchanged; false rebuilds the overlay for every query",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_target_early_termination",
	     "Stop a source-grouped search once every destination of the group is reached; false "
	     "searches to the depth bound or exhaustion",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_bidirectional_pair",
	     "A source group with one destination is searched from both ends (meet in the middle) when "
	     "the graph has a reverse side: an undirected CSR index or one WITH (reverse = true); false "
	     "searches from the source only",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_sparse_frontier_divisor",
	     "A source-grouped frontier is expanded vertex by vertex when frontier_size * divisor < "
	     "vertex_count, and by a sweep over the partitions otherwise; 0 always sweeps",
	     LogicalType::INTEGER, Value(64)},
	    {"experimental_path_finding_operator_few_sources_limit",
	     "Queries with at most this many distinct sources use the per-source frontier kernel instead "
	     "of MS-BFS lanes, whatever their shape; 0 always runs the lanes. -1 (default) leaves the limit "
	     "to the query's shape: _few_sources_limit_pairs, _few_sources_limit_lengths or "
	     "_few_sources_limit_reach (16 for every shape up to rc14)",
	     LogicalType::INTEGER, Value(-1)},
	    {"experimental_path_finding_operator_few_sources_limit_pairs",
	     "Used when _pairs_cost_rule is off (with the rule, pairs run per source until there are enough "
	     "of them for the rule's sample and one batch of lanes, and the rule decides from there). "
	     "The few-sources limit of a lengths query whose source groups can all be searched from both "
	     "ends (one destination per source, the other direction of the graph at hand): a search from "
	     "both ends stops where the two meet, so the per-source kernel stays ahead of the lanes to "
	     "far more sources than for the other shapes (measurement A of 1 Dec: lanes faster from 256 "
	     "to 1024 pairs on LDBC, at no count on the dense graphs). Applies when _few_sources_limit is -1",
	     LogicalType::INTEGER, Value(512)},
	    {"experimental_path_finding_operator_both_ends_lanes",
	     "Experiment (3 Dec): a lengths query whose source groups are all searched from both ends and "
	     "that runs on the lanes (more groups than _few_sources_limit_pairs) runs waves of two lane "
	     "sets, one from the sources over the forward side and one from the destinations over the "
	     "other side, a level at a time on the side with the smaller frontier; a pair is answered when "
	     "its two sides first touch. Two working sets per running wave. The deep-graph probe and the "
	     "pairs trial are not run for such a query",
	     LogicalType::BOOLEAN, Value(false)},
	    {"experimental_path_finding_operator_pairs_cost_rule",
	     "The source groups of a lengths query that have one destination and can be searched from both "
	     "ends (its pairs), when there are enough of them for a sample and one batch of lanes "
	     "(_pairs_cost_sample + 256), choose their kernel from two counts. A sample of them (spread "
	     "over the sources) runs per source; each search reports what it read (edges relaxed, row "
	     "lookups, rows tested) and the levels it ran. The per-source kernel costs the mean of that "
	     "per pair; a wave of 256 lanes costs the graph (edges + vertices) once per level a vertex is "
	     "reached at, taken as the sample's mean level count (at most 256), times "
	     "_pairs_cost_ratio_percent / 100. The comparison is made while the sample runs, and the sample "
	     "stops once it says lanes (its unfinished pairs join them). The remaining pairs run on the "
	     "cheaper kernel. No wave is run to decide and no time is measured. Replaces "
	     "the deep-graph probe for the pairs. false: lanes above the limit unless the probe finds a "
	     "deep graph, as up to 3 Dec (microbenchmark no_pairs_cost_rule)",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_pair_search_directory",
	     "A search from both ends, and a search from its source in its sparse levels, looks a vertex up "
	     "only in the partitions that hold edges of it, by the "
	     "directory of the CSR index (two bytes per vertex and partition with a row, four per vertex; "
	     "built with every epoch of the index, in memory). false: every partition is asked for the "
	     "vertex's row, as up to 8 Dec (the directory is still built)",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_pairs_cost_split",
	     "With _pairs_cost_rule: a source group with several destinations runs as one search from both "
	     "ends per destination when the rule's sample (taken over the destinations of the query) says "
	     "that the groups of a batch of lanes would together read less than half of what the graph "
	     "holds (edges + vertices); otherwise it stays one search from its source, a lane from two "
	     "sources on. false: such groups are always one search from their source, as up to 8 Dec",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_pairs_cost_sample", "Source groups of the sample of _pairs_cost_rule",
	     LogicalType::INTEGER, Value(32)},
	    {"experimental_path_finding_operator_pairs_cost_ratio_percent",
	     "The cost of one unit of a lane wave's work (an edge or vertex of the graph, once per level) "
	     "against one unit of a per-source search's work, in percent (_pairs_cost_rule)",
	     LogicalType::INTEGER, Value(100)},
	    {"experimental_path_finding_operator_pairs_trial",
	     "Experiment (2 Dec): a lengths query of more pairs than _few_sources_limit_pairs, every source "
	     "group searched from both ends, chooses its kernel from what its own searches cost. A sample of groups "
	     "spread over the sources run with the per-source kernel and are timed; one wave of lanes then "
	     "runs with that time, scaled to its group count and multiplied by _pairs_trial_margin_percent, "
	     "as its budget. A wave that ends within the budget sends the remaining groups to the lanes; a "
	     "wave that exceeds it is abandoned and every unfinished group is searched per source. Replaces "
	     "the deep-graph probe for this shape",
	     LogicalType::BOOLEAN, Value(false)},
	    {"experimental_path_finding_operator_pairs_trial_sample",
	     "Source groups of the sample of _pairs_trial, spread over the sources in the order of the waves",
	     LogicalType::INTEGER, Value(64)},
	    {"experimental_path_finding_operator_pairs_trial_margin_percent",
	     "The budget of the trial wave of _pairs_trial as a percentage of the per-source estimate for "
	     "the wave's groups",
	     LogicalType::INTEGER, Value(100)},
	    {"experimental_path_finding_operator_few_sources_limit_lengths",
	     "The few-sources limit of the other lengths queries (several destinations per source, or no "
	     "search from both ends). Applies when _few_sources_limit is -1. 1: two or more sources run on "
	     "the lanes (unless the probe finds a deep graph). It was 8 up to 8 Dec; on 13 graphs the lanes "
	     "are the faster kernel, or within 1.8 times of it at a few milliseconds, from two sources of "
	     "200 destinations on, and the per-source kernel at 8 sources was up to 4.3 times slower",
	     LogicalType::INTEGER, Value(1)},
	    {"experimental_path_finding_operator_few_sources_limit_reach",
	     "The few-sources limit of reach queries (sources x all). Applies when _few_sources_limit is -1",
	     LogicalType::INTEGER, Value(8)},
	    {"experimental_path_finding_operator_deep_graph_levels",
	     "Many sources run one single-source search each instead of MS-BFS lanes when the graph around "
	     "them is deep: a bounded search from a few of the sources is still expanding after this many "
	     "levels without having discovered 4096 vertices (a road network; a small-world graph reaches "
	     "the budget within a few levels). 0 switches the probe off: the source count alone decides",
	     LogicalType::INTEGER, Value(16)},
	    {"experimental_path_finding_operator_deep_graph_partitions",
	     "The deep-graph rule applies to graphs of at most this many CSR partitions. A single-source "
	     "search looks every frontier vertex up in every partition, so its cost grows with the "
	     "partition count while a lane wave's does not: on a deep graph of 121 partitions the lanes "
	     "are 3.7 times faster again (OSM Oberbayern cut into partitions of 4096 vertices; Germany "
	     "with 150 partitions: 1.4 times). 0 removes the limit",
	     LogicalType::INTEGER, Value(32)},
	    {"experimental_path_finding_operator_working_set_cap",
	     "Bytes of path-finding working state that may be live at once: bounds the MS-BFS worker "
	     "groups that run concurrently and the per-source searches in flight per round. -1 "
	     "(default) derives a quarter of DuckDB's memory_limit (the buffer manager's maximum), so "
	     "the bound follows the machine instead of a constant tuned to one; 0 removes the bound",
	     LogicalType::BIGINT, Value::BIGINT(-1)},
	    {"experimental_path_finding_operator_task_edges",
	     "Edges of the graph per level task of an MS-BFS worker group: the group's share of the "
	     "threads (threads / groups) is split into ceil(edges / task_edges) tasks each, at most the "
	     "threads in all, so the level tasks of all groups fill the executor on a large graph while a "
	     "small graph (SF10, 1.8M edges) keeps one task per thread of its share and no barrier spin at "
	     "its short levels; 0 never splits (the share only). 4 Mi measured 3 Nov",
	     LogicalType::BIGINT, Value::BIGINT(4LL * 1024 * 1024)},
	    {"experimental_path_finding_operator_bitmap_filter_working_set",
	     "Bytes of one MS-BFS working set (3 x lanes / 8 per vertex) above which one source's "
	     "visit line no longer stays cache resident, so frontier_bitmap_filter = -1 turns the "
	     "per-source bitmap test on (SF10's 14 MB stays off, SF100's 41 MB goes on)",
	     LogicalType::BIGINT, Value::BIGINT(32LL * 1024 * 1024)},
	    {"experimental_path_finding_operator_frontier_bitmap",
	     "MS-BFS keeps a one-bit-per-vertex summary of the frontier; a level with few active "
	     "vertices (count x sparse_frontier_divisor < V) expands them by row lookup from that "
	     "list instead of sweeping every partition row; false sweeps every level",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_frontier_bitmap_filter",
	     "On dense MS-BFS levels test the frontier bitmap per source before reading its visit "
	     "line: 1 on, 0 off, -1 (default) on when one working set exceeds bitmap_filter_working_set "
	     "(SF100: 1.2-1.6x faster) and off when it is cache resident (SF10: 10% overhead)",
	     LogicalType::INTEGER, Value(-1)},
	    {"experimental_path_finding_operator_sparse_level_divisor",
	     "An MS-BFS level whose active vertices x divisor < V expands the active vertices by row "
	     "lookup in each partition instead of sweeping the partition's rows (the first two and "
	     "the tail levels of a wave); 0 sweeps every level. 16 measured best (27 Oct)",
	     LogicalType::INTEGER, Value(16)},
	    {"experimental_path_finding_operator_sparse_check",
	     "On an MS-BFS level that was expanded by row lookup (a sparse level), the check phase visits "
	     "only the vertices the expansion wrote, clears the frontier's lane words only, updates the "
	     "summary bitmap for those vertices only and hands the next level its frontier as a list; "
	     "false passes over every vertex after every level, as up to rc14 (microbenchmark "
	     "no_sparse_check)",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_partition_vertices",
	     "Vertices per CSR partition (destination range) for the per-query build and for CREATE "
	     "INDEX ... USING CSR; 65535 (default, the widest a uint16 destination allows) gives the "
	     "fewest partitions: every frontier vertex costs one row lookup per partition and every "
	     "source's visit line is read once per partition, so coarse partitions are 1.5x faster "
	     "on many-batch pair lists and 2x on sources x all (W32, 27 Oct); a single batch keeps "
	     "its parallelism through destination sub-range tasks and pays 1.3-1.5x. <= 0 derives "
	     "the count from the thread count (threads x (1 + light_partition_multiplier))",
	     LogicalType::INTEGER, Value(65535)},
	    {"experimental_path_finding_operator_row_bucket_rows",
	     "Target sparse rows per bucket of a partition's row index (a bucket covers 2^k source ids, "
	     "k chosen so a bucket holds about this many rows; a lookup reads one bucket entry and scans "
	     "its rows). 2 since 20 Oct, a default rather than a tuned value; 0 builds no index and "
	     "looks rows up by binary search. Read when a CSR is built (per-query build, CREATE INDEX, "
	     "fold); a persisted index loads with the global value (microbenchmark row_buckets)",
	     LogicalType::INTEGER, Value(2)},
	    {"experimental_path_finding_operator_sub_range_tasks",
	     "When an MS-BFS batch has more workers than partitions, split each partition's "
	     "destination range into sub-range tasks so the batch keeps its parallelism on coarse "
	     "partitions (W32); false gives one task per partition",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_explore_variant",
	     "How the MS-BFS explore phase writes the lane words of the destinations. partitioned (default): "
	     "every destination-range partition has one owner, no synchronisation. The others are the "
	     "ablation of the partitioned CSR and traverse one unpartitioned CSR with 32-bit destinations, "
	     "derived from the partitions on first use and cached for the process: flat_serial (one "
	     "partition: one worker expands a level), flat_ranges (each worker owns a destination range "
	     "and reads every active row for its slice), flat_atomic (workers take source morsels and "
	     "update shared lane words with fetch_or), flat_locked (source morsels, striped spinlocks). "
	     "The flat variants need a CSR without pending index changes",
	     LogicalType::VARCHAR, Value("partitioned")},
	    {"duckpgq_csr_index_change_groups",
	     "A CSR index snapshot decides the visibility of a change group (one commit chunk of one "
	     "transaction) with one row-version check and applies it to every row of the group; false "
	     "checks every logged row individually (the microbenchmark of the per-row cost)",
	     LogicalType::BOOLEAN, Value(true)},
	    {"duckpgq_csr_index_group_memo",
	     "A CSR index remembers, per change group, the visibility bounds of the readers that did and did not see "
	     "its commit, and a later reader decides the group from those bounds where they suffice instead of "
	     "with a row-version check; false makes every reader check every group (the cost before the memo)",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_lane_waves",
	     "Source groups beyond the few-sources limit run as MS-BFS waves of one lane per source "
	     "with a destination set per lane (Then et al.) instead of one single-source search per "
	     "group; false keeps the per-source searches",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_sort_source_groups",
	     "Source groups are ordered by the vertex id of their source before they are cut into MS-BFS waves, so "
	     "sources with neighbouring ids share a wave (their frontiers overlap where the ids follow the graph's "
	     "structure); false keeps the order in which the sources first appear in the pairs",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_reach_lanes",
	     "Reach queries (sources x all vertices) with more distinct sources than the few-sources "
	     "limit run as MS-BFS waves of one lane per source, each lane recording every vertex it "
	     "reaches in the check phase; false runs one single-source search per source",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_reach_dense_divisor",
	     "Reach results: a source whose reached set passes 1/divisor of the vertices is stored as one "
	     "byte per vertex (distance + 1) instead of a list of (vertex, distance) entries; 0 keeps every "
	     "source as a list. The switch happens between BFS rounds; a lower divisor keeps more entries "
	     "in the lists first (at 64 the lists of a lane stay under an eighth of the array's bytes)",
	     LogicalType::INTEGER, Value::INTEGER(64)},
	    {"experimental_path_finding_operator_source_search_rounds",
	     "Per-source searches (paths, reach, few sources) run in rounds whose per-vertex arrays "
	     "fit the grouped-batches budget, at most one per thread, each search allocating its "
	     "arrays when it starts and freeing them when it ends; false starts every search at "
	     "once (the former behaviour, for the microbenchmark)",
	     LogicalType::BOOLEAN, Value(true)},
	    {"experimental_path_finding_operator_visit_prefetch",
	     "MS-BFS explore prefetches the visit line of the source this many rows ahead in the "
	     "partition's source list; 0 (default) disables",
	     LogicalType::INTEGER, Value(0)},
	};
	return settings;
}

//! The settings a user sets. Every other entry of Settings() is an internal parameter: fixed at its default and
//! overridden only through DEBUG_SETTING_NAME.
bool IsPublicSetting(const string &name) {
	return name == "experimental_path_finding_operator" || name == "duckpgq_csr_index_requires_foreign_key" ||
	       name == "duckpgq_csr_index_fold_ratio";
}

//! For tests only: 'key=value,key=value' overrides of internal parameters, so that a small graph reaches the code
//! a threshold reserves for a large one
constexpr const char *DEBUG_SETTING_NAME = "duckpgq_path_finding_debug";

//! The key of an internal parameter in DEBUG_SETTING_NAME: its name in Settings() without the prefix
string InternalParameterKey(const string &name) {
	const string operator_prefix = "experimental_path_finding_operator_";
	const string extension_prefix = "duckpgq_";
	if (StringUtil::StartsWith(name, operator_prefix)) {
		return name.substr(operator_prefix.size());
	}
	if (StringUtil::StartsWith(name, extension_prefix)) {
		return name.substr(extension_prefix.size());
	}
	return name;
}

const DuckPGQSetting *FindInternalParameter(const string &key) {
	for (auto &setting : Settings()) {
		if (!IsPublicSetting(setting.name) && InternalParameterKey(setting.name) == key) {
			return &setting;
		}
	}
	return nullptr;
}

//! The overrides in [text] as (key, value) pairs; throws for an entry that is not key=value
vector<std::pair<string, string>> ParseDebugOverrides(const string &text) {
	vector<std::pair<string, string>> overrides;
	for (auto &entry : StringUtil::Split(text, ',')) {
		auto separator = entry.find('=');
		if (separator == string::npos) {
			throw InvalidInputException("%s: '%s' is not key=value", DEBUG_SETTING_NAME, entry);
		}
		auto key = entry.substr(0, separator);
		auto value = entry.substr(separator + 1);
		StringUtil::Trim(key);
		StringUtil::Trim(value);
		overrides.emplace_back(std::move(key), std::move(value));
	}
	return overrides;
}

//! Rejects an unknown key or a value of the wrong type when the debug setting is set
void CheckDebugOverrides(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull()) {
		return;
	}
	for (auto &entry : ParseDebugOverrides(parameter.ToString())) {
		auto setting = FindInternalParameter(entry.first);
		if (!setting) {
			throw InvalidInputException("%s: unknown parameter '%s'", DEBUG_SETTING_NAME, entry.first);
		}
		if (!Value(entry.second).DefaultTryCastAs(setting->type)) {
			throw InvalidInputException("%s: '%s' is not a value for %s (%s)", DEBUG_SETTING_NAME, entry.second,
			                            entry.first, setting->type.ToString());
		}
	}
}

//! The current value of a public setting, or of an internal parameter: its default unless the debug setting
//! overrides it
template <class T>
T GetSetting(ClientContext &context, const char *name) {
	Value value;
	if (IsPublicSetting(name)) {
		if (!context.TryGetCurrentSetting(name, value)) {
			throw InternalException("DuckPGQ setting %s is not registered", name);
		}
		return value.GetValue<T>();
	}
	const DuckPGQSetting *setting = nullptr;
	for (auto &candidate : Settings()) {
		if (candidate.name == string(name)) {
			setting = &candidate;
			break;
		}
	}
	if (!setting) {
		throw InternalException("DuckPGQ parameter %s is not defined", name);
	}
	if (context.TryGetCurrentSetting(DEBUG_SETTING_NAME, value) && !value.IsNull()) {
		auto text = value.ToString();
		if (!text.empty()) {
			auto key = InternalParameterKey(name);
			for (auto &entry : ParseDebugOverrides(text)) {
				if (entry.first == key) {
					return Value(entry.second).DefaultCastAs(setting->type).GetValue<T>();
				}
			}
		}
	}
	return setting->default_value.GetValue<T>();
}

} // namespace

void CorePGQOptions::Register(ExtensionLoader &loader) {
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	for (auto &setting : Settings()) {
		if (IsPublicSetting(setting.name)) {
			config.AddExtensionOption(setting.name, setting.description, setting.type, setting.default_value);
		}
	}
	config.AddExtensionOption(DEBUG_SETTING_NAME,
	                          "For tests of the path-finding operator and the CSR index only: 'key=value,...' "
	                          "overrides of internal thresholds. Not a tuning interface; keys change without notice",
	                          LogicalType::VARCHAR, Value(""), CheckDebugOverrides, SetScope::SESSION, true);
}

bool GetPathFindingOption(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator");
}

int32_t GetLightPartitionMultiplier(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_light_partition_multiplier");
}

double_t GetHeavyPartitionFraction(ClientContext &context) {
	return GetSetting<double_t>(context, "experimental_path_finding_operator_heavy_partition_fraction");
}

bool GetPathFindingBenchmarkOption(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_benchmark");
}

bool GetPathFindingBenchmarkLaneActivityOption(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_benchmark_lane_activity");
}

string GetPathFindingBenchmarkPrefix(ClientContext &context) {
	return GetSetting<string>(context, "experimental_path_finding_operator_benchmark_prefix");
}

bool GetPathFindingBuildReverseCSR(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_build_reverse_csr");
}

int32_t GetPathFindingPushPullFrontierGate(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_push_pull_frontier_gate");
}

bool GetPathFindingDeduplicatePairs(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_deduplicate_pairs");
}

bool GetPathFindingGroupedBatches(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_grouped_batches");
}

bool GetPathFindingReachOption(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_reach");
}

bool GetPathFindingReachFilteredOption(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_reach_filtered");
}

int32_t GetPathFindingThreadsPerBatch(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_threads_per_batch");
}

int32_t GetPathFindingMaxConcurrentBatches(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_max_concurrent_batches");
}

int32_t GetPathFindingReverseOrientationRatio(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_reverse_orientation_ratio");
}

int32_t GetPathFindingSourceGroupRatio(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_source_group_ratio");
}

double_t GetCSRIndexFoldRatio(ClientContext &context) {
	return GetSetting<double_t>(context, "duckpgq_csr_index_fold_ratio");
}

bool GetCSRIndexSnapshotFastPath(ClientContext &context) {
	return GetSetting<bool>(context, "duckpgq_csr_index_snapshot_fast_path");
}

bool GetCSRIndexMergeFold(ClientContext &context) {
	return GetSetting<bool>(context, "duckpgq_csr_index_merge_fold");
}

double_t GetCSRIndexRenumberRatio(ClientContext &context) {
	return GetSetting<double_t>(context, "duckpgq_csr_index_renumber_ratio");
}

bool GetCSRIndexFoldByCost(ClientContext &context) {
	return GetSetting<bool>(context, "duckpgq_csr_index_fold_by_cost");
}

bool GetCSRIndexRequiresForeignKey(ClientContext &context) {
	return GetSetting<bool>(context, "duckpgq_csr_index_requires_foreign_key");
}

bool GetCSRIndexMergeFoldVerify(ClientContext &context) {
	return GetSetting<bool>(context, "duckpgq_csr_index_merge_fold_verify");
}

bool GetPathFindingSnapshotCache(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_snapshot_cache");
}

bool GetPathFindingTargetEarlyTermination(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_target_early_termination");
}

bool GetPathFindingBidirectionalPair(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_bidirectional_pair");
}

int32_t GetPathFindingSparseFrontierDivisor(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_sparse_frontier_divisor");
}

int32_t GetPathFindingFewSourcesLimit(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_few_sources_limit");
}

int32_t GetPathFindingFewSourcesLimitPairs(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_few_sources_limit_pairs");
}

bool GetPathFindingBothEndsLanes(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_both_ends_lanes");
}

bool GetPathFindingPairSearchDirectory(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_pair_search_directory");
}

bool GetPathFindingPairsCostRule(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_pairs_cost_rule");
}

bool GetPathFindingPairsCostSplit(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_pairs_cost_rule") &&
	       GetSetting<bool>(context, "experimental_path_finding_operator_pairs_cost_split");
}

int32_t GetPathFindingPairsCostSample(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_pairs_cost_sample");
}

int32_t GetPathFindingPairsCostRatioPercent(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_pairs_cost_ratio_percent");
}

bool GetPathFindingPairsTrial(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_pairs_trial");
}

int32_t GetPathFindingPairsTrialSample(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_pairs_trial_sample");
}

int32_t GetPathFindingPairsTrialMarginPercent(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_pairs_trial_margin_percent");
}

int32_t GetPathFindingFewSourcesLimitLengths(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_few_sources_limit_lengths");
}

int32_t GetPathFindingFewSourcesLimitReach(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_few_sources_limit_reach");
}

int32_t GetPathFindingDeepGraphLevels(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_deep_graph_levels");
}

int32_t GetPathFindingDeepGraphPartitions(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_deep_graph_partitions");
}

int64_t GetPathFindingWorkingSetCapSetting(ClientContext &context) {
	return GetSetting<int64_t>(context, "experimental_path_finding_operator_working_set_cap");
}

int64_t GetPathFindingTaskEdges(ClientContext &context) {
	return GetSetting<int64_t>(context, "experimental_path_finding_operator_task_edges");
}

int64_t GetPathFindingBitmapFilterWorkingSet(ClientContext &context) {
	return GetSetting<int64_t>(context, "experimental_path_finding_operator_bitmap_filter_working_set");
}

bool GetPathFindingFrontierBitmap(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_frontier_bitmap");
}

int32_t GetPathFindingFrontierBitmapFilter(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_frontier_bitmap_filter");
}

int32_t GetPathFindingSparseLevelDivisor(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_sparse_level_divisor");
}

bool GetPathFindingSparseCheck(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_sparse_check");
}

int32_t GetPathFindingPartitionVertices(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_partition_vertices");
}

int32_t GetPathFindingRowBucketRows(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_row_bucket_rows");
}

bool GetPathFindingSubRangeTasks(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_sub_range_tasks");
}

string GetPathFindingExploreVariant(ClientContext &context) {
	return GetSetting<string>(context, "experimental_path_finding_operator_explore_variant");
}

bool GetCSRIndexChangeGroups(ClientContext &context) {
	return GetSetting<bool>(context, "duckpgq_csr_index_change_groups");
}

bool GetCSRIndexGroupMemo(ClientContext &context) {
	return GetSetting<bool>(context, "duckpgq_csr_index_group_memo");
}

bool GetPathFindingLaneWaves(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_lane_waves");
}

bool GetPathFindingSortSourceGroups(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_sort_source_groups");
}

bool GetPathFindingReachLanes(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_reach_lanes");
}

int32_t GetPathFindingReachDenseDivisor(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_reach_dense_divisor");
}

bool GetPathFindingSourceSearchRounds(ClientContext &context) {
	return GetSetting<bool>(context, "experimental_path_finding_operator_source_search_rounds");
}

int32_t GetPathFindingVisitPrefetch(ClientContext &context) {
	return GetSetting<int32_t>(context, "experimental_path_finding_operator_visit_prefetch");
}

} // namespace duckdb
