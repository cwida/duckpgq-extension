#include "duckpgq/core/operator/physical_path_finding_operator.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckpgq/common.hpp"
#include "duckpgq/core/operator/graph_shape_probe.hpp"
#include "duckpgq/core/operator/iterative_length/grouped_iterative_length_event.hpp"
#include "duckpgq/core/operator/iterative_length/iterative_length_state.hpp"
#include "duckpgq/core/operator/iterative_length/lane_wave_state.hpp"
#include "duckpgq/core/operator/iterative_length/source_grouped_iterative_length_state.hpp"
#include "duckpgq/core/operator/path_finding_csr_build.hpp"
#include "duckpgq/core/operator/path_finding_scheduling.hpp"
#include "duckpgq/core/operator/phased_kernel_event.hpp"
#include "duckpgq/core/option/duckpgq_option.hpp"
#include "duckpgq/core/utils/duckpgq_utils.hpp"
#include "duckpgq/core/utils/parallel_for.hpp"
#include <atomic>
#include <chrono>

namespace duckdb {

namespace {

//! The per-source searches of one query and how many run at once: a round kernel claims the next search
//! when its current one ends, so at most `in_flight` searches hold their per-vertex arrays, chosen so that the
//! arrays fit the working-set cap (at least one search, at most one per thread); the threads are divided
//! over the searches in flight (SourceGroupedIterativeLengthState::concurrent_groups).
struct SourceSearchQueue {
	explicit SourceSearchQueue(vector<shared_ptr<SourceGroupedIterativeLengthState>> searches_p)
	    : searches(std::move(searches_p)) {
	}
	shared_ptr<SourceGroupedIterativeLengthState> Claim() {
		auto idx = next.fetch_add(1);
		return idx < searches.size() ? searches[idx] : nullptr;
	}
	vector<shared_ptr<SourceGroupedIterativeLengthState>> searches;
	atomic<idx_t> next {0};
};

class SourceSearchRoundKernel : public PhasedKernel {
public:
	explicit SourceSearchRoundKernel(shared_ptr<SourceSearchQueue> queue_p) : queue(std::move(queue_p)) {
	}

	bool Start() override {
		return StartNextSearch();
	}
	idx_t WorkerCount() const override {
		return current ? current->WorkerCount() : 1;
	}
	void RunPhase(idx_t worker_id, InterruptChecker &interrupt) override {
		current->RunPhase(worker_id, interrupt);
	}
	bool AdvancePhase() override {
		if (current->AdvancePhase()) {
			return true;
		}
		current->Finished();
		current.reset();
		return StartNextSearch();
	}
	void Finished() override {
		if (current) {
			current->Finished();
			current.reset();
		}
	}

private:
	//! Claims searches until one has levels to run; false when none is left
	bool StartNextSearch() {
		while (true) {
			current = queue->Claim();
			if (!current) {
				return false;
			}
			if (current->Start()) {
				return true;
			}
			// Nothing to search (source outside the graph, or exhausted at once): its results are still extracted
			current->Finished();
			current.reset();
		}
	}

	shared_ptr<SourceSearchQueue> queue;
	shared_ptr<SourceGroupedIterativeLengthState> current;
};

class SourceGroupedScheduleEvent : public PathFindingBatchSchedulerEvent {
public:
	SourceGroupedScheduleEvent(PathFindingGlobalSinkState &gstate_p, Pipeline &pipeline_p,
	                           const PhysicalPathFinding &op_p, ClientContext &context_p)
	    : PathFindingBatchSchedulerEvent(pipeline_p), gstate(gstate_p), op(op_p), context(context_p) {
	}

	void FinishEvent() override {
		vector<shared_ptr<Event>> batch_events;
		batch_events.reserve(gstate.source_group_sources.size());
		// This step passes over every group and every pair before a search runs
		InterruptChecker interrupt(context);
		interrupt.Check();
		auto &partition_csrs = gstate.search_orientation == PathFindingSearchOrientation::REVERSE
		                           ? gstate.local_csr_state->reverse_partition_csrs
		                           : gstate.local_csr_state->partition_csrs;
		RecordStrategy(context, "source_groups", std::to_string(gstate.source_group_sources.size()));
		auto group_count = gstate.source_group_sources.size();
		bool reach = gstate.mode == PathFindingOperatorMode::REACH;
		// Many sources run as MS-BFS waves of one lane per source instead of one single-source search per group:
		// lengths with destination lists (LaneWaveState) and reach (ReachLaneWaveState, each lane recording every
		// vertex it reaches), each behind its switch, more groups than the few-sources limit; paths keep the
		// per-source kernel for its parent pointers
		// The limit depends on the query's shape unless _few_sources_limit fixes it: a group searched from both
		// ends costs far less than a search to a destination list or to every vertex, so pairs stay with the
		// per-source kernel to many more sources
		auto few_sources_limit = GetPathFindingFewSourcesLimit(context);
		const char *limit_shape = "explicit";
		if (few_sources_limit < 0) {
			if (reach) {
				few_sources_limit = GetPathFindingFewSourcesLimitReach(context);
				limit_shape = "reach";
			} else if (AllGroupsFromBothEnds()) {
				few_sources_limit = PairsLimit();
				limit_shape = "pairs";
			} else {
				few_sources_limit = GetPathFindingFewSourcesLimitLengths(context);
				limit_shape = "lengths";
			}
		}
		RecordStrategy(context, "few_sources_limit", std::to_string(few_sources_limit));
		RecordStrategy(context, "few_sources_shape", limit_shape);
		bool lane_kernel = false;
		if (gstate.mode == PathFindingOperatorMode::ITERATIVE_LENGTH) {
			lane_kernel = GetPathFindingLaneWaves(context);
		} else if (reach) {
			lane_kernel = gstate.settings.reach_lanes;
		}
		bool lane_waves = lane_kernel && group_count > 1 &&
		                  (few_sources_limit <= 0 || group_count > NumericCast<idx_t>(few_sources_limit));
		// A lengths query with both kinds of source group, pairs (one destination, searched from both ends) and
		// groups with several destinations, is split: each kind follows its own rule (ScheduleByGroupShape), so
		// that one group with two destinations does not send a query of pairs to the lanes
		bool by_group = false;
		if (string(limit_shape) == "lengths" && lane_kernel && group_count > 1 &&
		    gstate.mode == PathFindingOperatorMode::ITERATIVE_LENGTH && BothEndsAvailable()) {
			// With the cost rule also a query whose groups all have several destinations: the rule decides which
			// of them run as searches from both ends (ScheduleSplitRule)
			auto pair_groups = PairGroupCount();
			by_group = pair_groups < group_count && (pair_groups > 0 || GetPathFindingPairsCostRule(context));
		}
		if (by_group) {
			lane_waves = true; // every group is built as a lane; those that run per source leave lane mode
		}
		// Pairs cost rule: what a sample of the query's searches read decides, see SchedulePairsCostRule; every
		// group is built as a lane and the groups that run per source leave lane mode
		bool cost_rule = lane_waves && string(limit_shape) == "pairs" && GetPathFindingPairsCostRule(context) &&
		                 group_count >= PairsCostSample() + LANE_LIMIT;
		if (lane_waves && !cost_rule && !by_group) {
			lane_waves = !ProbeDeepGraph(partition_csrs);
		}
		RecordStrategy(context, "source_group_kernel",
		               by_group ? "by_group_shape"
		                        : (cost_rule ? "pairs_cost_rule" : (lane_waves ? "lane_waves" : "per_source")));
		if (reach) {
			// The materialized reach result is bounded by memory_limit minus the working-set cap (ReachResultBudget)
			gstate.reach_budget = make_shared_ptr<ReachResultBudget>(context, gstate.settings.reach_result_cap);
			RecordStrategy(context, "reach_result_cap_mb",
			               std::to_string(gstate.settings.reach_result_cap / (1024ULL * 1024ULL)));
		}
		// The per-group arrays (distances, seen, frontier stamps, parents) are sized by the vertex count; with
		// many groups their allocation is spread over the threads
		vector<shared_ptr<SourceGroupedIterativeLengthState>> states(group_count);
		pair_own_side = make_shared_ptr<SearchGraphSide>(
		    SearchGraphSide {partition_csrs, SearchDeltaCSRs(gstate), SearchSuppressed(gstate)});
		// The sparse levels of a search from the source look a vertex up by the index's directory as well
		pair_own_side->FillDeltaIndices();
		RecordStrategy(context, "source_search_directory", AttachDirectory(*pair_own_side) ? "index" : "none");
		auto &group_side = pair_own_side;
		ParallelFor(context, group_count, gstate.num_threads, [&](idx_t begin, idx_t end, idx_t) {
			InterruptChecker build_interrupt(context);
			for (idx_t group_idx = begin; group_idx < end; group_idx++) {
				build_interrupt.Step();
				auto state = make_shared_ptr<SourceGroupedIterativeLengthState>(
				    context, gstate.source_group_sources[group_idx], group_side, gstate.num_threads,
				    GetPathFindingVSize(gstate), gstate.settings, lane_waves);
				state->max_depth = gstate.max_depth;
				state->min_depth = gstate.min_depth;
				state->reach_mode = reach;
				state->reach_budget = gstate.reach_budget;
				if (gstate.mode == PathFindingOperatorMode::SHORTEST_PATH) {
					state->EnableParentTracking();
				}
				if (group_idx < gstate.source_group_row_counts.size()) {
					state->ReserveTargets(gstate.source_group_row_counts[group_idx]);
				}
				states[group_idx] = std::move(state);
			}
		});
		for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
			auto state = std::move(states[group_idx]);
			interrupt.Step();
			state->output_chunks = std::move(gstate.source_group_output_chunks[group_idx]);
			if (reach && !gstate.source_group_preserve_output_order) {
				// Single group: every input row belongs to it
				gstate.source_group_rows.resize(group_count);
				for (auto &chunk : state->output_chunks) {
					interrupt.Step(chunk->size());
					for (idx_t row = 0; row < chunk->size(); row++) {
						gstate.source_group_rows[group_idx].emplace_back(chunk.get(), row);
					}
				}
			} else if (!gstate.source_group_preserve_output_order) {
				// Single group: every row of its chunks is a destination of this source
				for (auto &chunk : state->output_chunks) {
					RegisterTargets(*chunk, interrupt, [&](idx_t) { return state.get(); });
				}
			}
			auto state_idx = gstate.source_group_states.size();
			if (!gstate.source_group_preserve_output_order) {
				for (idx_t chunk_idx = 0; chunk_idx < state->output_chunks.size(); chunk_idx++) {
					gstate.source_group_output_refs.emplace_back(state_idx, chunk_idx);
				}
			}
			gstate.source_group_states.push_back(state);
		}
		if (gstate.mode == PathFindingOperatorMode::REACH) {
			gstate.source_group_rows.resize(group_count);
			gstate.reach_slices_done.clear();
			for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
				gstate.reach_slices_done.push_back(make_uniq<std::atomic<idx_t>>(0));
			}
		} else if (gstate.source_group_preserve_output_order) {
			// Several groups: the output rows stay in input order and are mapped to their group per row
			for (idx_t chunk_idx = 0; chunk_idx < gstate.global_output_batches.size(); chunk_idx++) {
				auto &row_groups = gstate.source_group_output_states[chunk_idx];
				RegisterTargets(*gstate.global_output_batches[chunk_idx], interrupt,
				                [&](idx_t row) -> SourceGroupedIterativeLengthState * {
					                auto group_idx = row_groups[row];
					                return group_idx == DConstants::INVALID_INDEX
					                           ? nullptr
					                           : gstate.source_group_states[group_idx].get();
				                });
				gstate.source_group_output_refs.emplace_back(DConstants::INVALID_INDEX, chunk_idx);
			}
		}
		// The groups in the order of the waves (by source id), or in their own order
		auto &wave_order = gstate.source_group_wave_order;
		D_ASSERT(wave_order.empty() || wave_order.size() == gstate.source_group_states.size());
		vector<shared_ptr<SourceGroupedIterativeLengthState>> ordered_groups;
		ordered_groups.reserve(gstate.source_group_states.size());
		for (idx_t position = 0; position < gstate.source_group_states.size(); position++) {
			ordered_groups.push_back(gstate.source_group_states[wave_order.empty() ? position : wave_order[position]]);
		}
		if (by_group) {
			ScheduleByGroupShape(std::move(ordered_groups));
			return;
		}
		if (cost_rule) {
			SchedulePairsCostRule(std::move(ordered_groups));
			return;
		}
		if (!lane_waves) {
			EnableBidirectionalSearches(gstate.source_group_states, "");
			ScheduleSourceSearches(gstate.source_group_states, batch_events, "");
		}
		if (lane_waves) {
			// Targets are registered now: pack the groups into waves of LANE_LIMIT lanes
			ScheduleLaneWaves(ordered_groups, batch_events, "");
		}
		ScheduleBatchEvents(std::move(batch_events));
	}

private:
	unsafe_vector<shared_ptr<LocalCSR>> &SearchPartitionCSRs() const {
		return gstate.search_orientation == PathFindingSearchOrientation::REVERSE
		           ? gstate.local_csr_state->reverse_partition_csrs
		           : gstate.local_csr_state->partition_csrs;
	}

	shared_ptr<LaneWaveState> MakeLaneWave(vector<shared_ptr<SourceGroupedIterativeLengthState>> wave_groups) const {
		auto &partition_csrs = SearchPartitionCSRs();
		shared_ptr<LaneWaveState> wave;
		if (gstate.mode == PathFindingOperatorMode::REACH) {
			wave =
			    make_shared_ptr<ReachLaneWaveState>(std::move(wave_groups), partition_csrs, gstate.num_threads, context,
			                                        GetPathFindingVSize(gstate), gstate.settings, gstate.reach_budget);
		} else {
			wave = make_shared_ptr<LaneWaveState>(std::move(wave_groups), partition_csrs, gstate.num_threads, context,
			                                      GetPathFindingVSize(gstate), gstate.settings);
		}
		wave->delta_csrs = SearchDeltaCSRs(gstate);
		wave->suppressed = SearchSuppressed(gstate);
		wave->max_depth = gstate.max_depth;
		wave->min_depth = gstate.min_depth;
		gstate.bfs_states.push_back(wave);
		return wave;
	}

	//! Events for the lanes: the groups, in the order given, packed into waves of LANE_LIMIT lanes
	void ScheduleLaneWaves(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &ordered_groups,
	                       vector<shared_ptr<Event>> &batch_events, const string &label) const {
		vector<shared_ptr<IterativeLengthState>> waves;
		for (idx_t begin = 0; begin < ordered_groups.size(); begin += LANE_LIMIT) {
			auto end = std::min<idx_t>(ordered_groups.size(), begin + LANE_LIMIT);
			vector<shared_ptr<SourceGroupedIterativeLengthState>> wave_groups(
			    ordered_groups.begin() + NumericCast<int64_t>(begin),
			    ordered_groups.begin() + NumericCast<int64_t>(end));
			waves.push_back(MakeLaneWave(std::move(wave_groups)));
		}
		RecordStrategy(context, label + "lane_waves", std::to_string(waves.size()));
		RecordStrategy(context, label + "lane_limit", std::to_string(LANE_LIMIT));
		if (waves.empty()) {
			return;
		}
		// The waves run as batches of the grouped scheduler: its window bounds how many working sets
		// (96 B per vertex each at 256 lanes) are live and its workers per group the tasks, as for a pair
		// list's batches
		AppendGroupedKernelEvents(gstate, std::move(waves), SearchPartitionCSRs().size(), *pipeline, op, context,
		                          label + "wave_", batch_events);
	}

	//! The other direction of the graph, as the per-source kernel's search from both ends takes it
	SearchGraphSide OppositeSide() const {
		auto &csr_state = *gstate.local_csr_state;
		if (gstate.search_orientation == PathFindingSearchOrientation::REVERSE) {
			return {csr_state.partition_csrs, csr_state.partition_delta_csrs, csr_state.partition_suppressed};
		}
		return {csr_state.reverse_partition_csrs, csr_state.reverse_partition_delta_csrs,
		        csr_state.reverse_partition_suppressed};
	}

	struct PairsCostRun;

	//! Edges (with the delta's) plus vertices of the search direction: what one level of a batch passes over
	double SearchGraphSize() const {
		double edges = 0;
		for (auto &csr : SearchPartitionCSRs()) {
			edges += static_cast<double>(csr->GetEdgeSize());
		}
		for (auto &delta : SearchDeltaCSRs(gstate)) {
			if (delta) {
				edges += static_cast<double>(delta->GetEdgeSize());
			}
		}
		return edges + static_cast<double>(GetPathFindingVSize(gstate));
	}

	//! Up to this many pairs run per source without asking. With the cost rule that is one less than the rule
	//! needs, its sample and one full batch (287): below it the lanes could not fill a batch and there is nothing
	//! to choose; from there the rule decides. Without the rule it is the setting _few_sources_limit_pairs.
	int32_t PairsLimit() const {
		if (GetPathFindingPairsCostRule(context)) {
			return NumericCast<int32_t>(PairsCostSample() + LANE_LIMIT - 1);
		}
		return GetPathFindingFewSourcesLimitPairs(context);
	}

	idx_t PairsCostSample() const {
		return NumericCast<idx_t>(std::max<int32_t>(1, GetPathFindingPairsCostSample(context)));
	}

	//! The pairs cost rule (duckpgq_path_finding_operator_pairs_cost_rule). The two kernels follow different
	//! cost laws. A per-source search from both ends stops at the first vertex its sides share: it costs what the
	//! pair's two neighbourhoods hold, whatever the size of the graph. A wave of lanes runs every level in full
	//! for all its lanes: it costs the graph, once for every level at which vertices are reached, whatever the
	//! distance of the pairs. Stage 1 runs a sample of the groups per source and keeps their results; each search
	//! counts what it read and its levels. Stage 2 compares, for one wave's worth of pairs,
	//!     per source:  LANE_LIMIT x mean work of a search
	//!     lanes:       (edges + vertices) x min(mean levels of a search, LANE_LIMIT) x ratio
	//! and runs the remaining groups on the cheaper kernel. Counts only: no wave is run to decide and no clock is
	//! read, so the choice does not depend on the threads or on the machine's load.
	//! The source groups of a query with pairs and with groups of several destinations. With the cost rule its
	//! sample decides for both kinds (ScheduleSplitRule). Without it each kind follows its limit: pairs per source
	//! up to _few_sources_limit_pairs, the other groups up to _few_sources_limit_lengths, above it the lanes unless
	//! the probe finds a deep graph.
	void ScheduleByGroupShape(vector<shared_ptr<SourceGroupedIterativeLengthState>> ordered_groups) {
		if (GetPathFindingPairsCostRule(context) && PreparePairSides()) {
			ScheduleSplitRule(std::move(ordered_groups));
			return;
		}
		auto &wave_order = gstate.source_group_wave_order;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> pairs;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> others;
		for (idx_t position = 0; position < ordered_groups.size(); position++) {
			auto group_idx = wave_order.empty() ? position : wave_order[position];
			auto &list = gstate.source_group_row_counts[group_idx] == 1 ? pairs : others;
			list.push_back(std::move(ordered_groups[position]));
		}
		auto pairs_limit = PairsLimit();
		auto others_limit = GetPathFindingFewSourcesLimitLengths(context);
		bool pairs_above = pairs_limit <= 0 || pairs.size() > NumericCast<idx_t>(pairs_limit);
		bool others_above = others_limit <= 0 || others.size() > NumericCast<idx_t>(others_limit);
		// The probe is asked once, and only when some groups would run on the lanes by their count
		bool deep = false;
		if (others_above || pairs_above) {
			deep = ProbeDeepGraph(SearchPartitionCSRs());
		}
		bool others_lanes = others_above && !deep;
		bool pairs_lanes = pairs_above && !deep;
		RecordStrategy(context, "pair_groups", std::to_string(pairs.size()));
		RecordStrategy(context, "other_groups", std::to_string(others.size()));
		RecordStrategy(context, "pair_groups_kernel", pairs_lanes ? "lane_waves" : "per_source");
		RecordStrategy(context, "other_groups_kernel", others_lanes ? "lane_waves" : "per_source");
		vector<shared_ptr<SourceGroupedIterativeLengthState>> per_source;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> lanes;
		auto &others_list = others_lanes ? lanes : per_source;
		others_list.insert(others_list.end(), others.begin(), others.end());
		auto &pairs_list = pairs_lanes ? lanes : per_source;
		pairs_list.insert(pairs_list.end(), pairs.begin(), pairs.end());
		vector<shared_ptr<Event>> batch_events;
		ScheduleGroupLists(per_source, lanes, batch_events, "");
		ScheduleBatchEvents(std::move(batch_events));
	}

	//! What the stages of ScheduleSplitRule share: the groups in the order of the waves, their destination counts,
	//! which of them the sample ran, and the sample's counts
	struct SplitRun {
		vector<shared_ptr<SourceGroupedIterativeLengthState>> groups;
		vector<idx_t> destinations;
		vector<bool> sampled;
		shared_ptr<PairSampleCounts> counts;
	};

	//! The pairs cost rule for a query that has source groups with several destinations. Such a group is one
	//! search from its source (a lane from two sources on), but a search from both ends per destination is far
	//! cheaper where the pairs cost rule chooses the per-source kernel. The rule's sample is taken
	//! over the destinations of the query (up to _pairs_cost_sample searches from both ends, spread over the
	//! groups); a group with d > 1 destinations then runs as d searches from both ends when
	//!     SPLIT_MARGIN x d x mean work x min(groups, LANE_LIMIT) <= (edges + vertices) x ratio
	//! that is, when the groups of a batch would together read less than half of what the graph holds. The margin
	//! is 2 because a search from both ends reads by row lookup and a batch by a sweep: at an equal count the
	//! split is the slower way, and at twice the count the two are level. A batch reads
	//! the graph at least once whatever its levels; with the levels in the comparison, as for pairs, a batch is
	//! overrated several times on dense graphs, which decides wrongly where the margin is thin. The bound also
	//! covers one search from the source,
	//! which reads at most the graph. The other groups run without a split: a lane, or per source from the source
	//! on a deep graph (the probe) or within _few_sources_limit_lengths. Groups with one destination follow the
	//! rule of SchedulePairsCostRule (with the levels).
	void ScheduleSplitRule(vector<shared_ptr<SourceGroupedIterativeLengthState>> ordered_groups) {
		auto &wave_order = gstate.source_group_wave_order;
		auto run = make_shared_ptr<SplitRun>();
		run->groups = std::move(ordered_groups);
		auto group_count = run->groups.size();
		idx_t total = 0;
		idx_t fewest = NumericLimits<idx_t>::Maximum();
		for (idx_t position = 0; position < group_count; position++) {
			auto group_idx = wave_order.empty() ? position : wave_order[position];
			auto destinations = std::max<idx_t>(1, gstate.source_group_row_counts[group_idx]);
			run->destinations.push_back(destinations);
			total += destinations;
			fewest = std::min(fewest, destinations);
		}
		// At most half of the query's searches, spread over the groups
		auto wanted = std::max<idx_t>(1, std::min<idx_t>(PairsCostSample(), (total + 1) / 2));
		auto sampled_groups = std::min<idx_t>(group_count, wanted);
		auto quota = (wanted + sampled_groups - 1) / sampled_groups;
		run->sampled.assign(group_count, false);
		run->counts = make_shared_ptr<PairSampleCounts>();
		vector<shared_ptr<SourceGroupedIterativeLengthState>> sample;
		idx_t searches = 0;
		for (idx_t s = 0; s < sampled_groups; s++) {
			auto position = s * group_count / sampled_groups;
			auto &group = run->groups[position];
			group->LeaveLaneMode();
			auto limit = std::min<idx_t>(run->destinations[position], quota);
			if (!group->EnableSplit(pair_own_side, pair_opposite_side, pair_scratch_pool, limit)) {
				group->ReturnToLaneMode();
				continue;
			}
			group->sample_counts = run->counts;
			run->sampled[position] = true;
			searches += limit;
			sample.push_back(group);
		}
		// The sample stops once even the groups with the fewest destinations would run on the lanes
		run->counts->one_level = fewest > 1;
		run->counts->graph =
		    SearchGraphSize() * static_cast<double>(GetPathFindingPairsCostRatioPercent(context)) / 100.0;
		run->counts->searches = static_cast<double>(std::max<idx_t>(1, searches));
		run->counts->lane_limit =
		    static_cast<double>(std::min<idx_t>(group_count, LANE_LIMIT) * fewest) * (fewest > 1 ? SPLIT_MARGIN : 1.0);
		vector<shared_ptr<Event>> sample_events;
		ScheduleSourceSearches(sample, sample_events, "pairs_cost_sample_");
		auto self = shared_from_this();
		auto choice_stage = make_shared_ptr<PathFindingStageEvent>(
		    *pipeline, [this, self, run](PathFindingStageEvent &stage) { FinishSplitRule(run, stage); });
		ScheduleBatchEvents(std::move(sample_events), choice_stage);
	}

	//! How much less than the graph the split groups of a batch must read (ScheduleSplitRule)
	static constexpr double SPLIT_MARGIN = 2.0;

	void FinishSplitRule(const shared_ptr<SplitRun> &run, PathFindingStageEvent &stage) {
		auto group_count = run->groups.size();
		double work = 0;
		double levels = 0;
		idx_t stopped = 0;
		for (idx_t position = 0; position < group_count; position++) {
			if (run->sampled[position]) {
				auto &group = run->groups[position];
				work += static_cast<double>(group->search_work);
				levels += static_cast<double>(group->search_levels);
				stopped += group->SampleAbandoned();
			}
		}
		auto searches = run->counts->searches;
		auto mean_work = work / searches;
		auto mean_levels = std::max(1.0, std::min(static_cast<double>(LANE_LIMIT), levels / searches));
		auto graph = SearchGraphSize();
		auto ratio = static_cast<double>(GetPathFindingPairsCostRatioPercent(context)) / 100.0;
		auto batch = static_cast<double>(std::min<idx_t>(group_count, LANE_LIMIT));
		// Pairs: a batch counted once per level. Several destinations: the most a group may have and still run as
		// searches from both ends, a batch counted as one pass
		bool pairs_per_source = false;
		double split_limit = 0;
		if (stopped == 0) {
			auto unbounded = static_cast<double>(NumericLimits<int32_t>::Maximum());
			pairs_per_source = mean_work * batch <= graph * ratio * mean_levels;
			split_limit =
			    mean_work > 0 ? std::min(unbounded, graph * ratio / (SPLIT_MARGIN * mean_work * batch)) : unbounded;
		}
		auto runs_as_pairs = [&](idx_t destinations) {
			return destinations == 1 ? pairs_per_source : static_cast<double>(destinations) <= split_limit;
		};
		idx_t pair_groups = 0;
		idx_t other_groups = 0;
		idx_t split_groups = 0;
		idx_t unsplit_groups = 0;
		for (idx_t position = 0; position < group_count; position++) {
			auto destinations = run->destinations[position];
			if (destinations == 1) {
				pair_groups++;
				continue;
			}
			other_groups++;
			if (runs_as_pairs(destinations)) {
				split_groups++;
			} else {
				unsplit_groups++;
			}
		}
		// The groups that stay one search from the source: lanes, or per source within the limit or on a deep graph
		auto others_limit = GetPathFindingFewSourcesLimitLengths(context);
		bool others_above = others_limit <= 0 || unsplit_groups > NumericCast<idx_t>(others_limit);
		bool deep = unsplit_groups > 0 && others_above && ProbeDeepGraph(SearchPartitionCSRs());
		bool others_lanes = others_above && !deep;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> pair_searches;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> from_source;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> lanes;
		for (idx_t position = 0; position < group_count; position++) {
			auto &group = run->groups[position];
			auto destinations = run->destinations[position];
			bool sampled = run->sampled[position];
			if (sampled && group->SplitDone() && !group->SampleAbandoned()) {
				continue; // the sample answered the group
			}
			if (runs_as_pairs(destinations)) {
				if (sampled) {
					group->ContinueSplit();
				} else {
					group->LeaveLaneMode();
					if (!group->EnableSplit(pair_own_side, pair_opposite_side, pair_scratch_pool, 0)) {
						from_source.push_back(group); // no destination in the graph: a search that ends at once
						continue;
					}
				}
				pair_searches.push_back(group);
				continue;
			}
			if (sampled) {
				group->ReturnToLaneMode();
			}
			if (destinations == 1 || others_lanes) {
				lanes.push_back(group);
			} else {
				group->LeaveLaneMode();
				from_source.push_back(group);
			}
		}
		RecordStrategy(context, "pair_groups", std::to_string(pair_groups));
		RecordStrategy(context, "other_groups", std::to_string(other_groups));
		RecordStrategy(context, "pair_groups_kernel", "pairs_cost_rule");
		RecordStrategy(context, "other_groups_kernel",
		               unsplit_groups == 0 ? "pair_searches"
		                                   : (string(split_groups > 0 ? "pair_searches+" : "") +
		                                      (others_lanes ? "lane_waves" : "per_source")));
		RecordStrategy(context, "pairs_cost_sample", std::to_string(static_cast<idx_t>(searches)));
		RecordStrategy(context, "pairs_cost_sample_stopped", std::to_string(stopped));
		RecordStrategy(context, "pairs_cost_sample_work", std::to_string(static_cast<idx_t>(work)));
		RecordStrategy(context, "pairs_cost_sample_levels", std::to_string(static_cast<idx_t>(levels)));
		RecordStrategy(context, "pairs_cost_choice", runs_as_pairs(1) ? "per_source" : "lane_waves");
		RecordStrategy(context, "pairs_cost_split_limit", std::to_string(static_cast<idx_t>(split_limit)));
		RecordStrategy(context, "pairs_cost_split_groups", std::to_string(split_groups));
		vector<shared_ptr<Event>> batch_events;
		ScheduleSourceSearches(pair_searches, batch_events, "pairs_cost_");
		ScheduleSourceSearches(from_source, batch_events, "other_groups_");
		if (!lanes.empty()) {
			ScheduleLaneWaves(lanes, batch_events, "pairs_cost_");
		}
		stage.ScheduleNext(std::move(batch_events));
	}

	//! Events for groups built as lanes: `per_source` leave lane mode and run on the per-source kernel (from both
	//! ends where a group has one destination), `lanes` run as waves
	void ScheduleGroupLists(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &per_source,
	                        const vector<shared_ptr<SourceGroupedIterativeLengthState>> &lanes,
	                        vector<shared_ptr<Event>> &batch_events, const string &label) const {
		if (!per_source.empty()) {
			for (auto &group : per_source) {
				group->LeaveLaneMode();
			}
			EnableBidirectionalSearches(per_source, label);
			ScheduleSourceSearches(per_source, batch_events, label);
		}
		if (!lanes.empty()) {
			ScheduleLaneWaves(lanes, batch_events, label);
		}
	}

	void SchedulePairsCostRule(vector<shared_ptr<SourceGroupedIterativeLengthState>> ordered_groups) {
		auto run = make_shared_ptr<PairsCostRun>();
		auto count = ordered_groups.size();
		auto sample_size = PairsCostSample();
		idx_t next_sample = 0;
		for (idx_t position = 0; position < count; position++) {
			if (next_sample < sample_size && position == next_sample * count / sample_size) {
				run->sample.push_back(std::move(ordered_groups[position]));
				next_sample++;
			} else {
				run->rest.push_back(std::move(ordered_groups[position]));
			}
		}
		// The sample counts while it runs and stops once the counts say "lanes" (PairSampleCounts)
		auto counts = make_shared_ptr<PairSampleCounts>();
		counts->graph = SearchGraphSize() * static_cast<double>(GetPathFindingPairsCostRatioPercent(context)) / 100.0;
		counts->searches = static_cast<double>(run->sample.size());
		counts->lane_limit = static_cast<double>(LANE_LIMIT);
		for (auto &group : run->sample) {
			group->LeaveLaneMode();
			group->sample_counts = counts;
		}
		vector<shared_ptr<Event>> sample_events;
		EnableBidirectionalSearches(run->sample, "pairs_cost_sample_");
		ScheduleSourceSearches(run->sample, sample_events, "pairs_cost_sample_");
		auto self = shared_from_this();
		auto choice_stage = make_shared_ptr<PathFindingStageEvent>(
		    *pipeline, [this, self, run](PathFindingStageEvent &stage) { FinishPairsCostRule(run, stage); });
		ScheduleBatchEvents(std::move(sample_events), choice_stage);
	}

	void FinishPairsCostRule(const shared_ptr<PairsCostRun> &run, PathFindingStageEvent &stage) {
		// The mean is over the whole sample: a pair that needs no search (a source with itself, an endpoint outside
		// the graph) costs the per-source kernel nothing and counts as that
		double work = 0;
		double levels = 0;
		idx_t searched = 0;
		for (auto &group : run->sample) {
			work += static_cast<double>(group->search_work);
			levels += static_cast<double>(group->search_levels);
			searched += group->search_work > 0;
		}
		auto sample = static_cast<double>(run->sample.size());
		RecordStrategy(context, "pairs_cost_sample_searched", std::to_string(searched));
		// The groups whose search the stopped sample abandoned are lanes again and run with the rest
		idx_t stopped = 0;
		for (auto &group : run->sample) {
			if (group->SampleAbandoned()) {
				group->ReturnToLaneMode();
				run->rest.push_back(group);
				stopped++;
			}
		}
		RecordStrategy(context, "pairs_cost_sample_stopped", std::to_string(stopped));
		auto vertices = static_cast<double>(GetPathFindingVSize(gstate));
		auto edges = SearchGraphSize() - vertices;
		auto wave_levels = std::max(1.0, std::min(static_cast<double>(LANE_LIMIT), levels / sample));
		auto per_source_work = static_cast<double>(LANE_LIMIT) * work / sample;
		auto lane_work = (edges + vertices) * wave_levels *
		                 static_cast<double>(GetPathFindingPairsCostRatioPercent(context)) / 100.0;
		// A stopped sample has decided for the lanes: its sums at that moment said so
		bool lanes = lane_work < per_source_work || stopped > 0;
		RecordStrategy(context, "pairs_cost_sample", std::to_string(run->sample.size()));
		RecordStrategy(context, "pairs_cost_sample_work", std::to_string(static_cast<idx_t>(work)));
		RecordStrategy(context, "pairs_cost_sample_levels", std::to_string(static_cast<idx_t>(levels)));
		RecordStrategy(context, "pairs_cost_edges", std::to_string(static_cast<idx_t>(edges)));
		RecordStrategy(context, "pairs_cost_vertices", std::to_string(static_cast<idx_t>(vertices)));
		RecordStrategy(context, "pairs_cost_per_source_work", std::to_string(static_cast<idx_t>(per_source_work)));
		RecordStrategy(context, "pairs_cost_lane_work", std::to_string(static_cast<idx_t>(lane_work)));
		RecordStrategy(context, "pairs_cost_choice", lanes ? "lane_waves" : "per_source");
		vector<shared_ptr<Event>> batch_events;
		if (lanes) {
			ScheduleLaneWaves(run->rest, batch_events, "pairs_cost_");
		} else {
			for (auto &group : run->rest) {
				group->LeaveLaneMode();
			}
			EnableBidirectionalSearches(run->rest, "pairs_cost_");
			ScheduleSourceSearches(run->rest, batch_events, "pairs_cost_");
		}
		stage.ScheduleNext(std::move(batch_events));
	}

	//! What the stages of the pairs cost rule share: the groups of the sample and the others
	struct PairsCostRun {
		vector<shared_ptr<SourceGroupedIterativeLengthState>> sample;
		vector<shared_ptr<SourceGroupedIterativeLengthState>> rest;
	};

	//! True when the graph around the sources is deep and sparse (GraphShapeProbe): lanes would run hundreds of
	//! levels with a pass over all vertices each, so the sources are searched one by one
	bool ProbeDeepGraph(const unsafe_vector<shared_ptr<LocalCSR>> &partition_csrs) const {
		auto level_limit = GetPathFindingDeepGraphLevels(context);
		if (level_limit <= 0) {
			return false;
		}
		// A single-source search pays one row lookup per partition for every frontier vertex: beyond a few dozen
		// partitions the lanes are the cheaper kernel again, also on a deep graph
		auto partition_limit = GetPathFindingDeepGraphPartitions(context);
		if (partition_limit > 0 && partition_csrs.size() > NumericCast<idx_t>(partition_limit)) {
			RecordStrategy(context, "shape_probe", "too_many_partitions");
			return false;
		}
		SearchGraphSide side {partition_csrs, SearchDeltaCSRs(gstate), SearchSuppressed(gstate)};
		if (!side.HasRowLookup()) {
			RecordStrategy(context, "shape_probe", "unavailable");
			return false;
		}
		auto start = std::chrono::steady_clock::now();
		// The probe spreads its searches over the sources in the order of the waves
		vector<int64_t> ordered_sources;
		if (!gstate.source_group_wave_order.empty()) {
			ordered_sources.reserve(gstate.source_group_wave_order.size());
			for (auto group_idx : gstate.source_group_wave_order) {
				ordered_sources.push_back(gstate.source_group_sources[group_idx]);
			}
		}
		auto shape = GraphShapeProbe::Run(side, NumericCast<idx_t>(GetPathFindingVSize(gstate)),
		                                  ordered_sources.empty() ? gstate.source_group_sources : ordered_sources,
		                                  NumericCast<idx_t>(level_limit));
		auto micros = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start);
		RecordStrategy(context, "shape_probe", shape.Deep() ? "deep" : "not_deep");
		// No commas in a strategy value: the CLI's CSV mode would quote the line and the harness reads it by prefix
		RecordStrategy(context, "shape_probe_outcomes",
		               "deep:" + std::to_string(shape.deep) + "/wide:" + std::to_string(shape.wide) +
		                   "/exhausted:" + std::to_string(shape.exhausted));
		RecordStrategy(context, "shape_probe_max_levels", std::to_string(shape.max_levels));
		if (shape.deep > 0) {
			RecordStrategy(context, "shape_probe_deep_discovered", std::to_string(shape.max_deep_discovered));
		}
		RecordStrategy(context, "shape_probe_us", std::to_string(micros.count()));
		return shape.Deep();
	}

	//! Whether the per-source kernel would search every group from both ends: what EnableBidirectionalSearches and
	//! TryEnableBidirectional accept, asked before the groups' states exist (the states are built for one kernel).
	//! One input row per group stands for one destination.
	bool AllGroupsFromBothEnds() const {
		return BothEndsAvailable() && PairGroupCount() == gstate.source_group_sources.size();
	}

	//! Source groups with one input row: one destination, a pair
	idx_t PairGroupCount() const {
		idx_t pairs = 0;
		for (auto rows : gstate.source_group_row_counts) {
			pairs += rows == 1;
		}
		return pairs;
	}

	//! Whether a group with one destination would be searched from both ends: the switch, the mode, and the other
	//! direction of the graph at hand with row lookup on both sides
	bool BothEndsAvailable() const {
		if (!gstate.settings.bidirectional_pair || gstate.mode == PathFindingOperatorMode::REACH) {
			return false;
		}
		auto group_count = gstate.source_group_sources.size();
		if (group_count == 0 || gstate.source_group_row_counts.size() != group_count) {
			return false;
		}
		auto &csr_state = *gstate.local_csr_state;
		bool reverse = gstate.search_orientation == PathFindingSearchOrientation::REVERSE;
		SearchGraphSide own {reverse ? csr_state.reverse_partition_csrs : csr_state.partition_csrs,
		                     SearchDeltaCSRs(gstate), SearchSuppressed(gstate)};
		SearchGraphSide opposite;
		if (reverse) {
			opposite = {csr_state.partition_csrs, csr_state.partition_delta_csrs, csr_state.partition_suppressed};
		} else {
			opposite = {csr_state.reverse_partition_csrs, csr_state.reverse_partition_delta_csrs,
			            csr_state.reverse_partition_suppressed};
		}
		return !opposite.csrs.empty() && opposite.HasRowLookup() && own.HasRowLookup();
	}

	//! Groups with one destination are searched from both ends when the other direction of the graph is at hand:
	//! the reverse side of the index (stored, or the forward partitions of an undirected one), or the forward
	//! partitions when the search runs in reverse orientation
	void EnableBidirectionalSearches(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &searches,
	                                 const string &label) const {
		if (!gstate.settings.bidirectional_pair || gstate.mode == PathFindingOperatorMode::REACH) {
			return;
		}
		idx_t enabled = 0;
		if (PreparePairSides()) {
			for (auto &state : searches) {
				enabled += state->TryEnableBidirectional(pair_own_side, pair_opposite_side, pair_scratch_pool);
			}
		}
		RecordStrategy(context, label + "bidirectional_searches", std::to_string(enabled));
	}

	//! The two directions of the graph and the pool of seen bitmaps for the searches from both ends of the query;
	//! false when the other direction is not at hand with row lookup
	bool PreparePairSides() const {
		if (!gstate.settings.bidirectional_pair || gstate.mode == PathFindingOperatorMode::REACH) {
			return false;
		}
		// One copy of each direction and one pool of seen bitmaps for all searches of the query
		if (!pair_opposite_side) {
			if (!pair_own_side) {
				pair_own_side = make_shared_ptr<SearchGraphSide>(
				    SearchGraphSide {SearchPartitionCSRs(), SearchDeltaCSRs(gstate), SearchSuppressed(gstate)});
			}
			pair_opposite_side = make_shared_ptr<SearchGraphSide>(OppositeSide());
			pair_own_side->FillDeltaIndices();
			pair_opposite_side->FillDeltaIndices();
			AttachDirectories();
			pair_scratch_pool = make_shared_ptr<PairSearchScratchPool>(context);
			pair_sides_usable = !pair_opposite_side->csrs.empty() && pair_opposite_side->HasRowLookup() &&
			                    pair_own_side->HasRowLookup();
		}
		return pair_sides_usable;
	}

	//! The directories of the index for the two sides: a search then asks only the partitions that hold edges of a
	//! vertex. A query without an index (partitions built for the query) has none.
	void AttachDirectories() const {
		if (!GetPathFindingPairSearchDirectory(context) || !gstate.index_snapshot) {
			return;
		}
		idx_t attached = 0;
		for (auto side : {pair_own_side.get(), pair_opposite_side.get()}) {
			attached += AttachDirectory(*side);
		}
		RecordStrategy(context, "pair_directory", attached == 2 ? "index" : (attached == 1 ? "one_side" : "none"));
	}

	//! The index's directory for one direction of the graph; false when there is none for these partitions or the
	//! setting is off
	bool AttachDirectory(SearchGraphSide &side) const {
		if (side.directory) {
			return true;
		}
		if (!GetPathFindingPairSearchDirectory(context) || !gstate.index_snapshot) {
			return false;
		}
		auto &snapshot = *gstate.index_snapshot;
		for (auto &directory : {snapshot.directory, snapshot.reverse_directory}) {
			if (directory && directory->BuiltFor(side.csrs)) {
				side.directory = directory;
				return true;
			}
		}
		return false;
	}

	//! Events for the per-source searches: a single search as its own event, several in rounds bounded by the
	//! working-set cap
	void ScheduleSourceSearches(const vector<shared_ptr<SourceGroupedIterativeLengthState>> &searches,
	                            vector<shared_ptr<Event>> &batch_events, const string &label) const {
		if (searches.empty()) {
			return;
		}
		auto threads = std::max<idx_t>(1, gstate.num_threads);
		bool paths = gstate.mode == PathFindingOperatorMode::SHORTEST_PATH;
		auto bytes_per_search = static_cast<double>(GetPathFindingVSize(gstate)) *
		                        static_cast<double>(SourceGroupedIterativeLengthState::BytesPerVertex(paths));
		RecordStrategy(context, label + "source_search_mb",
		               std::to_string(static_cast<idx_t>(bytes_per_search / (1024 * 1024))));
		if (searches.size() == 1) {
			RecordStrategy(context, label + "source_search_rounds", "off");
			searches[0]->concurrent_groups = 1;
			batch_events.push_back(make_shared_ptr<PhasedKernelEvent>(searches[0], *pipeline, op));
			return;
		}
		// Searches in flight per round: as many as fit the working-set cap, at most one per thread
		auto in_flight = gstate.settings.CappedCount(bytes_per_search, std::min<idx_t>(threads, searches.size()));
		// The threads divided over the searches in flight, rounded up so that every core has a task
		auto workers = (threads + in_flight - 1) / in_flight;
		RecordStrategy(context, label + "source_search_rounds", std::to_string(in_flight));
		RecordStrategy(context, label + "source_search_workers", std::to_string(workers));
		for (auto &state : searches) {
			state->concurrent_groups = std::max<idx_t>(1, threads / workers);
		}
		auto queue = make_shared_ptr<SourceSearchQueue>(searches);
		for (idx_t i = 0; i < in_flight; i++) {
			batch_events.push_back(
			    make_shared_ptr<PhasedKernelEvent>(make_shared_ptr<SourceSearchRoundKernel>(queue), *pipeline, op));
		}
	}

	//! Registers the search endpoint of every row of an output chunk with the group state that searches it, so
	//! that group can stop once all of its destinations are found
	template <class GROUP_OF_ROW>
	void RegisterTargets(DataChunk &chunk, InterruptChecker &interrupt, GROUP_OF_ROW group_of_row) const {
		auto &target_column = chunk.data[gstate.search_orientation == PathFindingSearchOrientation::REVERSE ? 0 : 1];
		auto targets = target_column.Values<int64_t>();
		interrupt.Step(chunk.size());
		for (idx_t row = 0; row < chunk.size(); row++) {
			auto target = targets[row];
			auto group = target.IsValid() ? group_of_row(row) : nullptr;
			if (group) {
				group->AddTarget(target.GetValue());
			}
		}
	}

	PathFindingGlobalSinkState &gstate;
	const PhysicalPathFinding &op;
	ClientContext &context;
	//! What the searches from both ends of this query share (EnableBidirectionalSearches)
	mutable shared_ptr<SearchGraphSide> pair_own_side;
	mutable shared_ptr<SearchGraphSide> pair_opposite_side;
	mutable shared_ptr<PairSearchScratchPool> pair_scratch_pool;
	mutable bool pair_sides_usable = false;
};

} // namespace

void ScheduleLocalCSRBuildThenSourceGrouped(PathFindingGlobalSinkState &gstate, Pipeline &pipeline, Event &event,
                                            const PhysicalPathFinding &op, ClientContext &context) {
	ScheduleLocalCSRBuildThen(gstate, pipeline, event, op, context, [&]() {
		return make_shared_ptr<SourceGroupedScheduleEvent>(gstate, pipeline, op, context);
	});
}
} // namespace duckdb
