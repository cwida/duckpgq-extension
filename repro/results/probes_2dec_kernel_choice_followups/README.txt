Probe of 2 Dec 2026: follow-ups of the kernel-choice audit (my-beans-jwcx)
==========================================================================

Branch kernel-choice-followups off pathfindingoperator-forward-port (dd619a45). No tag, no sweep, not matrix results.

Setup
-----
Machine: the desk (m7a.8xlarge, 32 threads, 123 GB), no other session running. Index route, 32 threads, three
repeats and their median, 600 s timeout. A run starts below a one-minute load of 1 or 2; within a run the graphs
follow each other directly, so the load recorded per graph in logs/run.log (not in the repository) is that of the
graph before it. Times are compared within this probe only.

Commits
-------
7031545d  item 1: the distances a source group found are a flat array; the order by source id is the order of the
          waves only
f5d6c193  item 2: an error row or a disagreement fails the harness run; measurement storage/
d81cf5ed  item 3: the pairs trial (settings pairs_trial, pairs_trial_sample, pairs_trial_margin_percent, default
          off), test pairs_trial.test, configuration pairs_trial, measurement trial/

Item 1: why BI19 lost against rc13, and the order of the source groups
---------------------------------------------------------------------
BI19 at SF300 went from 0.93 / 0.79 / 0.45 s on rc13 (three parameter sets) to 1.24 / 1.18 / 0.58 s. Bisected to
the ordering of the source groups by source id (8ae1d622). The order was not the cause: stack samples (gdb, 30
samples) had a thread in the destructor of the group state in 12 samples. A group kept its destinations in a hash
set and the distances it found in a hash map, a node per destination (BI19 at SF300: 2186 groups of 1040
destinations, 4.5 M nodes), allocated by the thread of the group's wave and freed at the end of the query; with the
groups renumbered, the groups of a wave were no longer neighbours in the order of destruction. 7031545d: one array
of (destination, distance) per group, sorted when the wave ends; a lane's destinations are a list only; the groups
keep their numbers and the waves take them in the order by source id.

storage/ (tools/run_results_storage.sh, tools/summary_storage.py, storage/summary.txt): before = dd619a45 (the
main checkout's build), after = 7031545d, one session. The same answers on all 37 points and on the 30 LDBC
parameter sets.
  BI19            SF100 sum of five sets 0.810 s -> 0.456 s (1.78 times faster), SF300 5.456 s -> 2.214 s (2.46
                  times faster); BI20 and IC13 within 5%
  k sources x 200 destinations   from 256 sources 1.07 to 1.38 times faster on SF10, SF100, SF300; below, and on
                  cit-Patents and graph500-24, within 4%
  random pairs, k sources x all   within 6% either way on every graph
  order of the waves   by source id against arrival order on the new build: random pairs 65,536 at SF300 5.55 s
                  against 8.77 s, SF100 1.91 s against 3.00 s, SF10 0.26 s against 0.33 s; k x 200 and sources x all
                  the same in both orders. The order by source id stays for every shape.

Item 2: the harness fails on error rows and on disagreements
------------------------------------------------------------
sweep-pairs, microbench and ldbc-queries wrote an error as a row status and a disagreement as a printed line, both
under exit 0. f5d6c193: exit status 3 when a row's status starts with "error", 4 when a point has different
answers, after every point has run and the result file is written; the rows are listed at the end of the log.
--expected-errors names systems or configurations whose errors are part of the result: those rows are listed and
do not fail the run (run_all.sh: duckpgq_recursive in the native baselines, no_grouped_batches in the graph500-24
scheduling step; the two error sources of the rc14 run besides the flat-variant crash). In microbench the points of
a shape after an error are skipped_after_error instead of timed_out_inferred. run_all.sh runs under set -e: a
failing step stops the sweep at that step.
Checked: a forced error (a setting value that does not parse) -> exit 3, the next point skipped_after_error; the
same rows with the configuration or the system expected -> 0; a disagreement -> 4, also with expected errors;
ok and timeout rows only -> 0.

Item 3 (exploration): the pairs trial
-------------------------------------
Question: can a pairs query choose its kernel from what its own searches cost, instead of the limit of 512 pairs?
The limit is wrong on the dense graphs at every count above it (lanes 88 to 106 times slower than per-source
searches on graph500-24 in measurement A of 1 Dec).

Offline (tools/predict_pairs.py on the forced-kernel medians of A, trial/predict_from_A.txt): estimating the
per-source time of n pairs as S(64) * n / 64 and the lanes as L(256) * ceil(n / 256) picks the faster kernel on all
28 points from 1024 pairs up on the seven graphs, and the slower one at 256 pairs on SF10 and SF100 (1.8 and 1.4
times). Measuring L(256) in full is not affordable (graph500-24: 0.86 s, the whole query per source 0.03 s), so the
wave of the trial runs under a budget.

Prototype (experimental_path_finding_operator_pairs_trial, default false; applies to a lengths query whose groups
are all searched from both ends, more groups than few_sources_limit_pairs and at least sample + 2 x 256):
  1. 64 groups spread over the order of the waves run per source and are timed (results kept);
  2. the next 256 groups run as one wave of lanes whose budget is that time x 256 / 64; the wave checks the budget
     before every explore task and between phases;
  3. within the budget the remaining groups run as lanes; over it the wave is abandoned (lanes that had found their
     destination keep the result) and every unfinished group runs per source.
The deep-graph probe is not run for such a query.

trial/ (tools/run_trial.sh, tools/summary_trial.py, trial/summary.txt): random pairs 1024, 2048, 4096, 16,384 and
65,536 on seven graphs; fixed rule (baseline), trial, per-source kernel at every count. The same answers on all 35
points. The trial chose the faster kernel on all 35.
                    trial against the fixed rule              trial against the faster kernel
  graph500-24       18.9 to 90.7 times faster                 4.9 times slower at 1024 (0.168 s against 0.034 s),
                                                              1.3 times at 65,536 (1.70 s against 1.29 s)
  datagen-8_4-fb    8.3 to 27.4 times faster                  2.8 times slower at 1024, 1.09 times at 65,536
  cit-Patents       2.5 to 6.7 times faster                   3.8 times slower at 1024 (0.065 s against 0.017 s),
                                                              1.6 times at 65,536
  SF10              1.94 times slower at 1024 (0.035 s against 0.018 s), 1.02 times at 65,536
  SF100             1.90 times slower at 1024 (0.158 s against 0.083 s), 1.01 times at 65,536
  SF300             2.79 times slower at 1024 (0.343 s against 0.123 s), 1.04 times at 65,536
  OSM Oberbayern    1.43 times slower at 1024 (0.634 s against 0.444 s), 1.04 times at 65,536 (the fixed rule's
                    probe chooses the per-source kernel here for under half a millisecond)
What the trial costs:
  - where the lanes win (LDBC): the sample itself, 64 per-source searches (SF300 112 to 123 ms, SF100 24 to 35 ms),
    and the first wave running alone instead of beside the others (SF300 109 to 115 ms). A fixed 20 to 220 ms.
  - where the per-source kernel wins: the abandoned wave. It overshoots its budget on the dense graphs (graph500-24:
    budget 11 to 29 ms, the wave ended after 122 to 156 ms; cit-Patents 5 to 10 ms against 38 to 47 ms), because
    preparing the working set (96 B per vertex) is not interrupted. On Oberbayern the wave ends at its budget
    (164 to 253 ms).
  - SF10 is close to the line: budget 12.5 to 18.5 ms, wave 10.3 to 11.7 ms.

Sample of 16 (trial/summary_sample16.txt, pairs_trial_sample = 16): rejected. Sixteen searches occupy half of the
32 threads for about as long as 32 would, so their time x 256 / 16 overestimates the per-source time about
threefold: the trial chose the lanes on cit-Patents at 1024 to 4096 pairs (12 to 13 times slower than per source)
and on Oberbayern at 65,536 pairs (1.63 times slower); the overhead on LDBC fell by 3 to 17% only. The sample has
to fill the threads for whole rounds (64 = two rounds of 32), or the budget has to be computed in thread time.

Second part (my-beans-1r1w): the two changes proposed before switching the trial on
--------------------------------------------------------------------------------
Author, 2 Dec: enable the trial after (a) the budget in thread time and (b) an interruptible preparation of the
working set, which were expected to cut most of its cost. Four rounds, trial configuration only, the fixed rule
and the per-source kernel from the first run unless stated (summary_trial.py <dir> <tag>).

(b) kept. The trial wave prepares its slice in pieces of 64K vertices and checks the deadline between them.
    Abandoned wave on graph500-24: 122 to 156 ms before, 43 to 67 ms now (budget 16 to 20 ms; the rest is the
    allocation and release of the 1.7 GB working set); trial at 1024 pairs 0.108 s against 0.168 s. cit-Patents
    1024 pairs 0.062 to 0.074 s against 0.065 s: no gain (the preparation is not what overshoots there).

(a) rejected, in two forms.
    thread64 / thread32: budget = thread time of the sample's searches x 256 / sample / threads, the wave still
      judged by its wall time. The trial abandoned the lanes on SF100 at all five counts with a sample of 64 (65,536
      pairs: 10.5 s against 1.94 s for the fixed rule, 5.4 times slower) and at four with 32, on SF10 at 1024 to
      16,384 pairs, on SF300 at 65,536 pairs with a sample of 32 (44.5 s against 5.4 s). The wall time of two full
      rounds had been 2 to 4 times the thread-time figure and that slack was what let the lanes pass.
    busy64 / busy32: the wave charged its thread time as well (time inside its tasks and serial steps). Wrong on
      SF10 at 2048 and 4096 pairs (sample 64) and on SF100 at 1024 pairs (sample 32). A wave alone on 32 threads
      spends about five times the thread time of a wave among 32 (SF10: 140 to 184 ms against 32 ms per wave at
      65,536 pairs), so one trial wave does not show what the lanes cost at scale in thread time.
    Kept instead: wall time on both sides, each with the whole machine, and the sample rounded up to full rounds of
    one search per thread (64 on 32 threads). The wave's thread time is recorded in the strategy.

wall64 / wall32 (the kept form): a sample of 64 chose the faster kernel on all 35 points again; a sample of 32 (one
    round, whose wall time is its slowest search) chose the lanes on cit-Patents at 1024 to 4096 pairs (13 to 14
    times slower than per source). The sample stays at two rounds.

final (fixed rule and trial in one session; the machine ran 12 to 18% slower than in the first run for both):
                    trial against the fixed rule, 1024 / 2048 / 4096 / 16,384 / 65,536 pairs
  SF10              2.06 / 1.56 / 1.29 / 1.15 / 1.06 times slower   (0.037 s against 0.018 s at 1024)
  SF100             1.82 / 1.75 / 1.61 / 1.13 / 1.03 times slower   (0.166 s against 0.091 s at 1024)
  SF300             2.62 / 1.64 / 1.32 / 1.10 / 1.05 times slower   (0.361 s against 0.138 s at 1024)
  cit-Patents       3.50 / 5.08 / 6.97 / 5.58 / 2.50 times faster
  OSM Oberbayern    1.39 / 1.28 / 1.08 times slower, level at 16,384, 1.04 times slower at 65,536
  graph500-24 (wall64 against the first run's fixed rule): 29 / 45 / 67 / 84 / 87 times faster
  datagen-8_4-fb (the same): 8 / 13 / 18 / 25 / 27 times faster
  The same answers on every point of every round.
Outcome: the cost on LDBC is what it was (the 64 searches of the sample and the first wave alone: 20 to 220 ms).
The condition for switching the trial on was that the two changes remove most of that cost; they do not, so the
default stays false and the decision returns to the author.

Third part (3 Dec): lanes searched from both ends
-------------------------------------------------
Question (author, 3 Dec): are the trial and the limits fitted to the seven graphs, where the design should remove
the reason for choosing? Hypothesis: the per-source kernel wins on the dense graphs because it searches a pair from
both ends and a lane does not; lanes from both ends would bring the two kernels within a small factor.

The kernel in the tree that does this (BidirectionalIterativeLengthState, legacy global-CSR route, 6 x 32 B per
vertex per batch) on datagen-8_4-fb: about 63 ms more per wave of 256 pairs against 229 ms for the lanes of the same
route and 7 ms for 256 per-source searches. Its phase log: every step sweeps every partition and passes over every
vertex (explore 52% of the thread time, check 24%, clears 20%), and a wave runs five steps with frontiers of 256,
41,063, 38,778, 2,729,634 (72% of the vertices) and 10,357 vertices.

Prototype (experimental_path_finding_operator_both_ends_lanes, default false; test both_ends_lanes.test;
configuration both_ends_lanes): a wave of 256 pairs is two ordinary lane waves (BothEndsSideState: the sparse and
dense levels and the sparse check of the lane kernel unchanged), one from the sources over the forward side, one
from the destinations over the other side; a level at a time on the side with the smaller frontier; after a level
the vertices it newly reached are compared with what the other side has seen, a lane that meets is answered with
the number of levels run, a lane that reached nothing new has no path. Two working sets (192 B per vertex) per
running wave, as many waves side by side as fit the working-set cap, the sets reused from wave to wave.

trial/summary_bothends.txt (tools/summary_configs.py; random pairs 1024 to 65,536; fixed rule and per-source kernel
in the same session except the fixed rule on the two dense graphs). The same answers on all 35 points.
                    against the lanes of the fixed rule     against the per-source kernel      peak RSS at 65,536
  SF10              1.02 to 1.28 times slower               1.2 to 6.3 times faster            624 MiB (625)
  SF100             1.31 to 1.77 times slower               1.8 to 4.4 times faster            4,970 MiB (3,161)
  SF300             1.40 to 2.21 times slower               3.2 to 6.1 times faster            10,613 MiB (6,038)
  cit-Patents       1.78 to 1.87 times slower               6.2 to 28.8 times slower           22,941 MiB (11,860)
  datagen-8_4-fb    1.06 to 2.08 times faster               14.8 to 24.9 times slower          36,684 MiB (22,681)
  graph500-24       1.03 to 1.85 times faster               55 to 97 times slower              43,544 MiB (39,510)
  OSM Oberbayern    1.50 to 3.86 times slower (the fixed rule runs per source there)           4,903 MiB (312)
  (in brackets: the fixed rule's peak)

The hypothesis is wrong. From both ends the lanes gain at most a factor of two on the dense graphs and stay 15 to
97 times behind the per-source kernel; elsewhere they lose 1.3 to 2.2 times against one-directional lanes and take
up to twice the memory. The difference between the kernels is not the direction. A lane wave is level-synchronous
for all its lanes: it runs every level in full, including the one that reaches most of the graph (on datagen-8_4-fb
2.7 M vertices), so a wave costs a pass over the graph however near the pairs are. A per-source search from both
ends stops inside a level, at the first vertex the two sides share, and costs what that one pair touches (graph500-24:
0.19 thread-seconds for 256 pairs against 10 for a both-ends wave). The two kernels follow different cost laws,
wave count x graph size against pair count x search size, and which is smaller depends on the graph and the count.
A choice between them is therefore part of the design; what can be asked of it is that it rest on those two
quantities and not on thresholds read from these seven graphs.

Fourth part (3 Dec): the pairs cost rule, and graphs nothing was set on
----------------------------------------------------------------------
From the third part: per source costs pairs x what a search reads, the lanes cost waves x the graph. The rule
(experimental_path_finding_operator_pairs_cost_rule, default false; settings pairs_cost_sample 32 and
pairs_cost_ratio_percent 100; test pairs_cost_rule.test; configuration pairs_cost_rule) for a pairs query above the
pairs limit: a sample of 32 groups spread over the sources runs per source, results kept; every search counts what
it read (edges relaxed, row lookups, rows tested by a sweep: BidirectionalPairSearch::Work) and its levels. For one
wave's worth of pairs,
    per source = 256 x mean work            lanes = (edges + vertices) x min(mean levels, 256) x ratio
and the remaining groups run on the cheaper kernel. No wave is run to decide, no clock is read. The ratio was set
to 1 before any measurement and has not been changed.

R = per source / lanes at ratio 1 (the rule runs the lanes when R > 1), and T = measured time per source / lanes.

The seven graphs of the earlier parts (trial/summary_cost_known.txt, tools/cost_quantities.py): 13 points.
  per source faster (T 0.01 to 0.44)   R 0.0008 to 0.0028 on graph500-24, datagen-8_4-fb, cit-Patents; 0.64 to
                                       0.68 on OSM Oberbayern (275 levels per search)
  lanes faster (T 2.0 to 8.8)          R 3.5 to 6.2 on SF10, SF100, SF300
  The rule chose the faster kernel on all 13.

Graphs no limit, probe or constant was set on (heldout/summary.txt, tools/run_heldout.sh: index created, then the
fixed rule, the per-source kernel and the lanes at every count, and the rule; 1024, 4096, 16,384, 65,536 pairs).
                    R                 rule         per source against the lanes      rule against the faster kernel
  wiki-Talk         0.007 to 0.013    per source   6.7 to 16.7 times faster          1.06 to 1.28 times slower
  kgs               0.002 to 0.003    per source   12.8 to 16.1 times faster         1.09 to 1.14 times slower
  dota-league       0.002             per source   4.9 to 6.7 times faster           level to 1.12 times slower
  datagen-7_7-zf    0.029 to 0.036    per source   8.4 to 12.4 times faster          1.04 to 1.13 times slower
  graph500-22       0.002 to 0.003    per source   23 to 39 times faster             1.04 to 1.19 times slower
  LDBC SF30         3.7 to 4.8        lanes        2.2 to 5.1 times slower           1.02 to 1.41 times slower
  The rule chose the faster kernel on all 23 points; the same answers in every configuration. The fixed rule (lanes
  above 512 pairs) is wrong on the 19 points of the five Graphalytics graphs. Between the largest R where per source
  is faster (0.68, Oberbayern) and the smallest where the lanes are (3.5, SF300) lies a factor of five, with the
  ratio of 1 inside it.

What the rule costs: the sample runs per source also where the lanes win. LDBC, rule against the lanes: SF30 1.41
times slower at 1024 pairs (0.048 s against 0.034 s) and 1.02 at 65,536; SF100 1.35 at 2048 and 1.06 at 65,536;
SF300 1.63 at 2048 (0.347 s against 0.213 s) and 1.09 at 65,536. Where per source wins it costs the staging: 4 to
28% (wiki-Talk at 1024 pairs: 0.017 s against 0.016 s).

Limits seen:
  - Lanes are faster for pairs on LDBC only: 4 of 13 graphs. There a search reads 0.4 to 11 M edges, a sizeable part
    of the graph, over 8 to 10 levels, and half the random pairs have no path; whether the pairs without a path
    carry that cost has not been separated.
  - The shape test is all or nothing. dota-league at 65,536 pairs has 61,170 sources, some with two destinations:
    not the pairs shape, so the lengths limit of 8 sends it to the lanes (2.15 s) where per source takes 0.31 s.
    The cost law holds for a few destinations per source as well; the rule does not reach them.
  - R on Oberbayern is 0.64 to 0.68 with a measured T of 0.44: the level factor (mean levels of a search, at most
    256) is the crudest part of the lanes' side.
  - Not measured: other thread counts (the rule reads counts, so the choice does not change; the times do), the
    build route, updates in the delta.

Fifth part (3 Dec): the cost rule as the default, and when it applies
--------------------------------------------------------------------
Author, 3 Dec: the rule becomes the default for pairs; when and how it applies has to be firm.

Changes
  - experimental_path_finding_operator_pairs_cost_rule defaults to true (configuration no_pairs_cost_rule is the
    fixed rule before it).
  - The shape is decided per source group, not per query. A lengths query with both kinds of group is split
    (ScheduleByGroupShape, strategy source_group_kernel=by_group_shape, pair_groups, other_groups and a kernel for
    each): the groups with one destination follow the pairs rules (per source up to few_sources_limit_pairs, the
    cost rule above when there are at least sample + 256 of them, otherwise the lanes unless the probe finds a deep
    graph), the groups with several destinations the rule they had (per source up to few_sources_limit_lengths,
    the lanes above unless the probe finds a deep graph). Before, one group with two destinations made the whole
    query a "lengths" query.
  - An explicit few_sources_limit still fixes the kernel for every group; the rule does not run then. Reach and
    path queries, and graphs without the other direction at hand, are as before.
  - The sample's mean is over all sampled pairs; a pair that needs no search counts as no work; the strategy
    reports how many of the sample searched (pairs_cost_sample_searched).
  - Tests: pairs_cost_rule.test (the default, both choices, three mixed queries), few_sources_limit_by_shape.test
    (513 pairs with and without the rule); both_ends_lanes.test and pairs_trial.test switch the rule off.

The default on 13 graphs (trial/summary_default.txt, tools/summary_default.py; random pairs 1024, 4096, 16,384,
65,536; per-source and lane times from the earlier runs): 50 points, the pairs on the faster kernel on all 50, the
same answers.
  per source chosen (9 graphs)   level to 1.26 times slower than the per-source kernel at every count; against the
                                 fixed rule before it up to 97 times faster (graph500-24, 65,536 pairs: 1.58 s
                                 against 153.7 s; datagen-8_4-fb 1.94 s against 52.4 s)
  lanes chosen (SF10, SF30, SF100, SF300)   against the lanes without the sample: 1.22 to 2.06 times slower at 1024
                                 pairs (SF300: 0.282 s against 0.137 s), 1.11 to 1.21 at 4096, level from 16,384
  dota-league, 65,536 pairs (56,804 pairs and 4,366 groups with several destinations): 0.52 s, before 2.12 s; the
                                 per-source kernel for every group takes 0.30 s. The 4,366 groups run 18 waves by
                                 the lengths limit of 8, a fixed limit of the kind the pairs no longer have.
IC13, BI19, BI20 at SF100 and SF300 (default/summary_ldbc.txt against storage/ of 2 Dec): within 6%, the same
answers on 30 parameter sets. Suite: 8765 assertions in 125 test cases.

Sample size (trial/summary_sample_size.txt, 13 graphs at 1024 and 16,384 pairs):
  8    wrong on SF100 at 1024 pairs: the eight searches were cheap ones, R 0.07 where 16 and 32 give 2.2, the query
       ran per source in 0.232 s against 0.109 s. The work of a search on LDBC varies widely from pair to pair.
  16   the choices of 32 on all 26 points; SF300 at 1024 pairs 0.216 s against 0.282 s, elsewhere within noise.
  32   kept: the saving of 16 is 0.07 s on one point, and half the sample is half the margin against what 8 showed.
R is the same in every repeat of a point: the sample is taken at fixed positions of the source order.

Sixth part (3 Dec): the next sweep
---------------------------------
Author, 3 Dec: another sweep is needed; the other systems are not run again on the graphs their numbers exist for;
the four graphs of this investigation that are not variants of graphs in the matrix are added.

repro/run_all.sh
  - REUSE_BASELINES=1 covers the pair sweeps as well: LDBC, cit-Patents, graph500-24, datagen-8_4-fb and the road
    network run DuckPGQ only (steps *_duckpgq), the baseline-only steps are skipped. 115 steps with reuse (rc14: 95),
    19 of them DuckPGQ-only reruns.
  - subset validation: wiki-Talk, kgs, dota-league, datagen-7_7-zf (VALIDATION_DATASETS in common.sh, prepared by
    prepare.sh), every system: fixed costs, the sweep, the 32-client pass, the kernel of the pairs.
  - microbench_pairs_rule_* on every graph with pairs: the default (the cost rule), no_pairs_cost_rule (the fixed
    rule before it), single_source_kernel.
  - sweep-pairs-table and ldbc-queries-table fail (exit status 4) when the systems of a point of the merged files
    disagree: with reused baselines the rows of a point come from different runs.

Dry run of the validation steps for wiki-Talk on the desk (tools/dry_run_validation.sh; every system, one repeat,
60 s timeout; dryrun/, the two failed attempts in dryrun/first and dryrun/second). Not a measurement.
  attempt 1  sweep_pairs failed: Memgraph's first sources x all query timed out, and closing its session raised
             BufferError in the driver; FalkorDB and Neo4j did not run.
  attempt 2  with the close guarded by try/except: the close did not return (16 minutes at one core, Memgraph idle).
  cause      the cancelled query's thread still held the session when the main thread closed it.
  fix        run_with_timeout records the thread when it outlives the minute after the cancel; close_bolt waits for
             it (up to 300 s) and leaves the connection alone when it still runs; a failing close is reported and
             does not end the run.
  attempt 3  every step passed: sweep 1298 s (seven systems, 11 points agree), 32-client pass 814 s, kernel of the
             pairs 24 s; fixed costs 342 s (attempts 1 and 2).
  Seen in it (one repeat, 60 s timeout): on random pairs Neo4j is level with the index route at 65,536 pairs (630 ms
  against 666 ms) and 2 to 6 times behind below; Kuzu, Memgraph, FalkorDB and Neo4j GDS exceed 60 s from 1024 pairs.
  A per-source search sets up two bitmaps over all 2.4 M vertices for about a thousand edges read; not measured how
  much of the 666 ms that is.

Seventh part (3 Dec): what a per-source search costs to set up, and other thread counts
-----------------------------------------------------------------------------------------
With the cost rule the per-source kernel runs the pairs on 9 of the 13 graphs, so its cost per search matters where
it did not. Profile of 65,536 random pairs on wiki-Talk (2.4 M vertices, about a thousand edges read per search;
perf, user call chains): the search itself (RelaxRow, ExpandVertex) 22% of the CPU time; zeroing the two seen
bitmaps of every search 24%; copying the lists of partitions per search and per group 21%; allocator and locks
about 12%; a third of the query's time in the kernel for fresh pages.

Changes
  - The seen bitmaps come from a pool of the query (PairSearchScratchPool): a search takes a pair, lists the
    vertices whose bit it sets, clears those bits when it ends (the whole bitmap when it set more than an eighth of
    the words) and hands the pair back.
  - The two graph sides of a search (partitions with the snapshot's overlay) are one object per query, shared by
    its searches, and the three lists a group state holds are references into the same object: no list of
    reference-counted partitions is copied per search or per group.
  wiki-Talk, 65,536 pairs: 0.67 s -> 0.36 s (bitmaps and the search's sides) -> 0.30 s (the groups' lists); the
  search itself is then 60% of the CPU time.

trial/summary_setup.txt (tools/compare_tags.py; the default at 32 threads on 13 graphs, 50 points, against the run
of the fifth part; the same answers on all 50):
  cit-Patents                               1.7 to 3.0 times faster (65,536 pairs: 0.66 s -> 0.27 s)
  wiki-Talk, graph500-22, graph500-24       1.3 to 2.0 times faster from 4096 pairs (graph500-24, 65,536 pairs:
                                            1.58 s -> 0.81 s; rc14 sweep 158.5 s); graph500-24 at 1024 pairs 0.036 s
                                            -> 0.040 s
  kgs, dota-league, datagen-7_7-zf          1.2 to 1.6 times faster
  datagen-8_4-fb                            1.04 to 1.23 times faster (about 20,000 edges read per search)
  SF10, SF30, SF100, SF300 (lanes)          level
  OSM Oberbayern                            level at 65,536 pairs, 2 to 7% slower below (a search reaches a large
                                            part of the graph; the list of bits to clear costs more than it saves)
IC13, BI19, BI20 at SF100 and SF300 (default/summary_ldbc_setup.txt): within 3% of 2 Dec, the same answers on 30
parameter sets. Suite: 8765 assertions in 125 test cases.

Thread counts (trial/summary_threads.txt, tools/run_threads.sh, summary_threads.py): 4, 8 and 16 threads; the
default, the fixed rule before it and the per-source kernel at every count; 1024 and 16,384 random pairs on SF100,
SF300, graph500-22, wiki-Talk, cit-Patents. 30 points, the same answers; the default ran the pairs on the faster
kernel on all 30, with the choices of 32 threads.
  where per source wins   default level to 1.12 times slower than the per-source kernel; against the fixed rule up to
                          109 times faster (graph500-22, 16,384 pairs, 4 threads: 0.34 s against 37.5 s)
  where the lanes win     default against the lanes alone at 1024 pairs: SF100 1.05 / 1.21 / 1.35 times slower at
                          4 / 8 / 16 threads, SF300 1.45 / 1.38 / 1.75; at 16,384 pairs 1.00 to 1.06. The lanes
                          gain from threads, the 32 sampled searches do not.

Eighth part (3 to 4 Dec): the other three validation graphs with every system
-----------------------------------------------------------------------------
tools/dry_run_validation.sh kgs dota-league datagen-7_7-zf (one repeat, 60 s timeout, the desk; dryrun/). Not a
measurement. Every step of every graph passed in the end; 11 points per graph agree across the systems.
                    fixed costs   sweep      32-client pass   kernel of the pairs
  kgs               2304 s        1996 s     954 s            24 s
  dota-league       6103 s        4061 s     940 s            15 s
  datagen-7_7-zf    4832 s        1671 s     1088 s           176 s     (sweep: second attempt)
Loads (fixed costs): FalkorDB 1623 s (kgs), 4476 s (dota-league), 3330 s (datagen-7_7-zf), about 21,000 edges per
second; Neo4j 525 s, 1238 s, 1040 s; Memgraph 137 s, 310 s, 389 s; Kuzu 5 s, 23 s, 13 s.

Harness changes it led to
  - FalkorDB and Neo4j keep a graph the server already holds when its vertices and edges are those of the export and
    nothing else; fixed-costs still loads afresh (fresh_load). Every step used to delete and load again: three
    loads per graph for FalkorDB, and Neo4j's twice per step (neo4j, neo4j_gds). In the datagen-7_7-zf sweep the
    three were ready in 4 to 9 s. A graph that load_ldbc extended has other counts and is loaded again.
  - close_bolt runs every close on its own thread with 30 s to return. Third form of the Memgraph problem of the
    sixth part (datagen-7_7-zf): the cancelled query had ended, and session.close() then blocked on the socket
    for half an hour. A close that does not return is abandoned with the process.

Seen in the dry run (one repeat, 60 s timeout): Neo4j is the one other system near the index route on random pairs.
kgs 3.6 to 15 times behind; dota-league 1.7 times behind at 65,536 pairs (the query split by group shape) and 4 to 7
times below; datagen-7_7-zf ahead: 0.94 s against 1.1 s at 16,384 pairs, 3.0 s against 4.3 s at 65,536. On that
graph (13 M vertices, many partitions) a per-source search looks every vertex it expands up in every partition;
not measured how much of its time that is.

Ninth part (4 Dec): the whole step list, dry
---------------------------------------------
tools/dry_run_full.sh: REUSE_BASELINES=1, SCALE_FACTORS=10, one repeat, 60 s timeout, on the desk; the 20 steps of
the validation graphs (passed in the eighth part) skipped by their markers. Not a measurement. dryrun/full/.
All 56 remaining steps ran and none failed; no step reported error rows or disagreements; 2 h 40 min, of which the
update workloads of the other systems 66 min (FalkorDB 1913 s and 271 s, Memgraph 97 s and 996 s) and the CSR
ablation on graph500-24 40 min. The update steps run the cost rule on an index with a delta.

What it showed
  - The ablations of the lane kernel no longer ran on the lanes. graph500-24, 2048 random pairs: every explore
    variant 0.054 to 0.056 s and every scheduling variant 0.051 to 0.055 s (rc14: partitioned 6.14 s, flat 12.1 to
    28.7 s), because the pairs run per source by the cost rule; their sources x all rows still separate the
    variants (4.4 s against 5.2 to 24.8 s at 256 sources). On LDBC the variants run on the lanes with the rule's
    sample in each. run_all.sh: the nine steps that ablate the lane kernel (explore variants and scaling,
    scheduling, memory, partitions) pass --set pairs_cost_rule=false (LANE_ABLATION), the kernel choice they had
    up to rc14. Checked at SF10: the scheduling variants run on lane_waves with it. The mechanism step
    (microbench_sf*), the crossover and the kernel of the pairs stay on the default.
  - The merged tables (tools/check_merged_tables.sh: the rc14 archive with this run's DuckPGQ rows after it,
    dryrun/full/tables/): the pair sweeps of SF10, cit-Patents, graph500-24, datagen-8_4-fb and OSM Oberbayern pass;
    ldbc-queries-table for SF10 exits with status 4, 8 parameter sets with different answers. Not a wrong answer:
    the archive's rc14 rows are from the sweep machine and this run's from the desk, and the two machines generated
    their own LDBC data and parameter sets (IC13 set 1: persons 21990232555526 and 26388279074060 there,
    10995116277761 and 1879 here). The printer now says so when the rows of a point carry different parameters. On
    the sweep machine the reused rows and the new ones share the data; the check runs there when the tables are
    built.

Tenth part (8 Dec): the directory of partitions by vertex, part of the index
---------------------------------------------------------------------------
Author, 8 Dec: keep the pin of the lane ablations; look into datagen-7_7-zf (where Neo4j was ahead on random pairs
from 16,384 on in the dry run); then merge. The next sweep is a full one, every system on every graph, on the sweep
machine of rc14.

Profile of 16,384 random pairs on datagen-7_7-zf (13.2 M vertices, 65.6 M edges, 201 partitions): ExpandVertex 69% of
the CPU time, RelaxRow (the edges) 26%. The partitions are destination ranges of 65,536 vertices; a search that
expands a vertex asks every partition for the vertex's row, 201 lookups for about five edges.

VertexPartitionDirectory: for every vertex the partitions that hold edges of it, per direction; two bytes per
(vertex, partition) with a row and four per vertex; built in one pass over the partitions' row lists, in parallel
over vertex ranges. A search from both ends asks the listed partitions, then the partitions that have a delta.
  first form   built by the pairs cost rule when the per-source kernel was chosen and the remaining searches would
               read more than the rows of both directions, kept with the epoch (trial/summary_directory_trigger.txt)
  kept form    (author: part of building the index) built with every epoch: CREATE INDEX, a fold, the load of a
               stored index. In memory, accounted in the buffer pool and in the index's reported bytes; the stored
               format is unchanged. No trigger. Setting pair_search_directory (true; false asks every partition).
               Tests: pair_search_directory.test (with and without, small queries, paths, delta edges and deletions,
               a fold); csr_index_memory.test and csr_index_memory_limit.test with bounds 4 MB and 2 MiB higher.

trial/summary_directory_index.txt (the default on 13 graphs, 50 points, against the build before it; same answers):
  datagen-7_7-zf    1.67 / 2.10 / 2.34 / 2.37 times faster at 1024 / 4096 / 16,384 / 65,536 pairs (4.42 s -> 1.87 s;
                    Neo4j in the dry run 0.94 s at 16,384 and 3.0 s at 65,536, one repeat)
  OSM Oberbayern    2.05 / 2.02 / 1.98 / 2.00 times faster (35.4 s -> 17.7 s): eight partitions, but a search expands
                    a hundred thousand vertices of one or two edges
  cit-Patents, wiki-Talk   1.33 times faster at 1024 pairs, 1.1 to 1.2 at 4096 and 16,384, level at 65,536
  datagen-8_4-fb    1.08 to 1.18 times faster;  graph500-24  1.09 to 1.11
  kgs, graph500-22, dota-league, SF10, SF30, SF100   within 7% (kgs 1.11 times faster at 1024 pairs)
  SF300             1.04 to 1.06 times faster
What it costs (fixed-costs on the desk, one repeat; before = the same graph without it):
                    index build        in memory                  bytes per edge
  datagen-7_7-zf    10.05 -> 10.25 s   1,444 -> 1,666 MB (+15%)   22.0 -> 25.4
  graph500-24       60.3 -> 63.3 s     9,256 -> 9,950 MB (+7.5%)  17.8 -> 19.1
  cit-Patents       1.79 -> 1.82 s     429 -> 508 MB (+18%)       26.0 -> 30.8
  OSM Oberbayern    0.08 -> 0.11 s     21.8 -> 28.2 MB (+30%)     27.0 -> 35.0
  SF300             (3.8 s on the sweep machine) 5.5 s            793 -> 827 MB (+4.3%)   14.25 -> 14.86
A process that loads a stored index builds the directory in the load (not measured apart from the build).
Suite: 8798 assertions in 126 test cases.

Eleventh part (8 Dec): LadybugDB in the sweep
---------------------------------------------
Author, 8 Dec: add LadybugDB to the sweep; and: is there not a newer version? There is. The fork publishes as
`ladybug` since the releases after 0.15.3 (`real-ladybug`, 1 Apr 2026): 0.23.1 on 29 Nov 2026, Python 3.11 and later,
the same Python API. The harness takes `ladybug` first and `real_ladybug` otherwise, and keeps the stores per version.
repro/run_all.sh: subset ladybug, 37 steps at the three scale factors (29 at SF10): fixed costs, the sweep, the
32-client pass, the LDBC queries and the update workloads, wherever Kuzu is measured; run under the Python 3.11
virtualenv of setup.sh (requirements-ladybug.txt). The full matrix has 158 steps.

Dry run (tools/dry_run_ladybug.sh; SF10, one repeat, 60 s timeout, the desk; dryrun/ladybug/, summary.txt): all 29
steps passed, no error rows, every point agrees. Not a measurement. Seen in it, against Kuzu 0.11.3 (the desk dry
runs for the validation graphs, the rc14 sweep for SF10):
  random pairs      faster than Kuzu on the validation graphs: kgs 2.6 and 3.4 times at 128 and 1024 pairs,
                    dota-league 2.2 and 2.5 times, wiki-Talk 72 times at 128 pairs (0.16 s against 11.3 s) and 1.5 s
                    at 1024 where Kuzu exceeds 60 s; a single pair 6 to 15 ms on every graph (Kuzu 35 ms to 2.3 s);
                    SF10 1.1 times slower
  sources x all     1.7 to 2.9 times slower than Kuzu on SF10, wiki-Talk, kgs, dota-league; level on cit-Patents
                    and OSM Oberbayern
  against the index route   2 to 5 times slower on a single pair; 87 times at 1024 pairs on wiki-Talk, about 900 on
                    dota-league; over 60 s from 16,384 pairs on every graph but wiki-Talk
The probe of 0.15.3 in November had it 1.5 to 2.6 times slower than Kuzu on every point with more than one search.

Twelfth part (8 Dec): where the rule starts, and a sample that stops
--------------------------------------------------------------------
Author, 8 Dec: "more than 512 pairs" still feels like a brittle rule. The 512 was read off LDBC measurements and
kept the cost rule off below it. What the rule needs is its sample (32) and one full batch of lanes (256): 288
source groups. Below that the lanes cannot fill a batch and there is nothing to choose.

Measured first (tools/run_low_counts.sh; random pairs at 320, 384, 448 and 512 on the 13 graphs, index route, 32
threads, three repeats, medians; trial/low_ref_*, low_rule_*, summary_low_counts.txt): the rule started at 288 groups
as it stood. Same answers on all 52 points.
  default before (per source up to 512)   up to 5.12 times slower than the faster kernel (SF300 at 512 pairs: 0.538 s
                    per source, 0.105 s on the lanes; 3.3 to 4.7 times at 320 to 448; SF100 1.3 to 1.8 times)
  rule from 288     at worst 2.46 times slower (SF300): it chooses the lanes there, but its sample of 32 searches ran
                    to its end first and read 294 M edges, five times the graph

The sample that stops (PairSampleCounts): the two sums the rule compares only grow, so the sampled searches report
to shared counts after every level and the rule is evaluated on the running sums. Once it says lanes the sample
stops: searches still running are abandoned, their groups become lanes again (ReturnToLaneMode) and run with the
rest. Strategy string: pairs_cost_sample_stopped=<groups handed back>. A sample that runs to its end decides as
before. At SF300 the sample reads 93 M edges instead of 294 M and 13 of its 32 searches are abandoned.

trial/low_stop_*, summary_low_counts_early_stop.txt (320 to 512 pairs, rule from 288, sample that stops):
  LDBC              lanes chosen at all 16 points. SF300 1.26 to 1.34 times slower than the lanes alone (0.132 to
                    0.142 s against 0.105 s; the default before 3.3 to 5.1 times slower), SF100 1.14 to 1.23, SF30
                    1.12 to 1.16, SF10 1.06 to 1.38 (18 ms against 13 to 17 ms)
  the other nine    per source chosen at every point, within 1.33 times of the per-source kernel alone, all
                    differences 1 to 2 ms on 5 to 11 ms; datagen, graph500-24 and Oberbayern within 12%
  slower kernel     chosen at 4 of 48 points: SF10 at 320, 384 and 448 pairs (per source is 2 to 3 ms faster there)
                    and SF30 at 320 (a tie at 31 ms). Worst case over all points 1.38 times (default before: 5.12)
trial/stop_*, summary_early_stop.txt (1024 to 65,536 pairs, 13 graphs, against the build before it; same answers
on all 52 points):
  LDBC at 1024      SF300 0.267 s -> 0.157 s (1.70 times faster; the lanes alone 0.137 s, so the rule costs 1.15
                    times where it cost 2.06), SF100 1.14, SF30 1.27, SF10 1.22 times faster
  LDBC at 4096      1.09 to 1.24 times faster; level (4%) from 16,384 pairs
  the other nine    within 5% (cit-Patents and wiki-Talk 1 ms slower on 9 ms at 1024 pairs)

Kept: with the cost rule on, pairs run per source while there are fewer than sample + 256 of them (287 at the
defaults, PairsLimit()), and the rule decides from 288 on, in whole-pair queries and for the pairs of a query
split by group. _few_sources_limit_pairs (512) applies only with the rule off. Tests: pairs_cost_rule.test
(pairs_cost_sample_stopped in both directions, 287 pairs per source), few_sources_limit_by_shape.test (287 / 288
with the rule, 512 / 513 without), pair_search_directory.test. Suite: 8802 assertions in 126 test cases.
Not covered by this part: sources with several destinations (limit of 8 and the probe, as before).

Thirteenth part (8 Dec): sources with several destinations
----------------------------------------------------------
Author, 8 Dec: the requirement of one destination per source does not sit well; a rule may be worth it for sources
with several destinations too. Until now: per source up to 8 sources, the lanes above unless the probe finds a deep
graph. Measured: k sources x 200 destinations, k = 2 to 256 (1024 for the lanes), 13 graphs, index route, 32
threads, three repeats, medians (tools/run_lengths.sh; lengths/len_ref_*: the default, the per-source kernel alone,
the lanes alone). Same answers on every point.

Tried and rejected: the cost rule for these groups (lengths_cost_rule; the code is tools/lengths_cost_rule.patch
against eb71d78c, its test tools/lengths_cost_rule.test.txt; not in the tree). Searches from the source count what
they read and their levels; a sample runs per source, and the lanes are chosen when min(groups, 256) x work per
search exceeds (edges + vertices) x levels; the sample stops once its counts say so; searches that run per source
afterwards keep reporting, and the unfinished ones move to the lanes when the counts turn. Three versions:
  sample of 1       (lengths/len1_rule_*, SF10 to SF100) half the sources of LDBC sit in small components: a search
                    that reads 249 edges sent 199 groups to the per-source kernel; with the comparison continued over
                    the later searches, a round of 32 was in flight when it turned (SF30, 1024 sources: 0.083 s
                    against 0.055 s on the lanes)
  sample of a quarter of the groups, 2 to 8, stop checked every 4096 rows  (lengths/len_rule_*, summary_lengths.txt)
                    the slower kernel at 19 of 91 points; at worst 3.79 times slower than the faster kernel
                    (cit-Patents: no pair is reachable, a search reads 400 edges and costs the setup of its arrays over
                    3.8 M vertices, which the count does not see); where it chose the lanes, 1.1 to 1.8 times slower
                    than the lanes alone (LDBC 1.15 to 1.48 at SF300, datagen-7_7-zf 1.35 to 1.83, Oberbayern 1.1 to 2.7)
Why: a search from its source reads most of what the source reaches. It costs a large part of a batch of lanes
(half of one on datagen-8_4-fb, as much as one on wiki-Talk), so a sample is dear where the lanes win, and they win
almost everywhere:

  lanes alone against the faster kernel, 91 points: more than 1.2 times slower at 5 (SF10 at 2 and 4 sources, 3 and
  2 ms; SF30 at 2 sources, 4 ms; SF100 at 2 sources, 4 ms; cit-Patents at 4 sources, 21 ms: 1.81 times, the worst)
  the default before, same points: at worst 4.33 times slower (datagen-7_7-zf at 8 sources, 1.34 s against 0.31 s);
  at 8 sources 3.2 to 3.7 times on graph500-22, datagen-8_4-fb, graph500-24 and wiki-Talk, 2.1 on kgs and dota-league,
  1.8 on SF300

Kept: _few_sources_limit_lengths is 1 (was 8): two or more sources that are searched from their source run on the
lanes, unless the probe finds a deep graph. No sample. lengths/lim_ref_*, summary_limit.txt (the new default, 13
graphs, 2 to 1024 sources x 200 destinations, same answers):
  the lanes at every count on 12 graphs, within 8% of the lanes alone on the large graphs; worst case against the
  faster kernel 1.81 times (before: 4.32); datagen-7_7-zf at 8 sources 1.34 s -> 0.31 s, graph500-24 1.98 s -> 0.56 s,
  wiki-Talk 0.116 s -> 0.035 s, SF300 0.107 s -> 0.059 s
  OSM Oberbayern: the probe says deep, per source, as before (the two kernels are level there with the sparse check)
IC13, BI19, BI20 at SF100 and SF300 (default/limit_ldbc_*; against the build of 3 Dec, default/setup_ldbc_*): within
6%, the same answers on every parameter set.
Reach (sources x all) keeps its limit of 8: not measured here.

A fault this uncovered: a batch of lanes failed with an internal error (integer cast) when one of its sources was an
id outside the graph (the raw vertex-id form of the operator; path_finding_operator_bounds.test, whose five sources
ran per source until now; nine such sources failed before as well). The lane of such a source stays inactive.

Sweep: run_all.sh has the step microbench_lengths_crossover_<graph> for cit-Patents, graph500-24, datagen-8_4-fb, the
road subset and the four validation graphs (default, per-source kernel, lanes; 2 to 256 sources x 200 destinations;
index route), beside microbench_crossover_sf* for LDBC: 166 steps in the full matrix.
Suite: 8808 assertions in 126 test cases.

Fourteenth part (8 Dec): the directory in searches from the source
------------------------------------------------------------------
Author, 8 Dec: would the partition directory not be useful for single-source searches too? In a sparse level a
search from its source asked every partition for the row of each frontier vertex, as the search from both ends did
before the tenth part. It now asks the partitions the index's directory lists for the vertex, then the partitions
with a delta (ExpandVertex; the directory is attached to the query's graph side when the groups are built; strategy
string source_search_directory=index|none; the setting pair_search_directory switches both uses). Dense levels sweep
the partitions and are not affected; the lanes are not affected. Test: source_search_directory.test (lengths to
several destinations, reach and paths, with every level sparse and at the default, edges and deletions in the
delta, a fold).

tools/run_single_directory.sh (per-source kernel forced, directory on against off in one build; 1, 4 and 16 sources
x 200 destinations and x all vertices; index route, 32 threads, three repeats; lengths/sdir_*, summary_limit.txt
second table; same answers):
  OSM Oberbayern    1.29 to 1.34 times faster on all six points (one source x all 0.081 s -> 0.062 s): every level
                    is sparse. Less than the pairs' 2.0 times: a search from one end covers the component
  datagen-7_7-zf    (201 partitions) 1.07 to 1.11 times at 1 and 4 sources, 1.37 and 1.41 times at 16 (2.74 s ->
                    2.00 s and 1.95 s): with fewer threads per search more levels are sparse
  wiki-Talk         level to 1.14 times faster (one point 1.6 times, 16 ms -> 10 ms)
  SF100, graph500-22   within 7% either way
  cit-Patents       level: three runs (lengths/first, second, and the one kept) swing both ways at 16 to 60 ms
Where it shows in the defaults: one source, paths, and sources that the probe keeps per source. OSM Oberbayern,
k sources x 200 destinations under the default (lengths/lim_ref_*, measured with this change in the build): 1.2 to
1.9 times faster than the per-source kernel before it (64 sources 0.295 s -> 0.159 s). BI19 at SF100 and SF300 1.05
and 1.06 times faster (default/limit_ldbc_*).
Suite: 8851 assertions in 127 test cases.

Fifteenth part (8 Dec): a source's few destinations as searches from both ends, measured
-----------------------------------------------------------------------------------------
Step 3 of the author's point (a source with several destinations may be worth a search from both ends per
destination). The harness's k x d shape gives every source the same d destinations (few distinct destinations: the
reverse orientation), so tools/run_split.py regroups the N random pairs of the harness's table: row i takes the
source of row (i // d) * d; N / d sources with d random destinations each (today one search from the source: a
lane from two sources on, per source by the probe on OSM Oberbayern), against the N pairs as they are (N searches
from both ends under the pairs cost rule: what a split of the grouped list would run). N = 1024 and 16,384, d = 2,
4, 8, 16; index route, 32 threads, medians of three; split/split_<graph>.csv, summary_split.txt. The grouped lists
give the same answers on the lanes and on the per-source kernel (N = 1024).

  as pairs faster than grouped at 67 of 104 points:
  graph500-24       100 / 53 / 28 / 15 times at d = 2 / 4 / 8 / 16 and 16,384 pairs (0.21 s against 20.6 / 11.0 /
                    5.8 / 3.1 s); 19 to 40 times at 1024 pairs
  graph500-22       36 / 17 / 8.9 / 4.3 times;  datagen-8_4-fb  21 / 11 / 5.9 / 3.0;  datagen-7_7-zf  18 / 10 / 5.3 / 2.7
  cit-Patents       16 / 8.8 / 4.7 / 2.6;  wiki-Talk  16 / 7.5 / 3.7 / 1.8;  kgs  12 / 5.8 / 3.2 / 2.0
  dota-league       4.2 / 2.2 / 1.2 times, and 1.47 times slower at d = 16 (0.072 s against 0.049 s)
  OSM Oberbayern    2.1 and 1.3 times faster at d = 2 and 4, 1.4 and 2.5 times slower at d = 8 and 16: one search
                    from the source covers every destination
  LDBC              grouped faster at every point: 1.06 to 1.8 times at 1024 pairs, 1.3 to 10.9 times at 16,384
                    (the pairs run on the lanes there; grouped they are fewer lanes)
The split wins where the pairs cost rule chooses the per-source kernel, and by more the fewer destinations a
source has.

Sixteenth part (8 Dec): the split rule
--------------------------------------
The pairs cost rule decides for source groups with several destinations too (ScheduleSplitRule; setting
pairs_cost_split, on by default, effective with pairs_cost_rule; no_pairs_cost_split in the harness). A query with
such groups, two or more groups, and both directions of the graph at hand: the rule's sample is taken over the
destinations of the query (up to 32 searches from both ends, at most half of the query's, spread over the groups);
a group with d > 1 destinations runs as d searches from both ends, one after the other, when
    2 x d x mean work x min(groups, 256) <= edges + vertices
that is, when the groups of a batch of lanes would together read less than half of what the graph holds. The other
groups stay one search from their source: a lane, or per source on a deep graph (the probe). Groups with one
destination follow the pairs rule as before (a batch counted once per level). The sample stops once even the
groups with the fewest destinations would not be split; what its searches found stays, and the rest of a sampled
group runs whichever way is chosen. Pure pair queries are not touched (SchedulePairsCostRule).

Three forms were measured (k sources x 200 destinations, 13 graphs; lengths/splL_ref_*, spl1_ref_*, spl_ref_*):
  a batch counted once per level, as for pairs, and d x work also at most the graph (one search from the source)
                    256 sources x 200: dota-league 2.5, datagen-8_4-fb 2.1, datagen-7_7-zf 1.5 times slower than the
                    lanes; 1024 sources (250 groups of 820 in the reverse orientation): kgs 2.8, graph500-24 1.65;
                    OSM Oberbayern at 2 and 4 sources 4.4 and 3.1 times slower (the sample of 32 searches cost more
                    than the query). The quantity of the pairs rule overrates a batch about by its levels on dense
                    graphs (fourth part: predicted 0.001 to 0.003, measured 0.01 to 0.04); for pairs the margin is
                    hundreds of times, here it is thin
  a batch counted as one pass (it reads the graph at least once)
                    those points back on the lanes; at an equal count the choice flipped between repeats and the
                    split was twice as slow (datagen-8_4-fb at 256 sources: limit 180 to 217 against 200
                    destinations, 0.64 s against 0.34 s; dota-league 2.3 times); level at twice the count
                    (graph500-22 1.13 times slower, kgs 1.15 times faster), 2.3 times faster at 2.5 times (graph500-24)
  one pass and a margin of 2 (kept)   read off those points: the boundary sits where a wrong call costs about 15%

Kept form, k sources x 200 destinations (lengths/summary_split_lengths.txt; against the default before, the lanes
from two sources on; 91 points, same answers):
  graph500-24       2 to 64 sources 7.1 to 14.8 times faster (2 sources 0.507 s -> 0.040 s), 256 sources 2.4 times
  kgs               2 to 64 sources 3.0 to 3.6 times;  graph500-22  2 to 16 sources 2.9 to 3.5, 64 sources 1.5
  cit-Patents       2 to 64 sources 2.0 to 3.4 times;  datagen-7_7-zf  2 to 16 sources 2.0 to 2.3
  datagen-8_4-fb    2 to 64 sources 1.4 to 1.7 times;  wiki-Talk  2 to 16 sources 1.6 to 2.3;  dota-league 1.1 to 1.35
  from there on the lanes, within 5% of before; OSM Oberbayern per source, within 10% (256 sources 1.56 times faster)
  LDBC              the lanes at every point; the sample costs 0 to 6% from 16 sources; at 2 to 8 sources 1 to 3 ms
                    on SF10 to SF100 (at most 1.27 times) and 12 to 18 ms on SF300 (1.20 to 1.34 times, 0.055 s
                    against 0.041 s): a sampled search reports at the end of a level
  wrong             cit-Patents at 256 and 1024 sources: split, 1.76 and 4.2 times slower (0.088 s against 0.050 s,
                    0.30 s against 0.072 s). No pair is reachable there: the lanes die out in sparse levels and a
                    batch costs less than a pass over the graph
  given up by the margin   datagen-7_7-zf at 64 sources (0.40 s on the lanes, 0.22 s split)
Kept form, the regrouped lists of the fifteenth part (split_rule/, summary_split_rule.txt; tools/run_split.py now
orders the pairs before it regroups them, so a run's lists are the same every time; the answers are checked against
the per-source kernel of the same run: equal on every point):
  99 of 104 points within 1.2 times of the faster way. graph500-24 23 to 124 times faster than before (16,384 pairs,
  d = 2: 20.6 s -> 0.166 s), graph500-22, the datagen graphs, cit-Patents, wiki-Talk, kgs 3.9 to 46 times, dota-league
  1.5 to 7.5; faster than the same pairs over distinct sources by 1.1 to 2.4 times (fewer groups). LDBC: the lanes,
  0 to 19% for the sample, two points at 1.22 and 1.32 times with the first form (SF100, 16,384 pairs).
  Not split and as before: OSM Oberbayern at d = 2 and 4 (a split would be 2.1 and 1.3 times faster), datagen-7_7-zf
  at 16,384 pairs and d = 16 (1.39 s; a split about 0.4 s).
IC13, BI19 and BI20 at SF100 and SF300 (default/split_ldbc_*): within 4% of the build of 3 Dec, same answers.

What this rule is and is not: its quantities are counted on the query's own graph and nothing is set per graph;
the margin of 2 and the one-pass count for d > 1 were shaped on these 13 graphs, and no graph was held out for it
(for the pairs rule six were). 65,536 pairs on cit-Patents, profiled: the search 30% of the CPU time, lock traffic
21%, the allocator 9%.

Harness: shape grouped (--group-destinations; n pairs over n / d sources with d destinations of their own) and
configuration no_pairs_cost_split; kgs, harness run (split_rule/harness/): 16,384 pairs with d = 2, 0.049 s against
0.861 s, same answers. run_all.sh: microbench_pairs_split_<graph> on every graph that has microbench_pairs_rule_*
and on cit-Patents, 11 steps; 177 steps in the full matrix.
Tests: pairs_cost_split.test (both choices, a sample that takes part of a group, mixed queries, the switch).
Suite: 8936 assertions in 128 test cases.

Dry run of the new sweep steps (8 Dec, after the merge cec9577d; tools/dry_run_new_steps.sh, dryrun/new_steps/):
the 17 steps microbench_lengths_crossover_* and microbench_pairs_split_* that exist at SF10 and on the eight other
graphs, through repro/run_all.sh with every other step marked done; one repeat, 60 s timeout, the desk. All 17
passed: no error rows, every point agrees across its configurations (311 rows ok). One row timed out at the dry
run's 60 s (the per-source kernel, 256 sources x 200 destinations; 38.6 s on graph500-24 in the thirteenth part;
the sweep's timeout is 600 s). Longest steps at one repeat: graph500-24 208 s and 162 s, datagen-8_4-fb 130 s,
datagen-7_7-zf 125 s. Not run dry: the two steps of SF100 and the one of SF300. Not a measurement.

Reading
-------
The trial removes the one large error of the fixed rule (dense graphs above 512 pairs, 19 to 91 times) and makes
the probe unnecessary for this shape, for a fixed cost of 20 to 220 ms that is 1.9 to 2.8 times at 1024 to 2048
pairs on LDBC and about 5% at 65,536. It is off by default. The cost on LDBC is inherent in measuring: the sample
runs the kernel that loses there. Not done: a lower bound on the pair count for the trial (from 16,384 pairs it
costs LDBC 10 to 15% and less above); the trial below 576 groups (Germany's 100 pairs, where the lanes are 3.5
times faster, stay with the limit); queries with several destinations per source.
