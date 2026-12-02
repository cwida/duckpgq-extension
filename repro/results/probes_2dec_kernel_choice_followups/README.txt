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
(this)    item 3: the pairs trial (settings pairs_trial, pairs_trial_sample, pairs_trial_margin_percent, default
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

Reading
-------
The trial removes the one large error of the fixed rule (dense graphs above 512 pairs, 19 to 91 times) and makes
the probe unnecessary for this shape, for a fixed cost of 20 to 220 ms that is 1.9 to 2.8 times at 1024 to 2048
pairs on LDBC and under 5% at 65,536. It is off by default. Not done: budget in thread time; an interruptible
working-set preparation (would cut the overshoot on the dense graphs); the trial below 576 groups (Germany's 100
pairs, where the lanes are 3.5 times faster, stay with the limit); queries with several destinations per source.
