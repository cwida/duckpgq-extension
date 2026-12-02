Probe of 1 Dec 2026: three alternatives to the deep-graph probe (my-beans-yz5j)
==============================================================================

Branch traversal-choice off rc14-results (029da4fd). Experiments: no tag, not merged, not matrix results.

Setup
-----
Machine: the desk (m7a.8xlarge, AMD EPYC 9R14, 32 threads, 123 GB, Amazon Linux 2023 kernel 6.12), no other session
running; every run started below a one-minute load of 1 or 2 (logs/run.log has the commit, the extension checksum and
the load of every run). Index route, 32 threads, three repeats and their median unless stated, 600 s timeout.
Binaries: rc14 = data/ldbc-pathfinding/builds/rc14 (3025ab1b, sha256 8ae95988...); branch = this worktree's
build/release (lane limit 256, same DuckDB), loaded by the same CLI. The stored CSR indexes of the seven databases
were rewritten with the rc14 extension before A (refresh-indexes); the branch does not change the stored format.
Graphs: LDBC SF10, SF100, SF300, cit-Patents, datagen-8_4-fb, graph500-24, OSM Oberbayern; Germany (maps/germany.tsv
of the Nav-Index archive, 9,811,877 nodes, 15,631,438 edges) for B and D, prepared again with the branch's build.
The rc14 sweep (repro/results) ran on another machine: times are compared within this probe only, answers with the
sweep's rows.

Commits
-------
73745f8b  step 1: sparse check (setting sparse_check, configuration no_sparse_check, level counts with the benchmark
          switch, microbench --set), test lane_sparse_check.test, measurement A
1b3b3bd8  step 1: each task's list in vertex order; measurement B
0b00c67a  step 2: three few-sources limits by query shape, test few_sources_limit_by_shape.test
696dc7bd  B on Germany
5b0f5cd8  step 1: a level that wrote a quarter of the vertices or more keeps the pass over every vertex; measurement C
fb38f57a  step 3: the shape of the graph as a statistic of the index epoch, test graph_shape_epoch_statistic.test
(this commit) B2, C again on the two dense graphs, D, the both-routes check, this file

Correctness
-----------
- Full suite with the slow tests on fb38f57a, the branch's defaults: 8701 assertions in 123 test cases (rc14 with
  the teardown fix: 8528 in 120).
- lane_sparse_check.test: lengths and reach on the lanes with the sparse check on and off give identical rows on a
  chain of 6000 vertices with shortcuts (hundreds of levels, every level sparse) and on a small-world graph, over an
  index with pending inserts and deletes, over the reverse partitions (2000 sources to 40 destinations) and with a
  depth bound; the level counts show that the sparse check ran on every sparse level.
- Every point of A, B, C and D returns the same reachable count and sum of lengths in every configuration, and the
  points of C the same as the rows of the rc14 sweep (C/summary.txt: 0 points differ).
- Both-routes check, SF10, four readers, 190 commits of 2000 changes, fold ratio 0.01, branch build (check/): 4476
  index answers compared, 0 mismatches, 0 errors. Its queries have one source each and run on the single-source
  kernel; the lanes under pending changes are covered by the test above.

A. Where the lanes overtake the single-source traversal (rc14 binary, probe off; A/summary.txt)
-----------------------------------------------------------------------------------------------
microbench --configs crossover (single_source_kernel = limit 1000000, multi_source_dedup = limit 0, lane_per_pair),
--set deep_graph_levels=0. Smallest k from which the lanes per source stay faster:

  graph            random pairs          k sources x 200 destinations       k sources x all
  SF10             1024                  none stable (64 and 256 only)      1024
  SF100            1024                  16                                 32
  SF300            256                   16                                 16
  cit-Patents      never                 16 to 256 (level at 1024)          32
  datagen-8_4-fb   never                 2                                  2
  graph500-24      never                 2                                  4
  OSM Oberbayern   never                 never                              never

Random pairs are searched from both ends by the single-source kernel. On the dense graphs it wins at every count:
graph500-24, 65,536 pairs 1.49 s against 144.9 s on the lanes (97 times faster), datagen-8_4-fb 1.60 s against
51.3 s (32 times). On LDBC the lanes win from 256 to 1024 pairs: SF300, 65,536 pairs 6.55 s against 46.6 s (7.1 times
faster). No single limit fits that shape. For the other two shapes the dense graphs want the lanes from 2 to 4
sources and LDBC from 16 to 32.

B. Step 1, the sparse check: on against off, lanes forced, probe off (B/summary.txt)
------------------------------------------------------------------------------------
  OSM Oberbayern   128 pairs 0.655 against 1.204 s, 1024 pairs 1.627 against 3.327 s, 2048 pairs 2.859 against
                   5.530 s (the rule's single-source searches in the rc14 sweep: 0.101, 0.500, 0.939 s); 16 sources x
                   all 0.538 against 1.406 s, 128 sources 2.545 against 2.889 s, 1024 sources 9.48 against 11.21 s
  Germany          100 pairs, single runs: 18.9 s against 46.3 s; one search per source from both ends 66.8 s
                   (19 Nov: lanes 47.0 s, per source 67.6 s); the same answers as on 19 Nov
  SF10/SF100/SF300 65,536 pairs 0.266/1.908/5.474 s against 0.312/2.362/6.628 s (1.17, 1.24, 1.21 times faster);
                   1024 sources x all within 12%, 1% and 3%
  cit-Patents      16/128/1024 sources x all 0.065/0.089/0.307 s against 0.174/0.188/0.450 s (B2)
  graph500-24      first 1 to 6% slower (2048 pairs 6.21 against 6.14 s, 1024 sources 9.52 against 8.98 s); with the
                   lists sorted and the bound on what a level wrote: 2048 pairs 6.13 against 6.13 s, 16,384 pairs
                   41.05 against 40.86 s, 1024 sources 9.07 against 9.12 s (B2); datagen-8_4-fb within 1%
Level counts (benchmark switch, B/levels_*_level_counts.csv): a wave of 256 lanes on Oberbayern runs 670 to 770
levels for pairs, 60 to 70% of them sparse, and 915 to 973 for sources x all, 36 to 43% sparse (16 sources: 906
levels, all sparse); on SF300 a wave runs 17 levels, 12 of them sparse.
Level threshold (sparse_level_divisor, 16): at 4, Oberbayern 1024 pairs goes from 1.65 to 1.33 s and SF300 65,536
pairs from 5.54 to 5.90 s (13.2 s at 1); left at 16.
The sparse check halves the lanes on a deep graph but does not bring them to the single-source searches on
Oberbayern (1024 pairs 1.63 s against 0.44 s): with 128 or more lanes a third of the levels stay dense, and the
lanes share nothing on a road network.

C. Steps 1 and 2 against rc14 in one session (C/summary.txt; the two dense graphs measured again on fb38f57a,
   the first run is in C/before_bound)
----------------------------------------------------------------------------------------------------------
Limits: pairs searched from both ends 512, other lengths 8, reach 8 (rc14: 16 for every shape).
  SF10             128 pairs 0.016 -> 0.007 s; 1024 to 65,536 pairs 1.08 to 1.24 times faster; 16 sources x all
                   0.010 -> 0.014 s (1.4 times slower, now on the lanes)
  SF100            128 pairs 0.065 -> 0.036 s; 1024 to 65,536 pairs 1.14 to 1.26 times faster; sources x all within 5%
  SF300            1024 to 65,536 pairs 1.16 to 1.39 times faster (65,536: 6.56 -> 5.50 s); 16 sources x all
                   0.161 -> 0.117 s; 1024 sources 4% slower
  cit-Patents      16/128/1024 sources x all 1.69, 2.08 and 1.45 times faster
  datagen-8_4-fb   128 pairs 0.316 -> 0.014 s (22 times); 16 sources x all 2.17 -> 0.47 s (4.6 times); 1024 pairs and
                   more 1 to 2% slower
  graph500-24      128 pairs 0.775 -> 0.012 s (65 times); 16 sources x all 4.91 -> 1.04 s (4.7 times); 1024 pairs and
                   more 2 to 4% slower (65,536 pairs 146.2 -> 152.2 s). This is not the sparse check: on and off are
                   level on the branch's binary (B2). The two binaries come from different build trees; the cause is
                   not established.
  OSM Oberbayern   within 4% of rc14 at every point (the rule still sends everything above the limits to the
                   single-source searches)
  IC13, BI19, BI20 at SF100 and SF300: within 2%, same answers
Probe on against off, branch: more than a tenth faster with the probe on OSM Oberbayern at all eight points above
the limits (1024 to 65,536 pairs 3.6, 3.3, 1.8 and 1.45 times; 16, 128 and 1024 sources x all 3.1, 4.5 and 2.7
times) and on no other graph.
Not in C: Germany. With the pairs limit of 512 its 100 pairs run one search per source (66.8 s) where the lanes
with the sparse check take 18.9 s; on rc14 they ran on the lanes (16 < 100, more than 32 partitions): 46.3 s.

D. Step 3, the epoch statistic (D/summary.txt)
----------------------------------------------
Verdicts, statistic of the epoch against the per-query probe (limit 16 for every shape, partition limit off): the
same on all seven graphs and on Germany. Deep: OSM Oberbayern (62 of 64 searches deep, median 16 levels; per-query
2 of 2) and Germany (63 of 64; 2 of 2). Not deep: SF10 (56 wide, 8 exhausted), SF100 and SF300 (63 wide, 1
exhausted), datagen-8_4-fb and graph500-24 (64 wide), cit-Patents (4 wide, 31 exhausted of 35 searches: the other
positions found no vertex with an outgoing edge within 256 ids).
Cost of the statistic's run when an epoch is installed: 4.5 ms (Oberbayern) to 11.6 ms on six graphs, 36.6 ms on
cit-Patents, 57.4 ms on Germany (150 partitions); the per-query probe costs 0.06 to 0.46 ms (1.1 ms on Germany).
CREATE INDEX, median of three: SF300 5.785 s on rc14, 5.776 s on the branch; graph500-24 62.03 s and 62.03 s (the
sweep machine: 3.8 s and 37 s). Fold of 20,000 inserted edges (merge fold, timed in the CLI): SF300 0.188 -> 0.195 s,
graph500-24 0.190 -> 0.201 s.

What I would keep
-----------------
1. The sparse check, as it is on fb38f57a: faster on every graph but the two dense ones, where it is level; it
   makes the lanes usable on Germany (18.9 s against 46.3 s) and is the only one of the three steps that changes a
   kernel's cost and not only the choice.
2. The limits by shape, with a reservation about the pairs limit. 8 for reach and for destination lists is a clear
   gain on the dense graphs and costs SF10 4 ms at 16 sources. The pairs limit of 512 removes the worst rc14 points
   (128 pairs on the dense graphs, 22 and 65 times), but a fixed number cannot be right for that shape: the dense
   graphs want the single-source kernel at every count (65,536 pairs: 1.5 s against 145 s), LDBC wants the lanes
   from 256 to 1024, and Germany wants the lanes at 100. What separates them is the cost of one search from both
   ends, which the first searches of a query would show; that rule is not built here.
3. The probe stays. After step 1 the lanes on Oberbayern are still 1.45 to 4.5 times slower than what the rule
   picks, at every point above the limits, so neither step 1 nor step 2 replaces it.
4. The epoch statistic is correct and cheap (about 10 ms per epoch, nothing measurable on CREATE INDEX, 7 to 11 ms
   on a fold) and agrees with the per-query probe on all eight graphs, but it buys little: the per-query probe
   costs under half a millisecond. Its use would be as an input to a cost rule for the pairs shape (item 2), where
   the choice has to be made for every query and not only above a limit. I would not merge it for the rule alone.

Decision (author, 2 Dec 2026)
-----------------------------
Steps 1 and 2 are kept and merged into pathfindingoperator-forward-port: the sparse check, and the three limits
with the defaults measured here (pairs searched from both ends 512, other lengths 8, reach 8). Step 3 is discarded:
fb38f57a is reverted on the branch (the epoch statistic, its setting and its test are gone; section D above is the
record of what it measured). The deep-graph probe stays as the per-query probe of rc14. Closing the gap to Umbra's
navigational index on a road network is not a goal of this index: that takes an index built for road networks.

Files
-----
A/, B/, C/, D/, check/: result files (harness CSVs; B/germany and D/germany: the Nav-Index probe driver's timings.csv)
and summary.txt per measurement. logs/: the harness output of every run and run.log. tools/: run_a.sh, run_b.sh,
run_b_divisor.sh, run_b_germany.sh, run_b2.sh, run_c.sh, run_d.sh (run from the worktree root), crossover.py,
compare_c.py, summary_d.py.
