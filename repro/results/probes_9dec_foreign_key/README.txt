Probes of 9 Dec 2026: a foreign-key requirement for the CSR index route
=======================================================================

Branch fk-requirement-probe, off pathfindingoperator-forward-port c98aa632; code and test in 9f4f5c4e, harness and
these probes in the commit after it. Build -DDUCKPGQ_LANE_LIMIT=256, DuckDB 45f4fdf315. Machine: the desk
(m7a.8xlarge, 32 threads), nothing else running. Not matrix steps; the sweep of 8 Dec runs on another machine on
c98aa632 and has none of this.

The problem (probes_19nov_incomplete_edges): an edge whose vertex row is missing, inserted without it or left behind
by a deleted vertex, is a hop on the index route and is dropped by the build route's join with the vertex table.
The same query answers differently with and without the index.

The change
  duckpgq_csr_index_requires_foreign_key (BOOLEAN, false). With it, the route choice (match.cpp, AddPathFinding)
  takes the CSR index only when FOREIGN KEY constraints hold both ends of the edge table: source keys -> source
  vertex table and destination keys -> destination vertex table (EdgeEndsHeldByForeignKeys, utils/foreign_key.hpp,
  which also holds HasEnforcedForeignKey, moved from create_property_graph.cpp). Otherwise the query builds its CSR.
  Index creation, dictionary and ids are unchanged. The default is unchanged.

Correctness (test/sql/path_finding/csr_index_requires_foreign_key.test, 82 assertions; suite 9018 in 129 test cases,
the tip's 8936 and these)
  setting on, no foreign key   both cases of the 19 Nov probe: the query takes the build route (csr=built) and
                    returns what the same table without an index returns: no row for 1 -> 2, the same destinations
                    from 1, no path. Setting off: the index route still returns 1 -> 9 -> 2 (length 2)
  a key on one end only        the build route
  both keys                    csr=index. DuckDB rejects the edge without a vertex row ("Violates foreign key
                    constraint because key ... does not exist in the referenced table") and the delete of a
                    referenced vertex row ("... is still referenced by a foreign key in a different table"). Query,
                    fold, CHECKPOINT and a restart work with the CSR index next to the constraint's indexes; after
                    the restart the index is used and both changes are still rejected
  row ids                      an update of a key column gives the edge a new row id, and a delete and re-insert of
                    the same edge in one transaction succeeds with a new row id: both exactly as without the foreign
                    key, and the queries after them are right. An update of another column keeps the row id
  oracle                       concurrent_sf10_r4_check with the keys declared (190 commits of 2000, 4 readers, index
                    query and build-per-query in one read transaction, 4604 comparisons): 0 mismatches, 0 errors
  setting off                  the suite passes; nothing but the route choice reads the setting

DuckDB limits met
  - "No support for adding FOREIGN_KEY constraints with ALTER TABLE": the keys can only be declared at CREATE TABLE,
    so the edge rows are loaded into the constrained table. A PRIMARY KEY can be added after the load
    (ALTER TABLE person ADD PRIMARY KEY (id): 0.02 s at SF10, 0.07 s at SF100).
  - The last edge of a vertex and the vertex row cannot be deleted in one transaction (the constraint is checked
    against the committed edges); in two transactions it works. A vertex and its edge inserted in one transaction work.

Harness
  update-run and update-concurrent take --knows-schema stored | plain | fk (apply_knows_schema): fk re-creates
  person_knows_person with both keys REFERENCES person(id) after ALTER TABLE person ADD PRIMARY KEY (id) and loads
  the stored rows in their stored order; plain re-creates it the same way without constraints, so the two differ in
  the constraints only. tools/run.sh ran the parts, tools/summary.py prints the medians (summary.txt).

Measurements (three runs each; per run the median over its commits or queries, then the median of the runs)

1. Update stream, 190 commits of 2000 knows operations, a query of 1024 pairs from one source after each, index
   route (index_auto); the answers of every step are the same in all runs
                     commit median   commit p99   all commits   query median   CREATE INDEX
   SF10   without         9.0 ms       11.0 ms      1.70 s        35 ms          0.17 s
   SF10   with           15.0 ms       18.0 ms      2.99 s        36 ms          0.17 s     commit 1.67 times slower
   SF100  without        14.0 ms       21.0 ms      2.73 s        17 ms          1.51 s
   SF100  with           24.0 ms       48.0 ms      4.88 s        17 ms          1.51 s     commit 1.71 times slower
   The stored table without re-creating it, SF10: 9.0 ms, 1.78 s (the re-creation changes nothing).
   The rc14 sweep recorded 20 ms per commit for the same step on the dedicated machine; other machine, other disk
   (a commit writes the WAL), other commit of the code: not compared here.

2. One writer (200 ms pause between commits of 2000) beside readers on the index route; 0 mismatches, 0 errors in
   all 18 runs
                          commit median   commit p99   reader queries/s   query median   query p99
   SF10  4 readers  without   12.0 ms       21.7 ms        494              3.7 ms        16.2 ms
                    with      22.3 ms       36.5 ms        486              3.7 ms        14.1 ms    commit 1.86 times slower
   SF10  16 readers without   22.3 ms       48.5 ms       1392              5.5 ms        22.4 ms
                    with      34.1 ms       61.4 ms       1381              5.5 ms        23.1 ms    commit 1.53 times slower
   SF100 16 readers without   44.8 ms       90.8 ms        367             23.2 ms        56.3 ms
                    with      81.8 ms      149.3 ms        351             23.5 ms        57.0 ms    commit 1.83 times slower
   Reader throughput 1 to 4% lower with the keys; the spread between runs was not measured separately.

3. Bulk load of the knows rows into the re-created table, CREATE INDEX, memory, storage
                     load       CREATE INDEX   duckdb_memory() after   used blocks after CHECKPOINT
   SF10   without    0.04 s       0.16 s          39.0 MiB               130.8 MiB
   SF10   with       2.52 s       0.16 s          42.5 MiB               180.2 MiB   (+49 MiB)
   SF100  without    0.45 s       1.46 s         369.4 MiB               661.8 MiB
   SF100  with      35.27 s       1.45 s         377.2 MiB              1145.8 MiB   (+484 MiB, 1.73 times)
   The load is 63 times slower at SF10 and 78 times at SF100 (1,839,354 and 18,655,515 rows checked against person's key
   and entered into the two indexes of the constraint). The database file did not grow (533.3 and 3854.0 MiB either
   way): the re-created table reuses the blocks the dropped one freed, so the used blocks are the measure
   (tools/used_blocks.py, results/used_blocks.txt). duckdb_memory() was read in the process that loaded and built the
   index; it does not hold the constraint's indexes in full.

4. 65,536 random pairs over the index at SF100: 1.900 s without, 1.911 s with (medians of three after a warm run),
   the same answer (31,274 reachable pairs, lengths summing to 118,174).

After the probe (10 Dec)
  CREATE INDEX (779b8de1). With the setting, CREATE INDEX ... USING CSR fails unless each key column of the edge
  table has a FOREIGN KEY, with a message that names the column, says to declare the keys at CREATE TABLE and how to
  create the index without them. The fallback of the route choice alone left an index that is built, kept in memory
  and maintained on every commit and never used. CREATE INDEX names no vertex table, so that the keys reference the
  vertex tables of the graph stays the route choice's check. A key present at creation stays: ALTER TABLE ... DROP
  CONSTRAINT is not implemented and a column that carries a foreign key cannot be dropped.
  Default on (author, 10 Dec: "flip the switch and report those numbers in the paper"). The 46 test files that
  create a CSR index on tables without keys switch the requirement off at their top (they test the index's
  mechanics); csr_index_requires_foreign_key.test has the keys. The harness says in every DuckPGQ session whether
  the requirement holds: off for the benchmark databases, which declare no keys, on for --knows-schema fk; a build
  that does not know the setting is left alone (the sweep's binary). Every DuckPGQ subcommand of the harness ran
  once at SF10 after the change (microbench, update-run, update-concurrent, throughput, ldbc-queries, sweep-pairs,
  fixed-costs, refresh-indexes): exit 0, no mismatches. Suite: 9086 assertions in 129 test cases.
  For the paper: the read-only numbers of the sweep of 8 Dec (c98aa632, no keys) stand, since the index and the
  queries are the same with and without the keys; the update numbers are those of the foreign_key subset of
  run_all.sh, to be run on the sweep machine after the matrix.

Reading
  The requirement closes the difference: with the setting, a query either runs on an edge table DuckDB keeps free
  of incomplete edges or takes the build route, whose join drops them. Queries cost the same. The price is on the
  write side and is DuckDB's: commits of 2000 operations 1.5 to 1.9 times slower (6 to 10 ms more in the stream, 10
  to 37 ms more beside readers), the initial load 63 to 78 times slower (2.5 s at SF10, 35 s at SF100), and 1.4 to
  1.7 times the used blocks. Not measured: SF300, the build route under the same constraints, a delete-heavy
  stream, and whether loading with the keys could be made cheaper (for example by sorting the rows by key).
