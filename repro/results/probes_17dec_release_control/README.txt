Control of the paper's numbers on the DuckDB release v2.0.0, and four smaller checks (17 Dec 2026).
Sweep machine (m7a.8xlarge, see repro/ENVIRONMENT.txt), no sweep. Raw files:
s3://duckpgq-sweep-773658095030-euw1/rc15/rc15_release_control_17dec.tar.gz (sha256 c428443b...).

Sides of the control
  sweep    binary c98aa632 on DuckDB 45f4fdf3 (12 Oct 2026, v2.0.0~113 first-parent), the measured binary, its shell
  release  eval-freeze-rc16 (acd2cee9, C++ of e10f1dd5) on DuckDB v2.0.0 (d54cbbe3, 20 Oct 2026), its shell;
           branch pathfinding-duckdb-2.0.0 (410e829e): the submodule and .github/duckdb-version, no source change
  merged   e10f1dd5's extension in the sweep's shell: release / merged is the effect of the DuckDB version alone
One harness (the sweep checkout's) on all sides; the release side has its own copies of the LDBC databases with
their CSR indexes refreshed by its build. Alternating, two rounds, 32 threads, three repeats, servers stopped.
Release build: 740 targets, no error; suite 9,257 assertions in 131 test cases, no failure.

Files
  control_summary.txt   every point: seconds per side and round, ratios release/sweep, release/merged, merged/sweep,
                        the points outside 0.90 to 1.10, and the comparison of the answers (all the same)
  load_sf100_*.csv, load_plain_sf100_*.csv   the load probe per side and round (plain rows from the second files:
                        the probe of 9 Dec left the key requirement on and the release refused the plain table)
  parts_summary.txt     part 5 (fold threshold), part 3 (one pair at microsecond resolution), part 4 (Neo4j memory)
  one_pair_resolution_duckpgq.csv   the 100 repetitions per graph and route
  tools/                the scripts as run: mk_release.sh, run_rc15_release_control.sh, run_rc15_release_parts.sh,
                        run_rc15_release_load_plain.sh, one_pair_resolution.py, load_and_point.py (variant),
                        control_summary.py, parts_summary.py

Reading
  Control: no point differs with the same sign in both rounds beyond 10 %. Outside 0.90 to 1.10 in one round: one
  source x all at SF100 (17-18 against 19 ms at 1 ms resolution), 128 pairs at SF100 (1.06 / 0.83), one source x all
  on the build route (0.97 / 1.17), the 16-reader commit median (1.12 / 0.84) and p99 (0.81 / 0.70, release faster;
  0.96 / 0.85 against merged).
  One pair (microseconds, median; DuckPGQ's value includes parse, plan, execution, the printing of the row and one
  stamp statement of about 0.29 ms; the others are perf_counter around the driver call): SF10 index 1,326, LadybugDB
  1,226, Neo4j 3,501, Kuzu 5,691; SF100 index 1,516, LadybugDB 2,392, Neo4j 2,502; SF300 index 1,862, Neo4j 3,309,
  LadybugDB 6,144; wiki-Talk index 1,430, Neo4j 1,995, LadybugDB 8,083.
  Neo4j at SF300, heap 31G and page cache 64G against 16G and 16G, one run each in that order: BI19 63.3 against
  60.2 s, 1,024 pairs 49.5 against 47.4 s, 16,384 pairs 262 against 244 s, one pair 7.7 against 9.8 ms. More memory
  is 4 to 7 % slower on the three larger points, not within two percent.
  Fold threshold (query median ms / folds): SF10 0.001: 37.0 / 145 of 190; 0.01: 7.0 / 18; 0.1: 18.0 / 1.
  SF100 0.001: 93.5 / 75 of 150; 0.01: 32.0 / 7; 0.1: 86.5 / 0. p99: SF10 42 / 52 / 29, SF100 184 / 273 / 179.
