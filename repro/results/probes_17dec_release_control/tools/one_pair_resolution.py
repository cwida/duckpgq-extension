#!/usr/bin/env python3
"""The one-pair point of DuckPGQ at microsecond resolution (17 Dec 2026).
The sweep times DuckPGQ with the shell's .timer (1 ms) and the other systems with perf_counter around the driver
call, so at one pair the comparison lies inside the timer's resolution. Here the harness's own script of the point
(DuckPGQSystem.script: same settings, same pair table benchmark_pairs_1_reachable, same warm-up query) is run with
the timed query repeated REPS times in one shell process, a statement
    SELECT 't=' || epoch_us(get_current_timestamp());
before each repetition and after the last. In autocommit every statement is its own transaction and
get_current_timestamp() is the start of the transaction, so the difference of two neighbouring stamps is one
query from the start of its statement to the start of the next: parse, bind, plan, execution and the printing of
its one result row, plus the stamp statement itself. The cost of the stamp statement is measured the same way
(REPS stamps in a row) and reported as stamp_us; it is not subtracted.
Usage, from the repository root: one_pair_resolution.py <output csv> <scale factor or Graphalytics dataset> [...]"""
import argparse
import csv
import importlib.util
import os
import re
import subprocess
import sys

out_path, targets = sys.argv[1], sys.argv[2:]
root = os.getcwd()
sys.argv = ["x"]
spec = importlib.util.spec_from_file_location("pb", f"{root}/scripts/pathfinding_benchmark.py")
pb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pb)
REPS = 100
STAMP = "SELECT 't=' || epoch_us(get_current_timestamp());\n"
rows = []
for target in targets:
    args = argparse.Namespace(scale_factor=target if target.isdigit() else None, dataset=None if target.isdigit() else target)
    scale = pb.resolve_target(args)
    pb.configure_depth_bound(scale)
    pb.ensure_pair_table(scale, 1, "random")
    table = pb.pair_table_name(1, "random")
    for route in ("index", "build"):
        system = pb.DuckPGQSystem(route, scale, 32, 600)
        system.load(None, scale)
        script = system.script(*system.pair_forms(table), warm=True)
        head, rest = script.split(".timer on\n", 1)
        query, tail = rest.split("\n.timer off\n", 1)
        timed = head + STAMP * (REPS + 1) + "".join(STAMP + query + "\n" for _ in range(REPS)) + STAMP + tail
        result = subprocess.run([str(pb.BENCH_DUCKDB), "-unsigned", "-csv", "-no-agent"], cwd=root, text=True, input=timed,
                                capture_output=True, timeout=600)
        output = result.stdout + result.stderr
        if result.returncode != 0 or "Error" in output:
            raise SystemExit(f"{target} {route}: {output[-1500:]}")
        stamps = [int(x) for x in re.findall(r"^t=(\d+)", output, re.M)]
        assert len(stamps) == 2 * REPS + 2, len(stamps)
        stamp_gaps = sorted(b - a for a, b in zip(stamps[:REPS + 1], stamps[1:REPS + 1]))
        query_stamps = stamps[REPS + 1:]
        answers = {line for line in output.splitlines() if re.match(r"^\d+,\d+$", line)}
        assert len(answers) == 1, answers
        reachable, total = next(iter(answers)).split(",")
        for i, (a, b) in enumerate(zip(query_stamps, query_stamps[1:]), 1):
            rows.append({"target": target, "system": f"duckpgq_{route}", "repetition": i, "micros": b - a,
                         "stamp_us": stamp_gaps[len(stamp_gaps) // 2], "reachable_count": reachable, "total_len": total})
        gaps = sorted(r["micros"] for r in rows[-REPS:])
        print(f"{target} duckpgq_{route}: median {gaps[REPS // 2]} us, p10 {gaps[REPS // 10]} us, p90 {gaps[9 * REPS // 10]} us; "
              f"stamp statement {stamp_gaps[len(stamp_gaps) // 2]} us; answer {reachable},{total}", flush=True)
with open(out_path, "w", newline="") as handle:
    writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
