#!/usr/bin/env python3
"""A source with a few destinations: one search from the source (today: a lane, from two sources on) against one
search from both ends per destination. The harness's k x d shape gives every source the same d destinations, which
is another case (few distinct destinations: the reverse orientation). Here the N random pairs of the harness's
table are regrouped: row i takes the source of row (i // d) * d, so N / d sources have d random destinations each.
  pairs     the N random pairs as they are (N sources, one destination each: the pairs cost rule). The same
            destinations, as many searches from both ends as the split of the grouped list would run
  d<d>      the grouped list under the default (the lanes)
  d<d>_ps   the grouped list on the per-source kernel (few_sources_limit = 1000000), at N = 1024 only
Index route, 32 threads, one warm run, three timed runs, medians. Writes <out dir>/split_<graph>.csv.
Usage, from the worktree root: run_split.py <out dir> <graph> [graph ...]"""
import csv
import importlib.util
import os
import re
import statistics
import subprocess
import sys

out_dir, graphs = sys.argv[1], sys.argv[2:]
root = os.getcwd()
sys.argv = ["x"]
spec = importlib.util.spec_from_file_location("pb", f"{root}/scripts/pathfinding_benchmark.py")
pb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pb)
COUNTS = (1024, 16384)
DESTINATIONS = (2, 4, 8, 16)
os.makedirs(out_dir, exist_ok=True)
for graph in graphs:
    scale = graph[2:] if graph.startswith("sf") else graph
    system = pb.DuckPGQSystem("index", scale, 32, 600, settings={})
    system.load(None, scale)
    rows = []
    for count in COUNTS:
        lines = system.script(*system.pair_forms(pb.pair_table_name(count, "random")), True).splitlines()
        timed = [i for i, line in enumerate(lines) if line.strip() == ".timer on"][-1]
        query = lines[timed + 1]
        assert "FROM pathfinding_index_pairs)" in query, query
        script = lines[:timed - 1]  # the header and the pair table, without the harness's warm run
        script.append("CREATE TEMP TABLE split_base AS SELECT src, dst, row_number() OVER (ORDER BY src, dst) - 1 AS i FROM pathfinding_index_pairs;")
        points = [("pairs", "pathfinding_index_pairs", None)]
        for d in DESTINATIONS:
            script.append(f"CREATE TEMP TABLE split_d{d} AS SELECT s.src AS src, b.dst AS dst FROM split_base b "
                          f"JOIN split_base s ON s.i = (b.i // {d}) * {d};")
            points.append((f"d{d}", f"split_d{d}", None))
            if count == 1024:
                points.append((f"d{d}_ps", f"split_d{d}", "1000000"))
        for label, table, limit in points:
            q = query.replace("FROM pathfinding_index_pairs)", f"FROM {table})")
            if limit:
                script.append(f"SET experimental_path_finding_operator_few_sources_limit = {limit};")
            script += [f"SELECT 'point={label}';", q, ".timer on", q, q, q, ".timer off",
                       "SELECT 'strategy=' || duckpgq_path_finding_strategy();"]
            if limit:
                script.append("RESET experimental_path_finding_operator_few_sources_limit;")
        result = subprocess.run([f"{root}/build/release/duckdb", "-unsigned", "-csv"], input="\n".join(script) + "\n",
                                capture_output=True, text=True, timeout=3600)
        if result.returncode != 0:
            print(graph, count, "FAILED", result.stderr[-400:])
            continue
        label, times, answer = None, [], None
        for line in result.stdout.splitlines():
            if line.startswith("point="):
                label, times, answer = line[6:], [], None
            elif line.startswith("Run Time"):
                times.append(float(re.search(r"real ([0-9.]+)", line).group(1)))
            elif line.startswith("strategy=") or line.startswith('"strategy='):
                kernel = re.search(r"source_group_kernel=([a-z_]+)", line)
                choice = re.search(r"pairs_cost_choice=([a-z_]+)", line)
                groups = re.search(r"source_groups=(\d+)", line)
                rows.append({"graph": graph, "pairs": count, "point": label,
                             "source_groups": groups.group(1) if groups else "",
                             "kernel": (choice or kernel).group(1) if (choice or kernel) else "",
                             "median_s": f"{statistics.median(times):.4f}", "runs": len(times), "answer": answer})
            elif label and re.match(r"^\d+,\d+$", line):
                answer = line
    with open(f"{out_dir}/split_{graph}.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["graph", "pairs", "point", "source_groups", "kernel", "median_s", "runs", "answer"])
        writer.writeheader()
        writer.writerows(rows)
    print(graph, "done", len(rows), "points", flush=True)
