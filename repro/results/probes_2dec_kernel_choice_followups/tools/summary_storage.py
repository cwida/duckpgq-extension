#!/usr/bin/env python3
"""Item 1: medians per point of the build before the flat result storage (dd619a45) and after it, the "after" build
also with the waves in arrival order; answers compared across all three. Usage: summary_storage.py <storage dir>"""
import csv
import glob
import statistics
import sys
from collections import defaultdict

folder = sys.argv[1]
mismatches = 0
for graph in ("sf10", "sf100", "sf300", "cit-Patents", "graph500-24"):
    times, answers, bad = defaultdict(list), defaultdict(set), set()
    for side in ("before", "after"):
        for path in glob.glob(f"{folder}/storage_{graph}_{side}_microbench_*.csv"):
            for r in csv.DictReader(open(path)):
                point = (r["shape"], int(r["pairs"] or 0), int(r["sources"] or 0))
                label = side if r["config"] == "baseline" else "arrival"
                if r["status"] == "ok":
                    times[(point, label)].append(float(r["query_s"]))
                    answers[point].add((r["reachable_count"], r["total_len"]))
                else:
                    bad.add((point, label, r["status"][:40]))
    points = sorted({p for p, _ in times})
    if not points:
        continue
    print(f"== {graph}")
    print("  shape         pairs  sources    before s     after s   after against before   arrival order s")
    for point in points:
        med = {label: statistics.median(times[(point, label)]) if times.get((point, label)) else None
               for label in ("before", "after", "arrival")}
        before, after = med["before"], med["after"]
        if before and after:
            verdict = f"{before / after:5.2f}x faster" if after < before else f"{after / before:5.2f}x slower"
        else:
            verdict = "-"
        same = "" if len(answers[point]) == 1 else "  ANSWERS DIFFER"
        mismatches += len(answers[point]) != 1

        def show(value):
            return f"{value:10.4f}" if value is not None else "         -"

        print(f"  {point[0]:12s} {point[1] or '':>6} {point[2] or '':>8}  {show(before)}  {show(after)}   {verdict:>20}   "
              f"{show(med['arrival'])}{same}")
    for entry in sorted(bad):
        print("  not ok:", entry)
for sf in (100, 300):
    times, answers = defaultdict(list), defaultdict(set)
    for side in ("before", "after"):
        for path in glob.glob(f"{folder}/storage_ldbc_sf{sf}_{side}_ldbc_queries_*.csv"):
            for r in csv.DictReader(open(path)):
                point = (r["query"], r["param_index"])
                if r["status"] == "ok":
                    times[(point, side)].append(float(r["query_s"]))
                    answers[point].add((r["reachable_count"], r["total_len"]))
                else:
                    print("  not ok:", sf, point, side, r["status"][:40])
    if not times:
        continue
    print(f"== LDBC queries SF{sf} (median over the parameter sets of the per-set medians)")
    for query in sorted({p[0] for p, _ in times}):
        sets = sorted({p for p, _ in times if p[0] == query})
        row = {}
        for side in ("before", "after"):
            values = [statistics.median(times[(p, side)]) for p in sets if times.get((p, side))]
            row[side] = (statistics.median(values), sum(values)) if values else None
        mismatches += sum(len(answers[p]) != 1 for p in sets)
        if row["before"] and row["after"]:
            b, a = row["before"][1], row["after"][1]
            verdict = f"{b / a:5.2f}x faster" if a < b else f"{a / b:5.2f}x slower"
            print(f"  {query}: {len(sets)} sets, median before {row['before'][0]:.4f} s, after {row['after'][0]:.4f} s; "
                  f"sum before {b:.3f} s, after {a:.3f} s, {verdict}")
print(f"points with different answers: {mismatches}")
