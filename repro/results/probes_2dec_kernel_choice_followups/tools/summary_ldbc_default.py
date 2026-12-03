#!/usr/bin/env python3
"""IC13, BI19 and BI20 with the cost rule as the default (default/ldbc_sf*.csv) against the build before it
(storage/storage_ldbc_sf*_after_*.csv, 2 Dec): sum over the parameter sets of the per-set medians, and the answers.
Usage: summary_ldbc_default.py <probe dir> [file prefix]"""
import csv
import glob
import statistics
import sys
from collections import defaultdict

folder = sys.argv[1]
prefix = sys.argv[2] if len(sys.argv) > 2 else ""  # "setup_": the files of the build with the setup fix
mismatches = 0
for sf in (100, 300):
    times, answers = defaultdict(list), defaultdict(set)
    for side, pattern in (("before", f"{folder}/storage/storage_ldbc_sf{sf}_after_ldbc_queries_*.csv"),
                          ("default", f"{folder}/default/{prefix}ldbc_sf{sf}_ldbc_queries_*.csv")):
        for path in glob.glob(pattern):
            for r in csv.DictReader(open(path)):
                if r["status"] == "ok":
                    times[(r["query"], r["param_index"], side)].append(float(r["query_s"]))
                    answers[(r["query"], r["param_index"])].add((r["reachable_count"], r["total_len"]))
                else:
                    print("  not ok:", sf, r["query"], r["param_index"], side, r["status"][:40])
    if not times:
        continue
    print(f"== LDBC queries SF{sf}")
    for query in sorted({k[0] for k in times}):
        sets = sorted({k[1] for k in times if k[0] == query})
        total = {}
        for side in ("before", "default"):
            values = [statistics.median(times[(query, p, side)]) for p in sets if times.get((query, p, side))]
            total[side] = sum(values) if len(values) == len(sets) else None
        mismatches += sum(len(answers[(query, p)]) != 1 for p in sets)
        b, d = total["before"], total["default"]
        verdict = "-"
        if b and d:
            verdict = f"{b / d:5.2f}x faster" if d < b else f"{d / b:5.2f}x slower"
        print(f"  {query}: {len(sets)} sets, sum before {b if b is None else round(b, 3)} s, default "
              f"{d if d is None else round(d, 3)} s, {verdict}")
print(f"parameter sets with different answers: {mismatches}")
