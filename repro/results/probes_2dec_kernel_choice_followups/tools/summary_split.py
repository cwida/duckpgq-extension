#!/usr/bin/env python3
"""tools/run_split.py: N pairs as N / d sources with d destinations each (today: one search from the source, on the
lanes) against the same count of searches from both ends (the N random pairs under the pairs cost rule: what
splitting the grouped list into pairs would run). Usage: summary_split.py <split dir>"""
import csv
import glob
import sys

ORDER = ["sf10", "sf30", "sf100", "sf300", "cit-Patents", "wiki-Talk", "kgs", "dota-league", "datagen-7_7-zf",
         "graph500-22", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"]
rows = {}
for path in glob.glob(f"{sys.argv[1]}/split_*.csv"):
    for r in csv.DictReader(open(path)):
        rows[(r["graph"], int(r["pairs"]), r["point"])] = r
print("graph             pairs   as pairs s (kernel)        d   sources   grouped s (kernel)       per source s   "
      "pairs against grouped")
wins = points = 0
for graph in ORDER:
    for pairs in sorted({k[1] for k in rows if k[0] == graph}):
        base = rows.get((graph, pairs, "pairs"))
        if not base:
            continue
        for d in (2, 4, 8, 16):
            grouped = rows.get((graph, pairs, f"d{d}"))
            if not grouped:
                continue
            forced = rows.get((graph, pairs, f"d{d}_ps"))
            a, b = float(base["median_s"]), float(grouped["median_s"])
            ratio = f"{b / a:6.2f}x faster" if a < b else f"{a / b:6.2f}x slower"
            points += 1
            wins += a < b
            same = "" if not forced or forced["answer"] == grouped["answer"] else "  ANSWERS DIFFER"
            print(f"{graph:16s} {pairs:6d}   {a:8.4f} ({base['kernel']:10s})  {d:5d}  {int(grouped['source_groups']):8d}   "
                  f"{b:8.4f} ({grouped['kernel']:10s})   {forced['median_s'] if forced else '       -':>10s}   {ratio}{same}")
print(f"points: {points}; as pairs faster than grouped: {wins}")
