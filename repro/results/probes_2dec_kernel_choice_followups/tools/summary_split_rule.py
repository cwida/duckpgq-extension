#!/usr/bin/env python3
"""The split rule on the regrouped pair lists of tools/run_split.py: per graph, pair count and destinations per
source, the grouped list before the rule (split/: a lane per source, per source on OSM Oberbayern), the same pairs
as searches from both ends (split/, point pairs: what a split runs), and the grouped list with the rule
(split_rule/), with how its groups ran; the rule against the faster of the two.
Usage: summary_split_rule.py <probe dir>"""
import csv
import glob
import sys

ORDER = ["sf10", "sf30", "sf100", "sf300", "cit-Patents", "wiki-Talk", "kgs", "dota-league", "datagen-7_7-zf",
         "graph500-22", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"]


def load(folder):
    rows = {}
    for path in glob.glob(f"{folder}/split_*.csv"):
        for r in csv.DictReader(open(path)):
            rows[(r["graph"], int(r["pairs"]), r["point"])] = r
    return rows


before, now = load(f"{sys.argv[1]}/split"), load(f"{sys.argv[1]}/" + (sys.argv[2] if len(sys.argv) > 2 else "split_rule"))
print("graph             pairs    d   as pairs s   grouped before s   with the rule s  (ran as)        "
      "rule against the faster   rule against before")
worst = 1.0
points = slower = differ = 0
for graph in ORDER:
    for pairs in sorted({k[1] for k in now if k[0] == graph}):
        base = before.get((graph, pairs, "pairs"))
        for d in (2, 4, 8, 16):
            old, new = before.get((graph, pairs, f"d{d}")), now.get((graph, pairs, f"d{d}"))
            if not (base and old and new):
                continue
            a, b, c = float(base["median_s"]), float(old["median_s"]), float(new["median_s"])
            best = min(a, b)
            ratio = lambda x, y: f"{y / x:6.2f}x faster" if x < y else f"{x / y:6.2f}x slower"
            points += 1
            worst = max(worst, c / best)
            slower += c > 1.2 * best
            # The lists are regrouped per run: the answer is checked against the per-source kernel of the same run
            forced = now.get((graph, pairs, f"d{d}_ps"))
            bad = forced is not None and forced["answer"] != new["answer"]
            same = "  ANSWERS DIFFER" if bad else ""
            differ += bad
            print(f"{graph:16s} {pairs:6d} {d:4d}   {a:10.4f}   {b:16.4f}   {c:15.4f}  ({new['kernel']:12s})  "
                  f"{ratio(c, best):>22s}   {ratio(c, b):>18s}{same}")
print(f"points: {points}; rule more than 1.2 times slower than the faster way: {slower}; worst {worst:.2f}x; "
      f"points with different answers: {differ}")
