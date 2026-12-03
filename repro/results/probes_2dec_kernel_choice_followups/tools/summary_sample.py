#!/usr/bin/env python3
"""The sample size of the pairs cost rule: per graph and pair count, for samples of 8, 16 and 32 (the default run),
the kernel chosen, R (per-source work of a wave's pairs over the lanes' work; lanes above 1) over the three repeats,
and the median time. Usage: summary_sample.py <trial dir>"""
import csv
import glob
import re
import statistics
import sys
from collections import defaultdict

folder = sys.argv[1]
NAME = re.compile(r"_(sf\d+|cit-Patents|datagen-[0-9_]+-[a-z]+|graph500-\d+|osm-oberbayern|wiki-Talk|kgs|dota-league)_microbench")


def field(strategy, key):
    found = re.search(rf"(?:^|;){key}=([^;]*)", strategy)
    return found.group(1) if found else ""


data = defaultdict(lambda: {"t": [], "r": [], "choice": set()})
for sample, tag in ((8, "sample8rule"), (16, "sample16rule"), (32, "default")):
    for path in glob.glob(f"{folder}/{tag}_*_microbench_*.csv"):
        graph = NAME.search(path).group(1)
        for r in csv.DictReader(open(path)):
            if r["config"] != "baseline" or r["status"] != "ok" or int(r["pairs"]) not in (1024, 16384):
                continue
            s = r["strategy"]
            if not field(s, "pairs_cost_lane_work"):
                continue
            cell = data[(graph, int(r["pairs"]), sample)]
            cell["t"].append(float(r["query_s"]))
            cell["r"].append(float(field(s, "pairs_cost_per_source_work")) / max(1.0, float(field(s, "pairs_cost_lane_work"))))
            cell["choice"].add(field(s, "pairs_cost_choice"))
print("graph             pairs   sample 8: choice, R min..max, s          sample 16                              sample 32")
flips = 0
for graph, pairs in sorted({(g, p) for g, p, _ in data}):
    cells = []
    choices = set()
    for sample in (8, 16, 32):
        cell = data.get((graph, pairs, sample))
        if not cell or not cell["t"]:
            cells.append(f"{'-':38s}")
            continue
        choices |= cell["choice"]
        choice = "/".join(sorted(c.replace("lane_waves", "lanes").replace("per_source", "single") for c in cell["choice"]))
        cells.append(f"{choice:7s} {min(cell['r']):8.4f}..{max(cell['r']):<8.4f} {statistics.median(cell['t']):8.4f}")
    flips += len(choices) > 1
    print(f"{graph:16s} {pairs:6d}   {'   '.join(cells)}")
print(f"points where the choice differs between repeats or sample sizes: {flips}")
