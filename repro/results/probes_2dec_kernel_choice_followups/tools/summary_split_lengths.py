#!/usr/bin/env python3
"""k sources x 200 destinations with the split rule (lengths/<tag>_ref_*, default spl: the rule kept; splL: its first
form, a batch counted once per level) against the default before it (lim_ref: the lanes from two sources on) and
the two kernels alone (len_ref). Usage: summary_split_lengths.py <lengths dir> [tag]"""
import csv
import glob
import re
import statistics
import sys
from collections import defaultdict

folder = sys.argv[1]
tag = sys.argv[2] if len(sys.argv) > 2 else "spl"
NAME = re.compile(r"_(sf\d+|cit-Patents|datagen-[0-9_]+-[a-z]+|graph500-\d+|osm-oberbayern|wiki-Talk|kgs|dota-league)_microbench")
ORDER = ["sf10", "sf30", "sf100", "sf300", "cit-Patents", "wiki-Talk", "kgs", "dota-league", "datagen-7_7-zf",
         "graph500-22", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"]


def load(name):
    times, answers, strategy = defaultdict(list), {}, {}
    for path in glob.glob(f"{folder}/{name}_*_microbench_*.csv"):
        graph = NAME.search(path).group(1)
        for r in csv.DictReader(open(path)):
            key = (graph, int(r["sources"]), r["config"])
            if r["status"] != "ok":
                print("error row:", name, *key, r["status"][:60])
                continue
            times[key].append(float(r["query_s"]))
            answers[key] = (r["reachable_count"], r["total_len"])
            strategy[key] = r["strategy"]
    return {k: statistics.median(v) for k, v in times.items()}, answers, strategy


ref, _, _ = load("len_ref")
lim, lim_answers, _ = load("lim_ref")
new, new_answers, strategies = load(f"{tag}_ref")
print("graph            sources  per source s   lanes s   before s   with the rule s  groups ran as (sample stopped, split limit)"
      "      rule against before")
worst = 1.0
differ = slower = points = 0
for graph in ORDER:
    for sources in sorted({k[1] for k in new if k[0] == graph}):
        key = (graph, sources, "baseline")
        s = strategies[key]
        field = lambda name: (re.search(rf"(?:^|;){name}=([^;]*)", s) or [None, ""])[1]
        ran = f"{field('other_groups_kernel')} ({field('pairs_cost_sample_stopped')}, {field('pairs_cost_split_limit')})"
        before, now = lim.get(key), new[key]
        show = lambda v: f"{v:9.4f}" if v is not None else "        -"
        ratio = "" if before is None else (f"{before / now:5.2f}x faster" if now < before else f"{now / before:5.2f}x slower")
        if before is not None:
            points += 1
            worst = max(worst, now / before)
            slower += now > 1.2 * before
        bad = lim_answers.get(key) is not None and lim_answers[key] != new_answers[key]
        differ += bad
        print(f"{graph:16s} {sources:6d}   {show(ref.get((graph, sources, 'single_source_kernel')))}  "
              f"{show(ref.get((graph, sources, 'multi_source_dedup')))}  {show(before)}   {show(now)}       {ran:42s} "
              f"{ratio}{'  ANSWERS DIFFER' if bad else ''}")
print(f"points: {points}; more than 1.2 times slower than before: {slower}; worst {worst:.2f}x; "
      f"points with different answers: {differ}")
