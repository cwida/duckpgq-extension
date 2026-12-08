#!/usr/bin/env bash
""":"
exec python3 "$0" "$@"
"""
# The pairs cost rule between 288 and 512 pairs (tools/run_low_counts.sh): per graph and pair count the medians of
# the per-source kernel (the default below the pairs limit), of the lanes, and of the rule started at 288 groups,
# with the kernel the rule chose; the rule against the faster of the two, and the default against it.
# Usage: summary_low_counts.py <trial dir> [tag of the rule's files]
import csv
import glob
import re
import statistics
import sys
from collections import defaultdict

folder = sys.argv[1]
rule_tag = sys.argv[2] if len(sys.argv) > 2 else "low_rule"  # low_stop: the sample that stops early
NAME = re.compile(r"_(sf\d+|cit-Patents|datagen-[0-9_]+-[a-z]+|graph500-\d+|osm-oberbayern|wiki-Talk|kgs|dota-league)_microbench")
ORDER = ["sf10", "sf30", "sf100", "sf300", "cit-Patents", "wiki-Talk", "kgs", "dota-league", "datagen-7_7-zf",
         "graph500-22", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"]


def field(strategy, key):
    found = re.search(rf"(?:^|;){key}=([^;]*)", strategy)
    return found.group(1) if found else ""


times, answers, choice, lane_kernel = defaultdict(list), defaultdict(set), {}, {}
for tag in ("low_ref", rule_tag):
    for path in glob.glob(f"{folder}/{tag}_*_microbench_*.csv"):
        graph = NAME.search(path).group(1)
        for r in csv.DictReader(open(path)):
            if r["status"] != "ok":
                continue
            key = (graph, int(r["pairs"]))
            s = r["strategy"]
            if tag == rule_tag:
                label = "rule"
                choice[key] = field(s, "pairs_cost_choice") or field(s, "source_group_kernel")
            elif r["config"] == "baseline":
                label = "single"
            else:
                label = "lanes"
                lane_kernel[key] = field(s, "source_group_kernel")
            times[key + (label,)].append(float(r["query_s"]))
            answers[key].add((r["reachable_count"], r["total_len"]))
print("graph             pairs   per source s     lanes s      rule s  rule chose      rule against the faster"
      "   default (per source) against the faster")
wrong = points = 0
worst_rule = worst_default = 1.0
for graph in ORDER:
    for pairs in sorted({p for g, p, _ in times if g == graph}):
        key = (graph, pairs)
        med = {c: statistics.median(times[key + (c,)]) if times.get(key + (c,)) else None for c in ("single", "lanes", "rule")}
        single, lanes, rule = med["single"], med["lanes"], med["rule"]
        lanes_ran = lane_kernel.get(key) == "lane_waves"
        candidates = [v for v in (single, lanes if lanes_ran else None) if v is not None]
        if not candidates or rule is None:
            continue
        best = min(candidates)
        ratio = lambda v: f"{best / v:5.2f}x faster" if v < best else f"{v / best:5.2f}x slower"
        if single and lanes and lanes_ran:
            faster = "lane_waves" if lanes < single else "per_source"
            points += 1
            wrong += choice.get(key, "") != faster
        worst_rule = max(worst_rule, rule / best)
        worst_default = max(worst_default, single / best if single else 1.0)
        show = lambda v: f"{v:10.4f}" if v is not None else "         -"
        same = "" if len(answers[key]) == 1 else "  ANSWERS DIFFER"
        lanes_shown = show(lanes) if lanes_ran else "  (probe) "
        print(f"{graph:16s} {pairs:6d}   {show(single)}  {lanes_shown}  {show(rule)}  {choice.get(key, ''):12s} "
              f"{ratio(rule):>22s}   {ratio(single) if single else '':>22s}{same}")
print(f"points with both kernels measured: {points}; the rule chose the slower one: {wrong}")
print(f"worst case against the faster kernel: rule {worst_rule:.2f}x, default {worst_default:.2f}x")
