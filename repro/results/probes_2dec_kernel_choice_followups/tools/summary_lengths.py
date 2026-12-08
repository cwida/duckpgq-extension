#!/usr/bin/env bash
""":"
exec python3 "$0" "$@"
"""
# The lengths cost rule (tools/run_lengths.sh): per graph and source count the medians of the default (per source up
# to 8 sources, lanes above unless the probe finds a deep graph), of the per-source kernel alone, of the lanes alone
# and of the rule, with the kernel the rule chose; the rule and the default against the faster of the two kernels.
# Usage: summary_lengths.py <lengths dir> [tag prefix, default len_]
import csv
import glob
import re
import statistics
import sys
from collections import defaultdict

folder = sys.argv[1]
tag = sys.argv[2] if len(sys.argv) > 2 else "len_"
NAME = re.compile(r"_(sf\d+|cit-Patents|datagen-[0-9_]+-[a-z]+|graph500-\d+|osm-oberbayern|wiki-Talk|kgs|dota-league)_microbench")
ORDER = ["sf10", "sf30", "sf100", "sf300", "cit-Patents", "wiki-Talk", "kgs", "dota-league", "datagen-7_7-zf",
         "graph500-22", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"]


def field(strategy, key):
    found = re.search(rf"(?:^|;){key}=([^;]*)", strategy)
    return found.group(1) if found else ""


times, answers, chose, default_kernel, errors = defaultdict(list), defaultdict(set), {}, {}, []
for kind in ("ref", "rule"):
    for path in glob.glob(f"{folder}/{tag}{kind}_*_microbench_*.csv"):
        graph = NAME.search(path).group(1)
        for r in csv.DictReader(open(path)):
            key = (graph, int(r["sources"]))
            if r["status"] != "ok":
                errors.append((graph, r["sources"], kind, r["config"], r["status"]))
                continue
            s = r["strategy"]
            if r["config"] == "single_source_kernel":
                label = "single"
            elif r["config"] == "multi_source_dedup":
                label = "lanes"
            elif kind == "rule":
                label = "rule"
                stopped = field(s, "lengths_cost_sample_stopped")
                chose[key] = (field(s, "lengths_cost_choice") or field(s, "source_group_kernel")) + \
                    (" (stopped)" if stopped not in ("", "0") else "") + \
                    (" (switched)" if field(s, "lengths_cost_switched") not in ("", "0") else "")
            else:
                label = "default"
                default_kernel[key] = field(s, "source_group_kernel")
            times[key + (label,)].append(float(r["query_s"]))
            answers[key].add((r["reachable_count"], r["total_len"]))
print("graph             sources   default s  per source s     lanes s      rule s  rule chose               "
      "rule against the faster   default against the faster")
wrong = points = differ = 0
worst_rule = worst_default = 1.0
for graph in ORDER:
    for sources in sorted({k for g, k, _ in times if g == graph}):
        key = (graph, sources)
        med = {c: statistics.median(times[key + (c,)]) if times.get(key + (c,)) else None
               for c in ("default", "single", "lanes", "rule")}
        candidates = [v for v in (med["single"], med["lanes"]) if v is not None]
        if not candidates or med["rule"] is None:
            continue
        best = min(candidates)
        ratio = lambda v: "" if v is None else (f"{best / v:5.2f}x faster" if v < best else f"{v / best:5.2f}x slower")
        show = lambda v: f"{v:10.4f}" if v is not None else "         -"
        if med["single"] is not None and med["lanes"] is not None:
            faster = "lane_waves" if med["lanes"] < med["single"] else "per_source"
            points += 1
            wrong += not chose.get(key, "").startswith(faster)
            worst_rule = max(worst_rule, med["rule"] / best)
            if med["default"] is not None:
                worst_default = max(worst_default, med["default"] / best)
        same = "" if len(answers[key]) == 1 else "  ANSWERS DIFFER"
        differ += len(answers[key]) != 1
        print(f"{graph:16s} {sources:7d}  {show(med['default'])}    {show(med['single'])}  {show(med['lanes'])}  "
              f"{show(med['rule'])}  {chose.get(key, ''):24s} {ratio(med['rule']):>22s}   {ratio(med['default']):>22s}{same}")
print(f"points with both kernels measured: {points}; the rule chose the slower one: {wrong}")
print(f"worst case against the faster kernel (those points): rule {worst_rule:.2f}x, default {worst_default:.2f}x")
print(f"points with different answers: {differ}")
for error in errors:
    print("error row:", *error)
