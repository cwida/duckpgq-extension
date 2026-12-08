#!/usr/bin/env python3
"""The default configuration after the cost rule became the default: per graph and pair count its median, the kernel
it ran the pairs on, and the medians of the per-source kernel and of the lanes measured earlier (the files given
after --times). Usage: summary_default.py <default csv> ... --times <csv> ..."""
import csv
import re
import statistics
import sys
from collections import defaultdict

args = sys.argv[1:]
split = args.index("--times")
own, time_files = args[:split], args[split + 1:]
NAME = re.compile(r"_(sf\d+|cit-Patents|datagen-[0-9_]+-[a-z]+|graph500-\d+|osm-oberbayern|wiki-Talk|kgs|dota-league)_microbench")


def field(strategy, key):
    found = re.search(rf"(?:^|;){key}=([^;]*)", strategy)
    return found.group(1) if found else ""


single, lanes = defaultdict(list), defaultdict(list)
for path in time_files:
    graph = NAME.search(path).group(1)
    for r in csv.DictReader(open(path)):
        if r["status"] != "ok" or r["shape"] != "random_pairs":
            continue
        key = (graph, int(r["pairs"]))
        kernel = field(r["strategy"], "source_group_kernel")
        if r["config"] == "single_source_kernel":
            single[key].append(float(r["query_s"]))
        elif r["config"] == "multi_source_dedup" or (r["config"] in ("baseline", "no_pairs_cost_rule") and kernel == "lane_waves"):
            lanes[key].append(float(r["query_s"]))
times, choice, answers = defaultdict(list), {}, defaultdict(set)
for path in own:
    graph = NAME.search(path).group(1)
    for r in csv.DictReader(open(path)):
        if r["config"] != "baseline" or r["status"] != "ok":
            continue
        key = (graph, int(r["pairs"]))
        times[key].append(float(r["query_s"]))
        s = r["strategy"]
        choice[key] = field(s, "pairs_cost_choice") or field(s, "source_group_kernel")
        if field(s, "source_group_kernel") == "by_group_shape":
            choice[key] += " (split)"
print("graph             pairs   default s   pairs ran on         per source s     lanes s   default against the faster")
wrong = 0
for key in sorted(times):
    mine = statistics.median(times[key])
    s = statistics.median(single[key]) if single.get(key) else None
    l = statistics.median(lanes[key]) if lanes.get(key) else None
    best = min(v for v in (s, l) if v is not None) if (s or l) else None
    verdict = ""
    if best:
        verdict = f"{best / mine:5.2f}x faster" if mine < best else f"{mine / best:5.2f}x slower"
    if s and l:
        faster = "lane_waves" if l < s else "per_source"
        wrong += not choice[key].startswith(faster)
    show = lambda v: f"{v:10.4f}" if v is not None else "         -"
    print(f"{key[0]:16s} {key[1]:6d}  {mine:10.4f}   {choice[key]:20s} {show(s)}  {show(l)}   {verdict}")
print(f"points where the pairs ran on the slower kernel: {wrong}")
