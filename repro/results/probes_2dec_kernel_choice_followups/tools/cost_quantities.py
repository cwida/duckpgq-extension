#!/usr/bin/env python3
"""The pairs cost rule's quantities per graph and pair count, from the strategy of runs with pairs_cost_rule on:
mean work and levels of the sampled searches, the graph's size, and R = (256 x mean work) / ((edges + vertices) x
min(mean levels, 256)): the rule runs the lanes when R exceeds its ratio. Beside it T, the measured time of the
per-source kernel over that of the lanes for the same pairs, where both were measured (csv files given after --times;
configurations single_source_kernel, and for the lanes multi_source_dedup or a baseline whose strategy says
lane_waves). The rule is right for a ratio that lies below every R whose T is above 1 and above every R whose T is
below 1. Usage: cost_quantities.py <csv with pairs_cost_rule rows> ... [--times <csv> ...]"""
import csv
import re
import statistics
import sys
from collections import defaultdict

args = sys.argv[1:]
time_files = []
if "--times" in args:
    split = args.index("--times")
    args, time_files = args[:split], args[split + 1:]


def field(strategy, key):
    found = re.search(rf"(?:^|;){key}=([^;]*)", strategy)
    return found.group(1) if found else ""


def graph_of(row, path):
    name = path.split("/")[-1]
    found = re.search(r"_(sf\d+|cit-Patents|datagen-[0-9_]+-[a-z]+|graph500-\d+|osm-oberbayern|wiki-Talk|kgs|dota-league)_microbench", name)
    return found.group(1) if found else name[:30]


single, lanes = defaultdict(list), defaultdict(list)
for path in time_files:
    for r in csv.DictReader(open(path)):
        if r["status"] != "ok" or r["shape"] != "random_pairs":
            continue
        key = (graph_of(r, path), int(r["pairs"]))
        if r["config"] == "single_source_kernel":
            single[key].append(float(r["query_s"]))
        elif r["config"] == "multi_source_dedup" or (
                r["config"] == "baseline" and field(r["strategy"], "source_group_kernel") == "lane_waves"):
            lanes[key].append(float(r["query_s"]))

print("graph             pairs   mean work  mean levels        edges    vertices          R   rule at 100%   chosen s"
      "   per source s    lanes s      T   faster")
bounds = {"lanes": [], "single": []}
for path in args:
    rows = defaultdict(list)
    for r in csv.DictReader(open(path)):
        if r["config"] == "pairs_cost_rule" and r["status"] == "ok" and field(r["strategy"], "pairs_cost_sample"):
            rows[int(r["pairs"])].append(r)
    for pairs in sorted(rows):
        r = rows[pairs][-1]
        s = r["strategy"]
        sample = float(field(s, "pairs_cost_sample"))
        work = float(field(s, "pairs_cost_sample_work")) / sample
        levels = float(field(s, "pairs_cost_sample_levels")) / sample
        edges, vertices = float(field(s, "pairs_cost_edges")), float(field(s, "pairs_cost_vertices"))
        ratio = 256 * work / ((edges + vertices) * max(1.0, min(256.0, levels)))
        graph = graph_of(r, path)
        chosen = statistics.median(float(x["query_s"]) for x in rows[pairs])
        t_single = statistics.median(single[(graph, pairs)]) if single.get((graph, pairs)) else None
        t_lanes = statistics.median(lanes[(graph, pairs)]) if lanes.get((graph, pairs)) else None
        measured = ""
        if t_single and t_lanes:
            t = t_single / t_lanes
            faster = "lanes" if t > 1 else "per source"
            bounds["lanes" if t > 1 else "single"].append((ratio, graph, pairs))
            measured = f"   {t_single:10.4f} {t_lanes:10.4f} {t:6.2f}   {faster}"
        print(f"{graph:16s} {pairs:6d}  {work:10.0f}  {levels:11.1f}  {edges:11.0f} {vertices:11.0f}  {ratio:9.4f}   "
              f"{field(s, 'pairs_cost_choice'):12s} {chosen:10.4f}{measured}")
if bounds["lanes"] and bounds["single"]:
    low, high = max(bounds["single"]), min(bounds["lanes"])
    print(f"largest R where per source is faster: {low[0]:.4f} ({low[1]}, {low[2]} pairs); "
          f"smallest R where the lanes are faster: {high[0]:.4f} ({high[1]}, {high[2]} pairs)")
    print("separable by one ratio" if low[0] < high[0] else "NOT separable by one ratio")
