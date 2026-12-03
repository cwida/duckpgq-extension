#!/usr/bin/env python3
"""The kernel of the pairs at 4, 8 and 16 threads (files of tags threads4, threads8, threads16): per thread count,
graph and pair count the medians of the default (the cost rule), of the fixed rule before it and of the per-source
kernel at every count, the kernel the default ran the pairs on, and the default against the faster of the other two.
Usage: summary_threads.py <trial dir>"""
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


wrong = points = 0
for threads in (4, 8, 16):
    times, answers, choice, fixed_kernel, bad = defaultdict(list), defaultdict(set), {}, {}, []
    for path in glob.glob(f"{folder}/threads{threads}_*_microbench_*.csv"):
        graph = NAME.search(path).group(1)
        for r in csv.DictReader(open(path)):
            key = (graph, int(r["pairs"]))
            if r["status"] != "ok":
                bad.append((key, r["config"], r["status"][:30]))
                continue
            times[key + (r["config"],)].append(float(r["query_s"]))
            answers[key].add((r["reachable_count"], r["total_len"]))
            s = r["strategy"]
            if r["config"] == "baseline":
                choice[key] = field(s, "pairs_cost_choice") or field(s, "source_group_kernel")
            elif r["config"] == "no_pairs_cost_rule":
                fixed_kernel[key] = field(s, "source_group_kernel")
    if not times:
        continue
    print(f"== {threads} threads")
    print("  graph             pairs   default s  ran on        fixed rule s  (kernel)     per source s   default against the faster of the two")
    for key in sorted({k[:2] for k in times}):
        med = {c: statistics.median(times[key + (c,)]) if times.get(key + (c,)) else None
               for c in ("baseline", "no_pairs_cost_rule", "single_source_kernel")}
        mine, fixed, single = med["baseline"], med["no_pairs_cost_rule"], med["single_source_kernel"]
        others = [v for v in (fixed, single) if v is not None]
        verdict = ""
        if mine and others:
            best = min(others)
            verdict = f"{best / mine:5.2f}x faster" if mine < best else f"{mine / best:5.2f}x slower"
        if fixed and single and fixed_kernel.get(key) == "lane_waves" and mine:
            faster = "lane_waves" if fixed < single else "per_source"
            points += 1
            wrong += choice.get(key) != faster
        same = "" if len(answers[key]) == 1 else "  ANSWERS DIFFER"
        show = lambda v: f"{v:10.4f}" if v is not None else "         -"
        print(f"  {key[0]:16s} {key[1]:6d}  {show(mine)}  {choice.get(key, ''):12s} {show(fixed)}  {fixed_kernel.get(key, ''):11s} "
              f"{show(single)}   {verdict}{same}")
    for entry in sorted(bad):
        print("  not ok:", entry)
print(f"points with both kernels measured: {points}; the default ran the pairs on the slower one: {wrong}")
