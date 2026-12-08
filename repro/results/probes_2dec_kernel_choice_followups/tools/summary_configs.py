#!/usr/bin/env python3
"""Medians per graph and pair count of every configuration in the files of one tag, the peak resident memory of the
configuration named last, that configuration against the fixed rule (baseline; from the first run, tag trial, where
the tag's files have none) and against the per-source kernel. Answers compared across the configurations.
Usage: summary_configs.py <trial dir> <tag> <configuration>"""
import csv
import glob
import statistics
import sys
from collections import defaultdict

folder, tag, subject = sys.argv[1], sys.argv[2], sys.argv[3]
mismatches = 0


def ratio(new, old):
    return f"{old / new:6.2f}x faster" if new < old else f"{new / old:6.2f}x slower"


for graph in ("sf10", "sf100", "sf300", "cit-Patents", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"):
    times, answers, rss, own_configs = defaultdict(list), defaultdict(set), defaultdict(list), set()
    paths = glob.glob(f"{folder}/{tag}_{graph}_microbench_*.csv") + glob.glob(f"{folder}/trial_{graph}_microbench_*.csv")
    for path in paths:
        own = path.split("/")[-1].startswith(tag + "_")
        for r in csv.DictReader(open(path)):
            if own:
                own_configs.add(r["config"])
            elif r["config"] in own_configs or r["config"] != "baseline":
                continue
            point = int(r["pairs"])
            if r["status"] == "ok":
                times[(point, r["config"])].append(float(r["query_s"]))
                answers[point].add((r["reachable_count"], r["total_len"]))
                if r.get("peak_rss_mib"):
                    rss[(point, r["config"])].append(float(r["peak_rss_mib"]))
            else:
                print("  not ok:", graph, point, r["config"], r["status"][:40])
    points = sorted({p for p, _ in times})
    if not points:
        continue
    note = "" if "baseline" in own_configs else " (fixed rule from the first run)"
    print(f"== {graph}{note}")
    print(f"    pairs  fixed rule s  per source s  {subject:>16s} s   against the fixed rule   against per source"
          f"   peak RSS MiB: fixed rule / per source / {subject}")
    for point in points:
        med = {c: statistics.median(times[(point, c)]) if times.get((point, c)) else None
               for c in ("baseline", "single_source_kernel", subject)}
        fixed, single, mine = med["baseline"], med["single_source_kernel"], med[subject]
        peak = [f"{max(rss[(point, c)]):8.0f}" if rss.get((point, c)) else "       -"
                for c in ("baseline", "single_source_kernel", subject)]
        same = "" if len(answers[point]) == 1 else "  ANSWERS DIFFER"
        mismatches += len(answers[point]) != 1

        def show(value):
            return f"{value:10.4f}" if value is not None else "         -"

        print(f"  {point:7d}  {show(fixed)}    {show(single)}    {show(mine)}       "
              f"{ratio(mine, fixed) if mine and fixed else '-':>18}   {ratio(mine, single) if mine and single else '-':>18}"
              f"   {' /'.join(peak)}{same}")
print(f"points with different answers: {mismatches}")
