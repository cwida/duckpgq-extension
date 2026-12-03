#!/usr/bin/env python3
"""The default configuration of two runs side by side: per graph and pair count the medians of the files of tag A
and of tag B, B against A, the kernel the pairs ran on in B, and whether the answers are the same.
Usage: compare_tags.py <trial dir> <tag A> <tag B> [config]"""
import csv
import glob
import re
import statistics
import sys
from collections import defaultdict

folder, tag_a, tag_b = sys.argv[1], sys.argv[2], sys.argv[3]
config = sys.argv[4] if len(sys.argv) > 4 else "baseline"
NAME = re.compile(r"_(sf\d+|cit-Patents|datagen-[0-9_]+-[a-z]+|graph500-\d+|osm-oberbayern|wiki-Talk|kgs|dota-league)_microbench")
ORDER = ["sf10", "sf30", "sf100", "sf300", "cit-Patents", "wiki-Talk", "kgs", "dota-league", "datagen-7_7-zf",
         "graph500-22", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"]


def field(strategy, key):
    found = re.search(rf"(?:^|;){key}=([^;]*)", strategy)
    return found.group(1) if found else ""


times, answers, kernel = defaultdict(list), defaultdict(set), {}
for tag in (tag_a, tag_b):
    for path in glob.glob(f"{folder}/{tag}_*_microbench_*.csv"):
        graph = NAME.search(path).group(1)
        for r in csv.DictReader(open(path)):
            if r["config"] != config or r["status"] != "ok":
                continue
            key = (graph, int(r["pairs"]))
            times[key + (tag,)].append(float(r["query_s"]))
            answers[key].add((r["reachable_count"], r["total_len"]))
            if tag == tag_b:
                s = r["strategy"]
                kernel[key] = field(s, "pairs_cost_choice") or field(s, "source_group_kernel")
print(f"graph             pairs   {tag_a:>10s} s  {tag_b:>10s} s   {tag_b} against {tag_a}   pairs ran on")
differ = 0
for graph in ORDER:
    for pairs in sorted({p for g, p, _ in times if g == graph}):
        a, b = times.get((graph, pairs, tag_a)), times.get((graph, pairs, tag_b))
        if not a or not b:
            continue
        a, b = statistics.median(a), statistics.median(b)
        verdict = f"{a / b:5.2f}x faster" if b < a else f"{b / a:5.2f}x slower"
        same = "" if len(answers[(graph, pairs)]) == 1 else "  ANSWERS DIFFER"
        differ += len(answers[(graph, pairs)]) != 1
        print(f"{graph:16s} {pairs:6d}   {a:10.4f}    {b:10.4f}   {verdict:>18s}   {kernel.get((graph, pairs), '')}{same}")
print(f"points with different answers: {differ}")
