#!/usr/bin/env bash
""":"
exec python3 "$0" "$@"
"""
# Sources with several destinations after 8 Dec. Two tables from the files of tools/run_lengths.sh and
# tools/run_single_directory.sh in <lengths dir>:
#  1. k sources x 200 destinations: the default before (len_ref baseline: per source up to 8 sources), the two
#     kernels alone (len_ref), and the default now (lim_ref baseline: the lanes from two sources on, unless the probe
#     finds a deep graph), each against the faster kernel.
#  2. the per-source kernel with the index's directory in its sparse levels (sdir_on) against without (sdir_off).
# Usage: summary_limit.py <lengths dir>
import csv
import glob
import re
import statistics
import sys
from collections import defaultdict

folder = sys.argv[1]
NAME = re.compile(r"_(sf\d+|cit-Patents|datagen-[0-9_]+-[a-z]+|graph500-\d+|osm-oberbayern|wiki-Talk|kgs|dota-league)_microbench")
ORDER = ["sf10", "sf30", "sf100", "sf300", "cit-Patents", "wiki-Talk", "kgs", "dota-league", "datagen-7_7-zf",
         "graph500-22", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"]


def field(strategy, key):
    found = re.search(rf"(?:^|;){key}=([^;]*)", strategy)
    return found.group(1) if found else ""


def load(tag):
    times, answers, kernel, errors = defaultdict(list), defaultdict(set), {}, []
    for path in glob.glob(f"{folder}/{tag}_*_microbench_*.csv"):
        graph = NAME.search(path).group(1)
        for r in csv.DictReader(open(path)):
            key = (graph, r["shape"], int(r["sources"]), r["config"])
            if r["status"] != "ok":
                errors.append((tag,) + key + (r["status"],))
                continue
            times[key].append(float(r["query_s"]))
            answers[key[:3]].add((r["reachable_count"], r["total_len"]))
            kernel[key] = field(r["strategy"], "source_group_kernel")
    return {k: statistics.median(v) for k, v in times.items()}, answers, kernel, errors


ref, ref_answers, _, ref_errors = load("len_ref")
lim, lim_answers, lim_kernel, lim_errors = load("lim_ref")
print("1. k sources x 200 destinations")
print("graph             sources   per source s     lanes s    before s       now s  now runs      "
      "before against the faster     now against the faster")
worst_before = worst_now = 1.0
points = differ = 0
for graph in ORDER:
    for sources in sorted({k[2] for k in lim if k[0] == graph}):
        point = (graph, "all_pairs", sources)
        single, lanes = ref.get(point + ("single_source_kernel",)), ref.get(point + ("multi_source_dedup",))
        before, now = ref.get(point + ("baseline",)), lim.get(point + ("baseline",))
        candidates = [v for v in (single, lanes) if v is not None]
        show = lambda v: f"{v:10.4f}" if v is not None else "         -"
        best = min(candidates) if candidates else None
        ratio = lambda v: "" if v is None or best is None else (
            f"{best / v:5.2f}x faster" if v < best else f"{v / best:5.2f}x slower")
        if best is not None:
            points += 1
            worst_now = max(worst_now, now / best)
            worst_before = max(worst_before, before / best)
        answers = ref_answers.get(point, set()) | lim_answers.get(point, set())
        differ += len(answers) > 1
        print(f"{graph:16s} {sources:7d}    {show(single)}  {show(lanes)}  {show(before)}  {show(now)}  "
              f"{lim_kernel.get(point + ('baseline',), ''):12s} {ratio(before):>22s}   {ratio(now):>22s}"
              f"{'  ANSWERS DIFFER' if len(answers) > 1 else ''}")
print(f"points with both kernels measured: {points}; worst case against the faster kernel: before {worst_before:.2f}x, "
      f"now {worst_now:.2f}x; points with different answers: {differ}")

on, on_answers, _, on_errors = load("sdir_on")
off, off_answers, _, off_errors = load("sdir_off")
print()
print("2. per-source kernel: the index's directory in the sparse levels of a search from the source")
print("graph             shape          sources   without s      with s   with against without")
for graph in ORDER:
    for key in sorted(k for k in on if k[0] == graph):
        if key not in off:
            continue
        a, b = off[key], on[key]
        ratio = f"{a / b:5.2f}x faster" if b < a else f"{b / a:5.2f}x slower"
        same = "" if on_answers[key[:3]] == off_answers[key[:3]] and len(on_answers[key[:3]]) == 1 else "  ANSWERS DIFFER"
        print(f"{graph:16s}  {key[1]:12s} {key[2]:7d}  {a:10.4f}  {b:10.4f}   {ratio}{same}")
for error in ref_errors + lim_errors + on_errors + off_errors:
    print("error row:", *error)
