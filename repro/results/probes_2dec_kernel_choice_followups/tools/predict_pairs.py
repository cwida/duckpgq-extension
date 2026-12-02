#!/usr/bin/env python3
"""Item 3, offline: would the cost of a sample of single-source searches and of one wave of lanes predict the faster
kernel of a random-pairs query? Input: the forced-kernel medians of measurement A (probes_1dec_traversal_choice/A).
Estimate for n pairs: single-source = S(sample) * n / sample, lanes = L(256) * ceil(n / 256); the rule takes the
smaller. Printed per graph and n: both medians, the faster kernel, the rule's choice, what the choice costs against
the faster kernel, and the same for the rule in the code (single-source to 512 pairs, lanes above).
Usage: predict_pairs.py [--sample 64] <A csv> ..."""
import csv
import math
import statistics
import sys
from collections import defaultdict

args = sys.argv[1:]
sample = 64
if args[0] == "--sample":
    sample = int(args[1])
    args = args[2:]
for path in args:
    times = defaultdict(list)
    for r in csv.DictReader(open(path)):
        if r["shape"] == "random_pairs" and r["status"] == "ok":
            times[(int(r["pairs"]), r["config"])].append(float(r["query_s"]))
    med = {k: statistics.median(v) for k, v in times.items()}
    counts = sorted({n for n, _ in med})
    s_sample, l_wave = med.get((sample, "single_source_kernel")), med.get((256, "multi_source_dedup"))
    print(f"== {path.split('/')[-1].split('_microbench')[0]}: S({sample}) = {s_sample}, L(256) = {l_wave}")
    if s_sample is None or l_wave is None:
        continue
    print("        n   single-source       lanes   faster   cost rule   its loss   limit 512   its loss")
    for n in counts:
        single, lanes = med.get((n, "single_source_kernel")), med.get((n, "multi_source_dedup"))
        if n <= sample or single is None or lanes is None:
            continue
        best = min(single, lanes)
        faster = "lanes" if lanes < single else "single"
        choice = "lanes" if l_wave * math.ceil(n / 256) < s_sample * n / sample else "single"
        limit = "lanes" if n > 512 else "single"

        def loss(kernel):
            return (lanes if kernel == "lanes" else single) / best

        print(f"  {n:7d}   {single:11.4f}  {lanes:10.4f}   {faster:6s}   {choice:9s}   {loss(choice):7.2f}x   "
              f"{limit:9s}   {loss(limit):7.2f}x")
