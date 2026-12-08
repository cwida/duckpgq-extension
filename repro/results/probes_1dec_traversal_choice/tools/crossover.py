#!/usr/bin/env python3
"""Measurement A: per graph and shape, the median of the single-source kernel and of the lanes per distinct source by
k, and the smallest k from which the lanes stay faster. Usage: crossover.py <A csv or .out log> ..."""
import csv
import re
import statistics
import sys
from collections import defaultdict

LINE = re.compile(r"^\s+(\S+)\s+(random_pairs|multi_source|all_pairs)\s+pairs=(\S*)\s+sources=(\S*)\s+repeat \d+:\s+([\d.]+)s (\S+)")
SHAPES = {"random_pairs": "random pairs (k pairs)", "all_pairs": "k sources x 200 destinations",
          "multi_source": "k sources x all"}
for path in sys.argv[1:]:
    samples, bad = defaultdict(list), set()
    if path.endswith(".csv"):
        for r in csv.DictReader(open(path)):
            k = int(r["sources"] or r["pairs"])
            if r["status"] == "ok":
                samples[(r["shape"], k, r["config"])].append(float(r["query_s"]))
            else:
                bad.add((r["shape"], k, r["config"]))
    else:
        for line in open(path):
            m = LINE.match(line)
            if m:
                config, shape, pairs, sources, seconds, answer = m.groups()
                k = int(sources or pairs)
                if "/" in answer:
                    samples[(shape, k, config)].append(float(seconds))
                else:
                    bad.add((shape, k, config))
    print(f"== {path.split('/')[-1]}")
    for shape, title in SHAPES.items():
        ks = sorted({k for (s, k, _) in list(samples) + list(bad) if s == shape})
        if not ks:
            continue
        print(f"  {title}")
        print("       k   single-source   lanes/source    lane/pair   lanes against single-source")
        faster = []
        for k in ks:
            cell = {}
            for config in ("single_source_kernel", "multi_source_dedup", "lane_per_pair"):
                values = samples.get((shape, k, config))
                cell[config] = statistics.median(values) if values else None
            single, lanes = cell["single_source_kernel"], cell["multi_source_dedup"]
            if single and lanes:
                verdict = f"{single / lanes:.2f}x faster" if lanes < single else f"{lanes / single:.2f}x slower"
                faster.append((k, lanes < single))
            else:
                verdict = "lanes only" if lanes else ("single-source only" if single else "neither")
                faster.append((k, bool(lanes) and not single))

            def show(value):
                return f"{value:12.4f}" if value is not None else "     timeout"

            print(f"  {k:6d}  {show(single)}   {show(lanes)} {show(cell['lane_per_pair'])}   {verdict}")
        crossover = None
        for idx, (k, _) in enumerate(faster):
            if all(f for _, f in faster[idx:]):
                crossover = k
                break
        print(f"  -> lanes faster from k = {crossover}" if crossover is not None
              else "  -> the lanes are not faster at any k measured")
