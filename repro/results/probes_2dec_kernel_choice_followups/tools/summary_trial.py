#!/usr/bin/env python3
"""Item 3: medians per graph and pair count of the fixed rule (baseline), the pairs trial and the per-source kernel
at every count; what the trial chose and measured (from the strategy of its last repeat); the trial against the
fixed rule and against the faster of the fixed rule and the per-source kernel. Answers compared across the
configurations. Usage: summary_trial.py <trial dir> [tag]"""
import csv
import glob
import re
import statistics
import sys
from collections import defaultdict

folder = sys.argv[1]
tag = sys.argv[2] if len(sys.argv) > 2 else "trial"
mismatches = 0


def field(strategy, key):
    found = re.search(rf"(?:^|;){key}=([^;]*)", strategy)
    return found.group(1) if found else ""


def ratio(new, old):
    return f"{old / new:6.2f}x faster" if new < old else f"{new / old:6.2f}x slower"


for graph in ("sf10", "sf100", "sf300", "cit-Patents", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"):
    times, answers, strategy, bad = defaultdict(list), defaultdict(set), {}, []
    # A variant's files come first; the configurations they lack (the per-source kernel, for most the fixed rule)
    # come from the first run
    paths = glob.glob(f"{folder}/{tag}_{graph}_microbench_*.csv")
    if tag != "trial":
        paths += glob.glob(f"{folder}/trial_{graph}_microbench_*.csv")
    own_configs = set()
    for path in paths:
        own = path.split("/")[-1].startswith(tag + "_")
        for r in csv.DictReader(open(path)):
            if own:
                own_configs.add(r["config"])
            elif r["config"] in own_configs:
                continue
            point = int(r["pairs"])
            if r["status"] == "ok":
                times[(point, r["config"])].append(float(r["query_s"]))
                answers[point].add((r["reachable_count"], r["total_len"]))
                strategy[(point, r["config"])] = r["strategy"]
            else:
                bad.append((point, r["config"], r["status"][:40]))
    points = sorted({p for p, _ in times})
    if not points:
        continue
    print(f"== {graph}")
    print("    pairs  fixed rule s  (kernel)      trial s  (choice)    per source s   trial against fixed rule"
          "   against the faster   sample ms  budget ms  wave ms (or: budget, wave in thread ms, wave ms)")
    for point in points:
        med = {c: statistics.median(times[(point, c)]) if times.get((point, c)) else None
               for c in ("baseline", "pairs_trial", "single_source_kernel")}
        fixed, trial, single = med["baseline"], med["pairs_trial"], med["single_source_kernel"]
        kernel = field(strategy.get((point, "baseline"), ""), "source_group_kernel")
        trial_strategy = strategy.get((point, "pairs_trial"), "")
        choice = field(trial_strategy, "pairs_trial_choice") or field(trial_strategy, "source_group_kernel")
        # The first run's budget is wall time (pairs_trial_budget_us); later ones are thread time, with the wave's
        micros = [field(trial_strategy, f"pairs_trial_{k}_us") for k in ("sample", "budget", "wave")]
        if field(trial_strategy, "pairs_trial_budget_thread_us"):
            micros = [field(trial_strategy, f"pairs_trial_{k}_us")
                      for k in ("sample", "budget_thread", "wave_thread", "wave")]
        shown = "  ".join(f"{int(m) / 1000:9.1f}" if m else "        -" for m in micros)
        same = "" if len(answers[point]) == 1 else "  ANSWERS DIFFER"
        mismatches += len(answers[point]) != 1
        best = min(v for v in (fixed, single) if v is not None) if (fixed or single) else None

        def show(value):
            return f"{value:10.4f}" if value is not None else "         -"

        print(f"  {point:7d}  {show(fixed)}  {kernel:11s} {show(trial)}  {choice:11s} {show(single)}   "
              f"{ratio(trial, fixed) if trial and fixed else '-':>22}   {ratio(trial, best) if trial and best else '-':>18}   "
              f"{shown}{same}")
    for entry in sorted(bad):
        print("  not ok:", entry)
print(f"points with different answers: {mismatches}")
