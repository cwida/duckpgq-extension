#!/usr/bin/env python3
"""Measurement D: the verdicts of the deep-graph rule from the epoch statistic and from the per-query probe, the
time of the statistic's run, CREATE INDEX and fold times. Usage, from the worktree root: summary_d.py"""
import csv
import glob
import os
import re
import statistics

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def strategy(text):
    return dict(item.split("=", 1) for item in text.replace("strategy=", "").split(";") if "=" in item)


def millis(text):
    return f"{int(text) / 1000:.2f} ms" if text.isdigit() else "-"


print("== verdicts (1024 pairs and 128 sources x all; limit 16 for every shape, partition limit off)")
for graph in ("sf10", "sf100", "sf300", "cit-Patents", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"):
    cells = {}
    for source in ("epoch", "query"):
        for path in glob.glob(f"{HERE}/D/D_verdict_{graph}_{source}_microbench_*.csv"):
            for r in csv.DictReader(open(path)):
                s = strategy(r["strategy"])
                cells[(source, r["shape"])] = {
                    "verdict": s.get("shape_probe", "-"), "outcomes": s.get("shape_probe_outcomes", "-"),
                    "levels": s.get("shape_probe_median_levels", s.get("shape_probe_max_levels", "-")),
                    "us": s.get("shape_probe_epoch_us", s.get("shape_probe_us", "-")),
                    "kernel": s.get("source_group_kernel", "-"), "answer": (r["reachable_count"], r["total_len"])}
    blank = {"verdict": "-", "outcomes": "-", "levels": "-", "us": "-", "kernel": "-", "answer": None}
    e = cells.get(("epoch", "random_pairs"), blank)
    qp = cells.get(("query", "random_pairs"), blank)
    qs = cells.get(("query", "multi_source"), blank)
    same = all(cells.get(("epoch", shape), blank)["answer"] == cells.get(("query", shape), blank)["answer"]
               for shape in ("random_pairs", "multi_source"))
    print(f"  {graph:15s} epoch: {e['verdict']:8s} {e['outcomes']:30s} median levels {e['levels']:>2s}, run {millis(e['us']):>9s} | "
          f"query probe, pairs: {qp['verdict']:8s} {qp['outcomes']:27s} {millis(qp['us']):>8s}; sources: {qs['verdict']:8s} "
          f"{qs['outcomes']:27s} | answers {'same' if same else 'DIFFER'}")
for path in glob.glob(f"{HERE}/D/germany/timings.csv"):
    for r in csv.reader(open(path)):
        if r and r[0].startswith("traversal-choice-verdict"):
            s = strategy(r[10] if len(r) > 10 else "")
            print(f"  germany, {r[0].rsplit('-', 1)[-1]:5s}: {s.get('shape_probe', '-')} {s.get('shape_probe_outcomes', '-')}, levels "
                  f"{s.get('shape_probe_median_levels', s.get('shape_probe_max_levels', '-'))}, run "
                  f"{millis(s.get('shape_probe_epoch_us', s.get('shape_probe_us', '-')))}, kernel {s.get('source_group_kernel', '-')}, "
                  f"100 pairs {float(r[8]):.1f} s, answer {r[9]}")
print("== CREATE INDEX, seconds, three repeats (fixed-costs)")
for graph in ("sf300", "graph500-24"):
    for side in ("rc14", "branch"):
        for path in glob.glob(f"{HERE}/D/D_create_{graph}_{side}_fixed_costs_*.csv"):
            values = [float(r["seconds"]) for r in csv.DictReader(open(path)) if r["measure"].startswith("index_build")]
            print(f"  {graph:12s} {side:6s} {' '.join(f'{v:.3f}' for v in values)}   median {statistics.median(values):.3f}")
print("== fold of 20,000 inserted edges, seconds (CLI timer), three repeats")
for graph in ("sf300", "graph500-24"):
    for side in ("rc14", "branch"):
        values, notes = [], set()
        for path in sorted(glob.glob(f"{HERE}/D/fold_{graph}_{side}_*.out")):
            text = open(path).read()
            m = re.search(r"Run Time \(s\): real ([\d.]+)", text)
            if m:
                values.append(float(m.group(1)))
            f = re.search(r"fold_stats=(\S+)", text)
            if f:
                notes.add(";".join(x for x in f.group(1).split(";")
                                   if x.split("=")[0] in ("folds", "merge_folds", "last_fold_rebuilt", "last_fold_partitions")))
            if "Error" in text:
                notes.add("ERROR in " + os.path.basename(path))
        if values:
            print(f"  {graph:12s} {side:6s} {' '.join(f'{v:.3f}' for v in values)}   median {statistics.median(values):.3f}   "
                  f"{' | '.join(sorted(notes))}")
