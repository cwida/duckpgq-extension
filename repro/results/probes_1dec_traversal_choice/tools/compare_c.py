#!/usr/bin/env python3
"""Measurement C: per graph and point the median of the rc14 binary, of the branch with its defaults and of the branch
with the deep-graph probe off; the answers of the three against each other and against the rows of the rc14 sweep in
repro/results (duckpgq_index, notes "repro 3025ab1b"). Usage, from the worktree root: compare_c.py [graph ...]"""
import csv
import glob
import os
import statistics
import sys
from collections import defaultdict

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
GRAPHS = sys.argv[1:] or ["sf10", "sf100", "sf300", "cit-Patents", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"]


def archive_dir(graph):
    return graph if graph.startswith("sf") else "graphalytics_" + graph.replace("-", "_")


def read(pattern, want_config=None):
    samples, answers, kernels = defaultdict(list), defaultdict(set), {}
    for path in sorted(glob.glob(pattern)):
        for r in csv.DictReader(open(path)):
            if want_config and r["config"] != want_config:
                continue
            key = ("pairs" if r["shape"] == "random_pairs" else "sources", int(r["pairs"] or r["sources"]))
            if r["status"] == "ok":
                samples[key].append(float(r["query_s"]))
                answers[key].add((r["reachable_count"], r["total_len"]))
                strategy = dict(item.split("=", 1) for item in r.get("strategy", "").replace("strategy=", "").split(";") if "=" in item)
                kernels[key] = (strategy.get("source_group_kernel", "-").replace("lane_waves", "lanes").replace("per_source", "single")
                                + ("+probe:" + strategy["shape_probe"] if "shape_probe" in strategy else ""))
            else:
                answers[key].add(r["status"][:20])
    return samples, answers, kernels


def sweep_answers(graph):
    answers = defaultdict(set)
    for path in glob.glob(f"{ROOT}/repro/results/{archive_dir(graph)}/sweep_pairs_*.csv"):
        for r in csv.DictReader(open(path)):
            if r["system"] == "duckpgq_index" and "repro 3025ab1b" in r["benchmark_notes"] and r["status"] == "ok":
                key = ("pairs" if r["shape"] == "random_pairs" else "sources", int(r["pairs"] or r["sources"]))
                answers[key].add((r["reachable_count"], r["total_len"]))
    return answers


mismatches = 0
probe_matters = []
for graph in GRAPHS:
    rc14 = read(f"{HERE}/C/C_{graph}_rc14_microbench_*.csv", "baseline")
    branch = read(f"{HERE}/C/C_{graph}_branch_microbench_*.csv", "baseline")
    no_probe = read(f"{HERE}/C/C_{graph}_branch_microbench_*.csv", "no_shape_probe")
    sweep = sweep_answers(graph)
    if not rc14[0] and not branch[0]:
        continue
    print(f"== {graph}")
    print("  shape    count      rc14    branch            probe off  kernel on the branch (probe off)        answers")
    for key in sorted(set(rc14[0]) | set(branch[0]) | set(no_probe[0]) | set(rc14[1]) | set(branch[1])):
        def med(side):
            values = side[0].get(key)
            return statistics.median(values) if values else None

        a, b, c = med(rc14), med(branch), med(no_probe)
        ratio = "" if not (a and b) else (f"{a / b:5.2f}x faster" if b <= a else f"{b / a:5.2f}x slower")
        probe = "" if not (b and c) else (f"{c / b:5.2f}x faster with probe" if b < c else f"{b / c:5.2f}x slower with probe")
        if b and c and c > 1.1 * b:
            probe_matters.append((graph, key, b, c))
        seen = [side[1].get(key, set()) for side in (rc14, branch, no_probe)]
        ok_answers = {x for s in seen for x in s if isinstance(x, tuple)}
        verdict = "same" if len(ok_answers) == 1 else ("DIFFER" if len(ok_answers) > 1 else "none")
        if key in sweep:
            verdict += ", = sweep" if sweep[key] == ok_answers else ", NOT the sweep's"
            mismatches += sweep[key] != ok_answers
        mismatches += len(ok_answers) > 1

        def show(value):
            return f"{value:9.4f}" if value is not None else "  timeout"

        print(f"  {key[0]:7s} {key[1]:6d} {show(a)} {show(b)} {ratio:14s} {show(c)}  {branch[2].get(key, '-'):20s} "
              f"({no_probe[2].get(key, '-'):6s}) {probe:26s} {verdict}")
print(f"points whose answers differ between the binaries or from the sweep: {mismatches}")
print("points more than a tenth faster with the probe than without:", "none" if not probe_matters else "")
for graph, key, b, c in probe_matters:
    print(f"  {graph} {key[1]} {key[0]}: {b:.4f} s with the probe, {c:.4f} s without ({c / b:.2f}x)")
for sf in (100, 300):
    sides = {}
    for side in ("rc14", "branch"):
        per = defaultdict(list)
        for path in glob.glob(f"{HERE}/C/C_ldbc_sf{sf}_{side}_ldbc_queries_*.csv"):
            for r in csv.DictReader(open(path)):
                if r["status"] == "ok":
                    per[(r["query"], r["param_index"])].append((float(r["query_s"]), r["reachable_count"], r.get("total_len", "")))
        sides[side] = per
    if not sides["rc14"] and not sides["branch"]:
        continue
    print(f"== LDBC queries SF{sf}: median per parameter set (rc14 / branch), then the median over the sets")
    for query in ("ic13", "bi19", "bi20"):
        cells, a_all, b_all, same = [], [], [], True
        for key in sorted(k for k in set(sides["rc14"]) | set(sides["branch"]) if k[0] == query):
            a = statistics.median(v[0] for v in sides["rc14"][key]) if sides["rc14"].get(key) else None
            b = statistics.median(v[0] for v in sides["branch"][key]) if sides["branch"].get(key) else None
            same &= {v[1:] for v in sides["rc14"].get(key, [])} == {v[1:] for v in sides["branch"].get(key, [])}
            cells.append(f"{a:.3f}/{b:.3f}" if a is not None and b is not None else "-")
            if a is not None and b is not None:
                a_all.append(a)
                b_all.append(b)
        if a_all:
            ma, mb = statistics.median(a_all), statistics.median(b_all)
            ratio = f"{ma / mb:.2f}x faster" if mb <= ma else f"{mb / ma:.2f}x slower"
            print(f"  {query}: {'  '.join(cells)}   median {ma:.4f} -> {mb:.4f} s ({ratio}); answers {'same' if same else 'DIFFER'}")
