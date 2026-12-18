#!/usr/bin/env python3
"""Summaries of parts 3, 4 and 5 of 17 Dec 2026 (one pair at a finer resolution, Neo4j with more memory, the fold
threshold on the update stream). Usage: parts_summary.py <release_parts folder>"""
import collections
import csv
import glob
import statistics
import sys

R = sys.argv[1].rstrip("/") + "/"


def pct(values, q):
    values = sorted(values)
    return values[min(len(values) - 1, int(round(q * (len(values) - 1))))]


def one(pattern):
    files = glob.glob(R + "results/" + pattern)
    assert len(files) == 1, (pattern, files)
    return list(csv.DictReader(open(files[0])))


print("== part 5: fold threshold, update stream with the keys, index_auto (ms)")
print(f"{'run':24s} {'q median':>9s} {'q mean':>8s} {'q p99':>8s} {'folds':>6s} {'of':>4s} {'q folding':>10s} {'q not':>8s} {'commit med':>11s}")
for sf in (10, 100):
    for ratio in ("0.001", "0.01", "0.1"):
        rows = [r for r in one(f"fold_sf{sf}_ratio_{ratio}__*.csv") if r["config"] == "index_auto"]
        rows.sort(key=lambda r: int(r["step"]))
        after = [r for r in rows if r["step"] != "0"]
        q = [float(r["query_s"]) * 1000 for r in after]
        folding, plain = [], []
        for prev, r in zip(rows, rows[1:]):
            (folding if int(r["folds"]) > int(prev["folds"]) else plain).append(float(r["query_s"]) * 1000)
        commits = [float(r["update_s"]) * 1000 for r in after if r["update_s"]]
        answers = {(r["reachable_count"], r["total_len"]) for r in rows}
        print(f"SF{sf:<4} ratio {ratio:<10s} {statistics.median(q):9.1f} {statistics.mean(q):8.1f} {pct(q, 0.99):8.1f} "
              f"{len(folding):6d} {len(after):4d} {statistics.median(folding) if folding else float('nan'):10.1f} "
              f"{statistics.median(plain) if plain else float('nan'):8.1f} {statistics.median(commits):11.1f}   last answer {rows[-1]['reachable_count']},{rows[-1]['total_len']}")

print("\n== part 3: one pair, 100 repetitions after the warm-up (microseconds: median, p10, p90; answer)")
duck = collections.defaultdict(list)
meta = {}
for r in csv.DictReader(open(R + "one_pair_resolution_duckpgq.csv")):
    duck[(r["target"], r["system"])].append(int(r["micros"]))
    meta[(r["target"], r["system"])] = (r["stamp_us"], r["reachable_count"], r["total_len"])
for target, name in (("10", "10"), ("100", "100"), ("300", "300"), ("wiki-Talk", "wiki_Talk")):
    for system in ("duckpgq_index", "duckpgq_build"):
        v = duck[(target, system)]
        print(f"{target:10s} {system:14s} {statistics.median(v):9.0f} {pct(v, 0.1):9.0f} {pct(v, 0.9):9.0f}   answer {meta[(target, system)][1]},{meta[(target, system)][2]}  (stamp statement {meta[(target, system)][0]} us, included)")
    for step in (f"one_pair_100x_{name}__*.csv", f"one_pair_100x_{name}_ladybug__*.csv"):
        by, ans, status = collections.defaultdict(list), {}, collections.defaultdict(set)
        for r in one(step):
            status[r["system"]].add(r["status"])
            if r["status"] == "ok" and r["repeat"] != "1":
                by[r["system"]].append(float(r["query_s"]) * 1e6)
                ans[r["system"]] = (r["reachable_count"], r["total_len"])
        for system, v in by.items():
            print(f"{target:10s} {system:14s} {statistics.median(v):9.0f} {pct(v, 0.1):9.0f} {pct(v, 0.9):9.0f}   answer {ans[system][0]},{ans[system][1]}  ({len(v)} repetitions, statuses {sorted(status[system])})")

print("\n== part 4: Neo4j at SF300 (seconds)")
for tag in ("heap31G_cache64G", "heap16G_cache16G"):
    by = collections.defaultdict(list)
    for r in one(f"neo4j_{tag}_bi19_sf300__*.csv"):
        if r["status"] == "ok":
            by[r["param_index"]].append(float(r["query_s"]))
    bi19 = statistics.mean(statistics.median(v) for v in by.values())
    pairs, st = collections.defaultdict(list), collections.defaultdict(set)
    for r in one(f"neo4j_{tag}_pairs_sf300__*.csv"):
        st[int(r["pairs"])].add(r["status"])
        if r["status"] == "ok":
            pairs[int(r["pairs"])].append(float(r["query_s"]))
    shown = "  ".join(f"{n:,} pairs {statistics.median(v):.4f}" if (v := pairs.get(n)) else f"{n:,} pairs {sorted(st[n])}" for n in (1, 1024, 16384))
    print(f"{tag:18s} BI19 {bi19:.3f} ({len(by)} parameter sets)  {shown}")
    print("   " + open(R + f"neo4j_{tag}_env.txt").read().replace("\n", "  "))
