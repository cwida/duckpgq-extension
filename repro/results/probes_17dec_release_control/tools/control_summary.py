#!/usr/bin/env python3
"""Ratios of the release control (17 Dec 2026): per point and round, release / sweep, release / merged (the
effect of the DuckDB version alone) and merged / sweep, and whether every side returned the same answers.
Usage: control_summary.py <release_control folder>"""
import collections
import csv
import glob
import re
import statistics
import sys

R = sys.argv[1].rstrip("/") + "/"
SIDES, ROUNDS = ("sweep", "release", "merged"), (1, 2)
values = collections.defaultdict(dict)    # point -> (side, round) -> seconds
answers = collections.defaultdict(dict)   # point -> (side, round) -> answer


def rows_of(step, side, rnd):
    files = glob.glob(f"{R}results/{step}_{side}_{rnd}__*.csv")
    assert len(files) == 1, (step, side, rnd, files)
    return list(csv.DictReader(open(files[0])))


for side in SIDES:
    for rnd in ROUNDS:
        key = (side, rnd)
        by, ans = collections.defaultdict(list), {}
        for r in rows_of("ldbc_queries_sf300", side, rnd):
            if r["status"] == "ok":
                by[(r["query"], r["param_index"])].append(float(r["query_s"]))
                ans[(r["query"], r["param_index"])] = (r["reachable_count"], r["total_len"])
        for q in ("ic13", "bi19", "bi20"):
            values[f"SF300 {q.upper()}, index"][key] = statistics.mean(statistics.median(v) for k, v in by.items() if k[0] == q)
        answers["SF300 LDBC queries"][key] = tuple(sorted(ans.items()))
        for step, label, system in (("sweep_pairs_sf100", "index", "duckpgq_index"), ("sweep_pairs_sf100_build", "build", "duckpgq_build")):
            by, ans = collections.defaultdict(list), {}
            for r in rows_of(step, side, rnd):
                if r["status"] == "ok" and r["system"] == system:
                    k = (r["shape"], int(r["pairs"] or r["sources"]))
                    by[k].append(float(r["query_s"])); ans[k] = (r["reachable_count"], r["total_len"])
            for k in sorted(by):
                name = f"{k[1]:,} random pairs" if k[0] == "random_pairs" else f"{k[1]:,} sources x all"
                values[f"SF100 {name}, {label}"][key] = statistics.median(by[k])
            answers[f"SF100 pair sweep, {label}"][key] = tuple(sorted(ans.items()))
        for step, label in (("update_sf100_sssp", "SF100 update stream"), ("update_sf10_sssp_fk", "SF10 update stream with keys")):
            rows = [r for r in rows_of(step, side, rnd) if r["config"] == "index_auto"]
            values[f"{label}, mean commit"][key] = statistics.mean(float(r["update_s"]) for r in rows if r["update_s"])
            values[f"{label}, mean query"][key] = statistics.mean(float(r["query_s"]) for r in rows if r["step"] != "0")
            answers[label][key] = tuple((r["step"], r["reachable_count"], r["total_len"], r["edges"]) for r in rows)
        text = open(f"{R}concurrent_sf100_r16_index_{side}_{rnd}.out").read()
        m = re.search(r"commit: n=\d+ median ([0-9.]+)s p99 ([0-9.]+)s", text)
        values["SF100 16 readers, commit median"][key] = float(m.group(1))
        values["SF100 16 readers, commit p99"][key] = float(m.group(2))
        answers["SF100 16 readers, mismatches and errors"][key] = re.search(r"mismatches=(\d+) errors=(\d+)", text).groups()
        for r in rows_of("fixed_costs_sf100", side, rnd):
            if r["system"] == "duckpgq_index" and r["seconds"]:
                values[f"SF100 fixed costs, {r['measure']}"].setdefault(key, []).append(float(r["seconds"]))
                answers["SF100 index, edges and bytes"][key] = (r["edges"], r["bytes"])
        load = list(csv.DictReader(open(f"{R}load_sf100_{side}_{rnd}.csv")))
        for schema, name in (("plain", "without keys"), ("fk", "with keys")):
            mine = [r for r in load if r["schema"] == schema]
            if schema == "plain":
                # The probe of 9 Dec leaves the key requirement on: builds that have it refuse the plain table.
                # The plain rows of all sides come from the later files load_plain_sf100_<side>_<round>.csv.
                later = glob.glob(f"{R}load_plain_sf100_{side}_{rnd}.csv")
                mine = [r for r in csv.DictReader(open(later[0])) if r["schema"] == "plain"] if later else []
            if not mine:
                continue
            values[f"SF100 load {name} (INSERT ... SELECT)"][key] = statistics.median(float(r["load_s"]) for r in mine)
            values[f"SF100 CREATE INDEX, table {name}"][key] = statistics.median(float(r["index_s"]) for r in mine)
            values[f"SF100 65,536 pairs after load, {name}"][key] = statistics.median(float(r["pairs_65536_s"]) for r in mine)
            answers[f"SF100 load probe, {name}"][key] = tuple(sorted({(r["edges"], r["pairs_answer"], r["constraints"]) for r in mine}))
        by, ans = collections.defaultdict(list), {}
        for r in rows_of("recursive_sf10", side, rnd):
            if r["status"] == "ok":
                by[r["system"]].append(float(r["query_s"])); ans[r["system"]] = (r["reachable_count"], r["total_len"])
        values["SF10 2,048 pairs, recursive CTE"][key] = statistics.median(by["duckpgq_recursive"]) if by["duckpgq_recursive"] else float("nan")
        values["SF10 2,048 pairs, index"][key] = statistics.median(by["duckpgq_index"])
        answers["SF10 2,048 pairs, recursive CTE and index"][key] = tuple(sorted(ans.items()))
for point, per in values.items():
    for key, v in per.items():
        if isinstance(v, list):
            per[key] = statistics.median(v)

print(f"{'point':52s} {'sweep s':>15s} {'release s':>15s} {'merged s':>15s} | {'rel/sweep':>11s} {'rel/merged':>11s} {'mer/sweep':>11s}")
outside = []
for point, per in values.items():
    if len(per) < len(SIDES) * len(ROUNDS):
        print(f"{point:52s} not measured on every side yet")
        continue
    cells = ["/".join(f"{per[(s, r)]:.4g}" for r in ROUNDS) for s in SIDES]
    ratios = []
    for a, b in (("release", "sweep"), ("release", "merged"), ("merged", "sweep")):
        rs = [per[(a, r)] / per[(b, r)] if per[(b, r)] else float("nan") for r in ROUNDS]
        ratios.append("/".join(f"{x:.2f}" for x in rs))
        if (a, b) != ("merged", "sweep") and any(not 0.90 <= x <= 1.10 for x in rs):
            outside.append(f"{point}: {a}/{b} {ratios[-1]}")
    print(f"{point:52s} {cells[0]:>15s} {cells[1]:>15s} {cells[2]:>15s} | {ratios[0]:>11s} {ratios[1]:>11s} {ratios[2]:>11s}")
print("\noutside 0.90 to 1.10 (release against sweep or merged):")
print("\n".join("  " + line for line in outside) or "  none")
print("\nanswers:")
for point, per in answers.items():
    distinct = {v for v in per.values()}
    print(f"  {point}: {'the same on all sides and rounds' if len(distinct) == 1 else 'DIFFER: ' + str({k: hash(v) for k, v in per.items()})}")
