#!/usr/bin/env python3
"""Random pairs: the systems of the rc14 sweep (repro/results/**/sweep_pairs_*.csv, rows of commits 3025ab1b and
39181a6d, the dedicated machine) beside the default of this branch on the desk (trial/default_*.csv, same instance
type, another machine and day). Per graph and pair count the median of each system, DuckPGQ's index route in the
sweep and now, and the fastest other system against DuckPGQ now. Usage: compare_systems.py <repo results dir> <probe dir>"""
import csv
import glob
import re
import statistics
import sys
from collections import defaultdict

results, probe = sys.argv[1], sys.argv[2]
NAME = re.compile(r"_(sf\d+|cit-Patents|datagen-[0-9_]+-[a-z]+|graph500-\d+|osm-oberbayern)_microbench")
GRAPHS = {"10": "sf10", "100": "sf100", "300": "sf300", "cit-Patents": "cit-Patents", "datagen-8_4-fb": "datagen-8_4-fb",
          "graph500-24": "graph500-24", "osm-oberbayern": "osm-oberbayern"}
sweep, status = defaultdict(list), {}
for path in glob.glob(f"{results}/**/sweep_pairs_*.csv", recursive=True):
    if "probes_" in path:
        continue
    for r in csv.DictReader(open(path)):
        if r.get("shape") != "random_pairs" or r.get("repo_commit", "")[:8] not in ("3025ab1b", "39181a6d"):
            continue
        graph = GRAPHS.get(r["scale_factor"])
        if not graph or str(r.get("threads")) != "32" or "@" in r["system"]:
            continue
        key = (graph, int(r["pairs"]), r["system"])
        if r["status"] == "ok":
            sweep[key].append(float(r["query_s"]))
        else:
            status.setdefault(key, r["status"].split(":")[0][:22])
now = defaultdict(list)
for path in glob.glob(f"{probe}/trial/default_*_microbench_*.csv"):
    found = NAME.search(path)
    if not found:
        continue
    for r in csv.DictReader(open(path)):
        if r["config"] == "baseline" and r["status"] == "ok":
            now[(found.group(1), int(r["pairs"]))].append(float(r["query_s"]))
for graph in ("sf10", "sf100", "sf300", "cit-Patents", "datagen-8_4-fb", "graph500-24", "osm-oberbayern"):
    counts = sorted({p for g, p in now if g == graph} & {p for g, p, _ in list(sweep) + list(status) if g == graph})
    systems = sorted({s for g, _, s in list(sweep) + list(status) if g == graph and not s.startswith("duckpgq")})
    if not counts:
        continue
    print(f"== {graph}")
    for pairs in counts:
        mine = statistics.median(now[(graph, pairs)])
        old = sweep.get((graph, pairs, "duckpgq_index"))
        old_text = f"{statistics.median(old):.3f} s" if old else status.get((graph, pairs, "duckpgq_index"), "-")
        cells, best = [], None
        for system in systems:
            values = sweep.get((graph, pairs, system))
            if values:
                value = statistics.median(values)
                cells.append(f"{system} {value:.3f}")
                if best is None or value < best[0]:
                    best = (value, system)
            else:
                cells.append(f"{system} {status.get((graph, pairs, system), '-')}")
        verdict = "no other system finished"
        if best:
            verdict = (f"{best[1]} {mine / best[0]:.1f}x faster than DuckPGQ" if best[0] < mine
                       else f"DuckPGQ {best[0] / mine:.1f}x faster than {best[1]}")
        print(f"  {pairs:6d} pairs: DuckPGQ now {mine:.3f} s (rc14 sweep {old_text}); {verdict}")
        print(f"         {'; '.join(cells)}")
