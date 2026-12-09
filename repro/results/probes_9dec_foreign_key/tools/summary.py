#!/usr/bin/env python3
"""Medians of the foreign-key probes (tools/run.sh). Per run the median over its commits or queries, then the median
of the three runs, without (plain) and with the foreign keys (fk). Usage: summary.py <probe dir>"""
import csv
import glob
import gzip
import re
import statistics
import sys
from collections import defaultdict

folder = sys.argv[1]


def ratio(with_fk, without):
    if not with_fk or not without:
        return ""
    return f"{with_fk / without:.2f}x slower" if with_fk > without else f"{without / with_fk:.2f}x faster"


def med(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


print("1. Update stream: 190 commits of 2000 knows operations, a query after each (index route, index_auto)")
print("   scale   schema   commit ms median   commit ms p99   commit s total   query ms median   index build s   answers")
stream = defaultdict(list)
for path in sorted(glob.glob(f"{folder}/results/stream_sf*__update_*.csv")):
    sf, schema = re.search(r"stream_sf(\d+)_(plain|fk|stored)_", path).groups()
    rows = [r for r in csv.DictReader(open(path)) if r["config"] == "index_auto"]
    commits = [float(r["update_s"]) for r in rows if r["update_s"]]
    queries = [float(r["query_s"]) for r in rows if r["query_s"]]
    answer = tuple((r["step"], r["reachable_count"], r["total_len"]) for r in rows)
    stream[(int(sf), schema)].append({"commit": statistics.median(commits) * 1000,
                                      "p99": sorted(commits)[int(len(commits) * 0.99) - 1] * 1000,
                                      "total": sum(commits), "query": statistics.median(queries) * 1000,
                                      "index": float(rows[0]["index_build_s"]), "answer": hash(answer)})
for sf in sorted({k[0] for k in stream}):
    # stored: the stored table as it is (not re-created), to show that the re-creation changes nothing
    runs = {s: stream.get((sf, s), []) for s in ("stored", "plain", "fk")}
    same = len({r["answer"] for s in runs for r in runs[s]}) == 1
    for schema in ("stored", "plain", "fk"):
        r = runs[schema]
        if r:
            print(f"   SF{sf:<5d} {schema:6s}  {med([x['commit'] for x in r]):14.1f}   {med([x['p99'] for x in r]):13.1f}   "
                  f"{med([x['total'] for x in r]):14.2f}   {med([x['query'] for x in r]):15.1f}   "
                  f"{med([x['index'] for x in r]):13.3f}   {'same in all runs' if same else 'DIFFER'}  (runs: {len(r)})")
    if runs["plain"] and runs["fk"]:
        print(f"   SF{sf:<5d} fk against plain: commit median {ratio(med([x['commit'] for x in runs['fk']]), med([x['commit'] for x in runs['plain']]))}, "
              f"commit total {ratio(med([x['total'] for x in runs['fk']]), med([x['total'] for x in runs['plain']]))}, "
              f"query median {ratio(med([x['query'] for x in runs['fk']]), med([x['query'] for x in runs['plain']]))}")

print()
print("2. Concurrent readers beside one writer (index route, 200 ms pause between commits)")
print("   point          schema   commit ms median   commit ms p99   reader queries   queries per s   query ms median   query ms p99   mismatches/errors")
concurrent = defaultdict(list)
for path in sorted(glob.glob(f"{folder}/logs/concurrent_sf*.out")):
    sf, readers, schema = re.search(r"concurrent_sf(\d+)_r(\d+)_(plain|fk)_", path).groups()
    text = open(path).read()
    query = re.search(r"query_index: n=(\d+) median ([0-9.]+)s p99 ([0-9.]+)s", text)
    commit = re.search(r"commit: n=(\d+) median ([0-9.]+)s p99 ([0-9.]+)s", text)
    bad = re.search(r"mismatches=(\d+) errors=(\d+)", text)
    duration = None
    events = glob.glob(f"{folder}/results/{path.split('/')[-1][:-4]}__concurrent_*.csv*")
    if events:
        opener = gzip.open if events[0].endswith(".gz") else open
        rows = list(csv.DictReader(opener(events[0], "rt")))
        # Reader throughput over the time the readers ran: from the first query's start to the last one's end
        queries = [r for r in rows if r["kind"] == "query_index" and r["start_s"] and r["elapsed_s"]]
        if queries:
            duration = max(float(r["start_s"]) + float(r["elapsed_s"]) for r in queries) - min(float(r["start_s"]) for r in queries)
    if query and commit:
        concurrent[(int(sf), int(readers), schema)].append({
            "commit": float(commit.group(2)) * 1000, "commit_p99": float(commit.group(3)) * 1000,
            "queries": int(query.group(1)), "query": float(query.group(2)) * 1000, "query_p99": float(query.group(3)) * 1000,
            "qps": int(query.group(1)) / duration if duration else None, "bad": bad.group(0) if bad else "?"})
for sf, readers in sorted({k[:2] for k in concurrent}):
    runs = {s: concurrent.get((sf, readers, s), []) for s in ("plain", "fk")}
    for schema in ("plain", "fk"):
        r = runs[schema]
        if r:
            qps = med([x["qps"] for x in r])
            print(f"   SF{sf} r{readers:<8d} {schema:6s}  {med([x['commit'] for x in r]):14.1f}   {med([x['commit_p99'] for x in r]):13.1f}   "
                  f"{med([x['queries'] for x in r]):14.0f}   {qps if qps is None else round(qps, 1)!s:>13s}   {med([x['query'] for x in r]):15.1f}   "
                  f"{med([x['query_p99'] for x in r]):12.1f}   {sorted({x['bad'] for x in r})}  (runs: {len(r)})")
    if runs["plain"] and runs["fk"]:
        print(f"   SF{sf} r{readers} fk against plain: commit median {ratio(med([x['commit'] for x in runs['fk']]), med([x['commit'] for x in runs['plain']]))}, "
              f"commit p99 {ratio(med([x['commit_p99'] for x in runs['fk']]), med([x['commit_p99'] for x in runs['plain']]))}, "
              f"reader queries {med([x['queries'] for x in runs['fk']]) / med([x['queries'] for x in runs['plain']]):.2f} of plain, "
              f"query median {ratio(med([x['query'] for x in runs['fk']]), med([x['query'] for x in runs['plain']]))}")

print()
print("3. Bulk load, CREATE INDEX, memory, file size; 4. 65,536 random pairs over the index (SF100)")
print("   scale   schema   primary key s   load s   CREATE INDEX s   duckdb_memory MiB   file MiB   65,536 pairs s   answer")
load = defaultdict(list)
for path in glob.glob(f"{folder}/results/load_and_point.csv"):
    for r in csv.DictReader(open(path)):
        load[(int(r["scale_factor"]), r["schema"])].append(r)
number = lambda r, k: float(r[k]) if r.get(k) not in ("", None, "None") else None
for sf in sorted({k[0] for k in load}):
    for schema in ("plain", "fk"):
        r = load.get((sf, schema), [])
        if r:
            point = med([number(x, "pairs_65536_s") for x in r])
            print(f"   SF{sf:<5d} {schema:6s}  {med([number(x, 'primary_key_s') for x in r]):13.3f}   {med([number(x, 'load_s') for x in r]):6.2f}   "
                  f"{med([number(x, 'index_s') for x in r]):14.2f}   {med([number(x, 'memory_mib') for x in r]):17.1f}   "
                  f"{med([number(x, 'file_mib') for x in r]):8.1f}   {'' if point is None else f'{point:.3f}':>14s}   "
                  f"{sorted({x['pairs_answer'] for x in r})}  (runs: {len(r)})")
