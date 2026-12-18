#!/usr/bin/env python3
"""Bulk load, CREATE INDEX, memory and file size with and without the foreign keys, and one read-only point.
For each scale factor and schema (plain, fk), three times on a fresh private copy of the benchmark database:
  load_s          INSERT of the stored knows rows into the re-created table (with fk: checked against person's key)
  index_s         CREATE INDEX ... USING CSR (reverse = true), the benchmark's index
  memory_mib      sum of duckdb_memory() in the process that loaded and built the index, after CREATE INDEX
  file_mib        the database file after CHECKPOINT
  pairs_65536_s   the harness's 65,536 random pairs over the index (median of three timed runs after a warm run), with
                  the answer (reachable pairs, sum of lengths); SF100 only
Variant of 17 Dec of probes_9dec_foreign_key/tools/load_and_point.py: the plain schema switches the key
requirement off where the build has the setting; LOAD_SCHEMAS selects the schemas (default "plain fk").
Usage, from the worktree root: load_and_point.py <output csv> <scale factor> [...]"""
import csv
import importlib.util
import os
import re
import shutil
import statistics
import subprocess
import sys

out_path, scales = sys.argv[1], sys.argv[2:]
root = os.getcwd()
sys.argv = ["x"]
spec = importlib.util.spec_from_file_location("pb", f"{root}/scripts/pathfinding_benchmark.py")
pb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pb)
EXT = pb.sql_string(pb.DUCKPGQ_EXTENSION)
rows = []
for scale in scales:
    if scale == "100":
        pb.ensure_pair_table(scale, 65536, "random")
    for repeat in (1, 2, 3):
        for schema in os.environ.get("LOAD_SCHEMAS", "plain fk").split():
            # 17 Dec: a build that requires the keys by default refuses CREATE INDEX on the plain table
            KEYS = (" SET GLOBAL duckpgq_csr_index_requires_foreign_key = false;"
                    if schema == "plain" and pb.foreign_key_setting_known() else "")
            work = pb.WORK_ROOT / f"fk_probe_load_sf{scale}.duckdb"
            pb.WORK_ROOT.mkdir(parents=True, exist_ok=True)
            for stale in (work, str(work) + ".wal"):
                if os.path.exists(stale):
                    os.remove(stale)
            shutil.copyfile(pb.db_path(scale), work)
            columns, _ = pb.run_duckdb(pb.BENCH_DUCKDB, work, "SELECT column_name || ' ' || data_type FROM duckdb_columns() "
                                       "WHERE table_name = 'person_knows_person' ORDER BY column_index;", quiet=True)
            definitions = []
            for line in columns.strip().splitlines()[1:]:
                name = line.split(" ", 1)[0]
                definitions.append(line.strip().strip('"') + (" REFERENCES person(id)" if schema == "fk" and name in
                                                              ("person1id", "person2id") else ""))
            primary_key = "ALTER TABLE person ADD PRIMARY KEY (id);" if schema == "fk" else ""
            script = f""".timer off
LOAD {EXT};{KEYS}
SET threads = 32;
CREATE TABLE knows_schema_stage AS SELECT * FROM person_knows_person;
DROP TABLE person_knows_person;
SELECT 'marker=primary_key';
.timer on
{primary_key if primary_key else "SELECT 1;"}
.timer off
CREATE TABLE person_knows_person({", ".join(definitions)});
SELECT 'marker=load';
.timer on
INSERT INTO person_knows_person SELECT * FROM knows_schema_stage;
.timer off
DROP TABLE knows_schema_stage;
SELECT 'marker=index';
.timer on
CREATE INDEX {pb.CSR_INDEX_NAME} ON person_knows_person USING CSR (person1id, person2id) WITH ({pb.CSR_INDEX_OPTIONS});
.timer off
SELECT 'memory_bytes=' || sum(memory_usage_bytes) FROM duckdb_memory();
SELECT 'edges=' || count(*) FROM person_knows_person;
SELECT 'constraints=' || count(*) FROM duckdb_constraints() WHERE constraint_type IN ('FOREIGN KEY', 'PRIMARY KEY');
CHECKPOINT;
"""
            result = subprocess.run([str(pb.BENCH_DUCKDB), "-unsigned", "-csv", "-no-agent", str(work)], input=script,
                                    capture_output=True, text=True, cwd=root)
            if result.returncode != 0:
                print(scale, schema, repeat, "FAILED", result.stderr[-500:])
                continue
            timings, marker, values = {}, None, {}
            for line in result.stdout.splitlines():
                if line.startswith("marker="):
                    marker = line.split("=", 1)[1]
                elif line.startswith("Run Time") and marker:
                    timings[marker] = float(re.search(r"real ([0-9.]+)", line).group(1))
                    marker = None
                elif "=" in line and line.split("=", 1)[0] in ("memory_bytes", "edges", "constraints"):
                    values[line.split("=", 1)[0]] = line.split("=", 1)[1]
            row = {"scale_factor": scale, "schema": schema, "repeat": repeat, "primary_key_s": timings.get("primary_key"),
                   "load_s": timings.get("load"), "index_s": timings.get("index"),
                   "memory_mib": round(float(values.get("memory_bytes", 0)) / 2 ** 20, 1),
                   "file_mib": round(os.path.getsize(work) / 2 ** 20, 1), "edges": values.get("edges"),
                   "constraints": values.get("constraints"), "pairs_65536_s": "", "pairs_answer": ""}
            if scale == "100":
                point = f""".timer off
LOAD {EXT};{KEYS}
SET threads = 32;
SET experimental_path_finding_operator = true;
CREATE OR REPLACE TEMP TABLE pathfinding_index_pairs AS SELECT a.id::BIGINT AS src, b.id::BIGINT AS dst
FROM {pb.pair_table_name(65536, "random")} p JOIN person a ON a.rowid = p.src JOIN person b ON b.rowid = p.dst;
SELECT count(len), coalesce(sum(len), 0) FROM (SELECT iterativelengthoperator(src, dst, 0::BIGINT, 0::BIGINT, 'csr-index|{work.stem}|main|person_knows_person|{pb.CSR_INDEX_NAME}') AS len FROM pathfinding_index_pairs);
.timer on
SELECT count(len), coalesce(sum(len), 0) FROM (SELECT iterativelengthoperator(src, dst, 0::BIGINT, 0::BIGINT, 'csr-index|{work.stem}|main|person_knows_person|{pb.CSR_INDEX_NAME}') AS len FROM pathfinding_index_pairs);
SELECT count(len), coalesce(sum(len), 0) FROM (SELECT iterativelengthoperator(src, dst, 0::BIGINT, 0::BIGINT, 'csr-index|{work.stem}|main|person_knows_person|{pb.CSR_INDEX_NAME}') AS len FROM pathfinding_index_pairs);
SELECT count(len), coalesce(sum(len), 0) FROM (SELECT iterativelengthoperator(src, dst, 0::BIGINT, 0::BIGINT, 'csr-index|{work.stem}|main|person_knows_person|{pb.CSR_INDEX_NAME}') AS len FROM pathfinding_index_pairs);
"""
                result = subprocess.run([str(pb.BENCH_DUCKDB), "-unsigned", "-csv", "-no-agent", str(work)], input=point,
                                        capture_output=True, text=True, cwd=root)
                times = [float(m) for m in re.findall(r"Run Time \(s\): real ([0-9.]+)", result.stdout)]
                answers = re.findall(r"^(\d+,\d+)$", result.stdout, re.M)
                if result.returncode != 0 or len(times) < 3:
                    print(scale, schema, repeat, "POINT FAILED", (result.stdout + result.stderr)[-500:])
                else:
                    row["pairs_65536_s"] = statistics.median(times[-3:])
                    row["pairs_answer"] = answers[-1] if answers else ""
            rows.append(row)
            print(row, flush=True)
            for stale in (work, str(work) + ".wal"):
                if os.path.exists(stale):
                    os.remove(stale)
with open(out_path, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
