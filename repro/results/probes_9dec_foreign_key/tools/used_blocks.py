#!/usr/bin/env python3
"""The database's used blocks with and without the foreign keys, after the CSR index is created and a CHECKPOINT.
The file size does not show the constraint's indexes: the re-created table reuses the blocks the dropped one freed.
Usage, from the worktree root: used_blocks.py <scale factor> [...]"""
import importlib.util
import os
import shutil
import sys

scales = sys.argv[1:]
root = os.getcwd()
sys.argv = ["x"]
spec = importlib.util.spec_from_file_location("pb", f"{root}/scripts/pathfinding_benchmark.py")
pb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pb)
EXT = pb.sql_string(pb.DUCKPGQ_EXTENSION)
for scale in scales:
    for schema in ("plain", "fk"):
        work = pb.WORK_ROOT / f"fk_probe_blocks_sf{scale}.duckdb"
        for stale in (work, str(work) + ".wal"):
            if os.path.exists(stale):
                os.remove(stale)
        shutil.copyfile(pb.db_path(scale), work)
        pb.apply_knows_schema(work, schema)
        out, _ = pb.run_duckdb(pb.BENCH_DUCKDB, work, f"""LOAD {EXT};
CREATE INDEX {pb.CSR_INDEX_NAME} ON person_knows_person USING CSR (person1id, person2id) WITH ({pb.CSR_INDEX_OPTIONS});
CHECKPOINT;
SELECT 'used_blocks=' || used_blocks || ' block_size=' || block_size || ' free_blocks=' || free_blocks FROM pragma_database_size();
SELECT 'indexes=' || string_agg(index_name, ' ' ORDER BY index_name) FROM duckdb_indexes();""", quiet=True)
        values = dict(item.split("=") for line in out.splitlines() for item in line.split() if "=" in item and not item.startswith("indexes"))
        used = int(values["used_blocks"]) * int(values["block_size"]) / 2 ** 20
        print(f"SF{scale} {schema}: used {used:.1f} MiB ({values['used_blocks']} blocks), free blocks {values['free_blocks']}, "
              f"file {os.path.getsize(work) / 2 ** 20:.1f} MiB; " + [line for line in out.splitlines() if line.startswith("indexes")][0], flush=True)
        for stale in (work, str(work) + ".wal"):
            if os.path.exists(stale):
                os.remove(stale)
