#!/usr/bin/env python3
import argparse
import collections
import csv
import http.client
import importlib
import json
import os
import platform
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = REPO_ROOT / "data" / "ldbc-pathfinding"
GENERATOR_ROOT = Path(os.environ.get("DUCKPGQ_GENERATOR_ROOT", str(Path.home() / "git" / "ldbc-data-gen")))
GENERATOR_DUCKDB = GENERATOR_ROOT / "build" / "release" / "duckdb"
GENERATOR_EXTENSION = GENERATOR_ROOT / "build" / "release" / "extension" / "ldbc_data_gen" / "ldbc_data_gen.duckdb_extension"
BENCH_DUCKDB = REPO_ROOT / "build" / "release" / "duckdb"
# DUCKPGQ_EXTENSION selects another build of the extension (lane-width microbenchmark builds live next to the default)
DUCKPGQ_EXTENSION = Path(os.environ.get("DUCKPGQ_EXTENSION", str(REPO_ROOT / "build" / "release" / "extension" / "duckpgq" / "duckpgq.duckdb_extension")))
PAIR_SHAPES = ("random", "same_dst", "same_src")
QUERY_PATTERNS = ("point_to_point", "sssp", "all_pairs", "graphalytics_bfs")
# The extension's default of duckpgq_csr_index_fold_ratio (src/core/option/duckpgq_option.cpp: a thousandth since
# 18 Nov 2026, a tenth before). The update and concurrent workloads run at this ratio unless a step passes another,
# so the timed steps measure the default configuration; it is part of the result file names (_fold0.001_)
CSR_INDEX_DEFAULT_FOLD_RATIO = 0.001
GRAPHALYTICS_BFS_UNREACHABLE = 9223372036854775807
GRAPHALYTICS_CORE_DATASETS = ("datagen-8_4-fb", "dota-league", "kgs", "graph500-22", "wiki-Talk", "cit-Patents")
GRAPHALYTICS_SMALL_DATASETS = (
    "wiki-Talk",
    "cit-Patents",
    "kgs",
    "dota-league",
    "datagen-7_5-fb",
    "datagen-7_6-fb",
    "datagen-7_7-zf",
    "datagen-7_8-zf",
    "datagen-7_9-fb",
    "graph500-22",
)
GRAPHALYTICS_MEDIUM_DATASETS = (
    "datagen-8_0-fb",
    "datagen-8_1-fb",
    "datagen-8_2-zf",
    "datagen-8_3-zf",
    "datagen-8_4-fb",
    "graph500-23",
    "graph500-24",
)
GRAPHALYTICS_LARGE_DATASETS = (
    "datagen-8_5-fb",
    "datagen-8_6-fb",
    "datagen-8_7-zf",
    "datagen-8_8-zf",
    "datagen-8_9-fb",
    "graph500-25",
)
GRAPHALYTICS_SMALL_EXTRA_DATASETS = tuple(dataset for dataset in GRAPHALYTICS_SMALL_DATASETS if dataset not in GRAPHALYTICS_CORE_DATASETS)
GRAPHALYTICS_MEDIUM_EXTRA_DATASETS = tuple(dataset for dataset in GRAPHALYTICS_MEDIUM_DATASETS if dataset not in GRAPHALYTICS_CORE_DATASETS)
GRAPHALYTICS_LARGE_EXTRA_DATASETS = tuple(dataset for dataset in GRAPHALYTICS_LARGE_DATASETS if dataset not in GRAPHALYTICS_CORE_DATASETS)
GRAPHALYTICS_DEFAULT_DATASETS = GRAPHALYTICS_CORE_DATASETS
GRAPHALYTICS_DATASET_ALIASES = {
    "cit-patents": "cit-Patents",
    "cti-patents": "cit-Patents",
    "wiki-talk": "wiki-Talk",
    "twitter-mpi": "twitter_mpi",
}
GRAPHALYTICS_DATASETS = {
    "cit-Patents": {"nodes": "3M", "edges": "16M", "scale": "XS", "size": "119.1 MB"},
    "com-friendster": {"nodes": "65M", "edges": "1B", "scale": "XL", "size": "6.7 GB"},
    "datagen-7_5-fb": {"nodes": "633k", "edges": "34M", "scale": "S", "size": "162.3 MB"},
    "datagen-7_6-fb": {"nodes": "754k", "edges": "42M", "scale": "S", "size": "200.0 MB"},
    "datagen-7_7-zf": {"nodes": "13M", "edges": "32M", "scale": "S", "size": "434.5 MB"},
    "datagen-7_8-zf": {"nodes": "16M", "edges": "41M", "scale": "S", "size": "544.3 MB"},
    "datagen-7_9-fb": {"nodes": "1M", "edges": "85M", "scale": "S", "size": "401.2 MB"},
    "datagen-8_0-fb": {"nodes": "1M", "edges": "107M", "scale": "M", "size": "502.5 MB"},
    "datagen-8_1-fb": {"nodes": "2M", "edges": "134M", "scale": "M", "size": "625.4 MB"},
    "datagen-8_2-zf": {"nodes": "43M", "edges": "106M", "scale": "M", "size": "1.4 GB"},
    "datagen-8_3-zf": {"nodes": "53M", "edges": "130M", "scale": "M", "size": "1.7 GB"},
    "datagen-8_4-fb": {"nodes": "3M", "edges": "269M", "scale": "M", "size": "1.2 GB"},
    "datagen-8_5-fb": {"nodes": "4M", "edges": "332M", "scale": "L", "size": "1.5 GB"},
    "datagen-8_6-fb": {"nodes": "5M", "edges": "421M", "scale": "L", "size": "1.9 GB"},
    "datagen-8_7-zf": {"nodes": "145M", "edges": "340M", "scale": "L", "size": "4.6 GB"},
    "datagen-8_8-zf": {"nodes": "168M", "edges": "413M", "scale": "L", "size": "5.3 GB"},
    "datagen-8_9-fb": {"nodes": "10M", "edges": "848M", "scale": "L", "size": "3.7 GB"},
    "datagen-9_0-fb": {"nodes": "12M", "edges": "1B", "scale": "XL", "size": "4.6 GB"},
    "datagen-9_1-fb": {"nodes": "16M", "edges": "1B", "scale": "XL", "size": "5.8 GB"},
    "datagen-9_2-zf": {"nodes": "434M", "edges": "1B", "scale": "XL", "size": "13.7 GB"},
    "datagen-9_3-zf": {"nodes": "555M", "edges": "1B", "scale": "XL", "size": "17.4 GB"},
    "datagen-9_4-fb": {"nodes": "29M", "edges": "2B", "scale": "XL", "size": "14.0 GB"},
    "datagen-sf3k-fb": {"nodes": "33M", "edges": "2B", "scale": "XL", "size": "12.7 GB"},
    "datagen-sf10k-fb": {"nodes": "100M", "edges": "9B", "scale": "2XL", "size": "40.5 GB"},
    "dota-league": {"nodes": "61k", "edges": "50M", "scale": "S", "size": "114.3 MB"},
    "example-directed": {"nodes": "10", "edges": "17", "scale": "-", "size": "1.0 KB"},
    "example-undirected": {"nodes": "9", "edges": "12", "scale": "-", "size": "1.0 KB"},
    "graph500-22": {"nodes": "2M", "edges": "64M", "scale": "S", "size": "202.4 MB"},
    "graph500-23": {"nodes": "4M", "edges": "129M", "scale": "M", "size": "410.6 MB"},
    "graph500-24": {"nodes": "8M", "edges": "260M", "scale": "M", "size": "847.7 MB"},
    "graph500-25": {"nodes": "17M", "edges": "523M", "scale": "L", "size": "1.7 GB"},
    "graph500-26": {"nodes": "32M", "edges": "1B", "scale": "XL", "size": "3.4 GB"},
    "graph500-27": {"nodes": "63M", "edges": "2B", "scale": "XL", "size": "7.1 GB"},
    "graph500-28": {"nodes": "121M", "edges": "4B", "scale": "2XL", "size": "14.4 GB"},
    "graph500-29": {"nodes": "232M", "edges": "8B", "scale": "2XL", "size": "29.6 GB"},
    "graph500-30": {"nodes": "447M", "edges": "17B", "scale": "3XL", "size": "60.8 GB"},
    "kgs": {"nodes": "832k", "edges": "17M", "scale": "XS", "size": "65.7 MB"},
    "test-bfs-directed": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-bfs-undirected": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-cdlp-directed": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-cdlp-undirected": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-lcc-directed": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-lcc-undirected": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-pr-directed": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-pr-undirected": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-sssp-directed": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-sssp-undirected": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-wcc-directed": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "test-wcc-undirected": {"nodes": "<100", "edges": "<100", "scale": "-", "size": "<2.0 KB"},
    "twitter_mpi": {"nodes": "52M", "edges": "1B", "scale": "XL", "size": "5.7 GB"},
    "wiki-Talk": {"nodes": "2M", "edges": "5M", "scale": "2XS", "size": "34.9 MB"},
}
# Graphs that are not Graphalytics datasets but run through the same target machinery (the database carries the LDBC
# table names, pairs and sources are sampled from vertices with edges, the Cypher systems run without a hop bound and
# Kuzu with its depth cap raised): the vertex and edge parquet files a Graphalytics download provides are written
# from a local edge list instead. The edge list is tab-separated without a header: source, destination, cost.
LOCAL_EDGE_LIST_DATASETS = {
    # OSM Oberbayern as the system comparison of the Nav-Index paper loads it (Reif and Neumann, PVLDB 19(11), 2026):
    # 495,357 vertices, 805,743 directed edges, all costs 1; shortest paths have hundreds of hops (longest 740 among
    # its queries). The road network of the sweep (19 Nov 2026); maps/oberbayern.tsv of the same archive is another graph
    "osm-oberbayern": {
        "file": "oberbayern.tsv",
        "directed": True,
        "archive": "https://db.in.tum.de/~reif/uploads/data.tar.gz",
        "member": "data/oberbayern.tsv",
    },
}
GRAPHALYTICS_DATASETS["osm-oberbayern"] = {"nodes": "495k", "edges": "806k", "scale": "-", "size": "12.5 MB"}
# DUCKPGQ_EDGE_LIST_DIR: the directory that holds the local edge lists (default: the Nav-Index archive extracted
# under ~/navindex/data, which gives ~/navindex/data/data/oberbayern.tsv)
LOCAL_EDGE_LIST_DIR = Path(os.environ.get("DUCKPGQ_EDGE_LIST_DIR", str(Path.home() / "navindex" / "data" / "data")))
# DUCKPGQ_UMBRA_ROOT: the directory with Umbra's bin/sql, the binary of the Nav-Index reproducibility artifact
# (https://gitlab.db.in.tum.de/max.reif/nav-index-reproducibility, directory umbra; default: the artifact cloned to
# ~/navindex/artifact). Umbra is a system of the road network only (systems umbra and umbra_navindex)
UMBRA_ROOT = Path(os.environ.get("DUCKPGQ_UMBRA_ROOT", str(Path.home() / "navindex" / "artifact" / "umbra")))
# The Umbra process is stopped when its resident memory passes this many GiB (DUCKPGQ_UMBRA_MEMORY_LIMIT_GIB): its
# shortest_path returns the path, and a statement over many rows holds every path until it ends (16 sources x all
# vertices of OSM Oberbayern in one statement: 20 GiB)
UMBRA_MEMORY_LIMIT_GIB = float(os.environ.get("DUCKPGQ_UMBRA_MEMORY_LIMIT_GIB", "32"))
GRAPHALYTICS_DATASET_GROUPS = {
    "core": GRAPHALYTICS_CORE_DATASETS,
    "all": GRAPHALYTICS_CORE_DATASETS,
    "small": GRAPHALYTICS_SMALL_DATASETS,
    "small-extra": GRAPHALYTICS_SMALL_EXTRA_DATASETS,
    "medium": GRAPHALYTICS_MEDIUM_DATASETS,
    "medium-extra": GRAPHALYTICS_MEDIUM_EXTRA_DATASETS,
    "large": GRAPHALYTICS_LARGE_DATASETS,
    "large-extra": GRAPHALYTICS_LARGE_EXTRA_DATASETS,
    "small-medium": GRAPHALYTICS_SMALL_DATASETS + GRAPHALYTICS_MEDIUM_DATASETS,
    "medium-large": GRAPHALYTICS_MEDIUM_DATASETS + GRAPHALYTICS_LARGE_DATASETS,
    "small-medium-large": GRAPHALYTICS_SMALL_DATASETS + GRAPHALYTICS_MEDIUM_DATASETS + GRAPHALYTICS_LARGE_DATASETS,
    "all-known": tuple(name for name in GRAPHALYTICS_DATASETS if name not in LOCAL_EDGE_LIST_DATASETS),
}
GRAPHALYTICS_PARQUET_BASE_URL = "https://datasets.ldbcouncil.org/graphalytics-parquet"
DEFAULT_SYSTEM_NAME = "duckpgq"
SYSTEMS = ("duckpgq", "kuzu", "neo4j")
NEO4J_DEFAULT_IMAGE = os.environ.get("DUCKPGQ_NEO4J_IMAGE", "neo4j:2026.06.0")
NEO4J_DEFAULT_HEAP = os.environ.get("DUCKPGQ_NEO4J_HEAP", "8G")
NEO4J_DEFAULT_PAGECACHE = os.environ.get("DUCKPGQ_NEO4J_PAGECACHE", "2G")
NEO4J_GDS_COMMUNITY_MAX_CONCURRENCY = 4
RUN_METADATA_FIELDS = [
    "benchmark_run_id",
    "benchmark_started_at",
    "benchmark_system",
    "benchmark_profile",
    "benchmark_run_label",
    "benchmark_notes",
    "benchmark_system_runtime_version",
    "repo_commit",
    "repo_branch",
    "repo_dirty",
    "host_platform",
    "python_version",
    "duckdb_binary",
    "duckpgq_extension",
]
DATASET_METADATA_FIELDS = [
    "dataset_metadata_dataset_kind",
    "dataset_metadata_scale_factor",
    "dataset_metadata_dataset",
    "dataset_metadata_graphalytics_nodes",
    "dataset_metadata_graphalytics_edges",
    "dataset_metadata_graphalytics_scale",
    "dataset_metadata_graphalytics_package_size",
    "dataset_metadata_graphalytics_directed",
    "dataset_metadata_person_rows",
    "dataset_metadata_person_knows_person_rows",
    "dataset_metadata_pair_table",
    "dataset_metadata_pair_rows",
    "dataset_metadata_system_name",
    "dataset_metadata_system_version",
    "dataset_metadata_system_variant",
    "dataset_metadata_system_input_prepare_s",
    "dataset_metadata_system_schema_s",
    "dataset_metadata_system_vertex_import_s",
    "dataset_metadata_system_edge_import_forward_s",
    "dataset_metadata_system_edge_import_reverse_s",
    "dataset_metadata_system_import_s",
    "dataset_metadata_system_validation_s",
    "dataset_metadata_system_total_prepare_s",
    "dataset_metadata_system_database_bytes",
]
CACHE_STUDY_FIELDS = [
    "cache_state",
    "sequence_query_count",
    "cold_query_s",
    "warm_mean_so_far_s",
    "cumulative_query_s",
    "amortized_query_s",
    "reuse_speedup_vs_rebuild",
]


@dataclass(frozen=True)
class BenchmarkOptions:
    attached_db: Path
    query_pattern: str
    pair_count: int
    pair_table: str
    vertex_count: int
    edge_count: int
    threads: int
    benchmark_prefix: Path
    recursive_max_depth: int
    build_reverse_csr: bool
    metrics_enabled: bool
    push_pull_frontier_gate: int
    deduplicate_pairs: bool
    grouped_batches: bool
    threads_per_batch: int
    max_concurrent_batches: int
    reverse_orientation_ratio: int
    source_group_ratio: int


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def run_duckdb(binary, database, sql, quiet=False):
    cmd = [str(binary), "-unsigned"]
    if quiet:
        cmd.append("-csv")
    if database is not None:
        cmd.append(str(database))
    cmd.extend(["-c", sql])
    start = time.perf_counter()
    result = subprocess.run(cmd, cwd=REPO_ROOT, text=True, capture_output=True)
    elapsed = time.perf_counter() - start
    if result.returncode != 0:
        sys.stderr.write(result.stdout)
        sys.stderr.write(result.stderr)
        raise SystemExit(result.returncode)
    return result.stdout.strip(), elapsed


def run_duckdb_timed_script_outputs(sql, timeout_s):
    script = ".timer on\n" + sql.strip() + "\n"
    result = subprocess.run(
        [str(BENCH_DUCKDB), "-unsigned", "-csv"],
        cwd=REPO_ROOT,
        text=True,
        input=script,
        capture_output=True,
        timeout=timeout_s,
    )
    output = (result.stdout + result.stderr).strip()
    if result.returncode != 0:
        sys.stderr.write(output)
        raise SystemExit(result.returncode)

    if "Error:" in output:
        raise RuntimeError(output)

    timers = []
    timed_outputs = []
    current_block = []
    for line in output.splitlines():
        match = re.match(r"Run Time \(s\): real ([0-9.]+)", line)
        if match:
            elapsed = float(match.group(1))
            timers.append(elapsed)
            block = "\n".join(current_block).strip()
            if block:
                timed_outputs.append((block, elapsed))
            current_block = []
        elif line.strip():
            current_block.append(line)
    if not timers:
        raise RuntimeError("DuckDB did not emit any .timer output:\n" + output)
    if not timed_outputs:
        raise RuntimeError("DuckDB did not emit a benchmark result row:\n" + output)
    return timed_outputs, timers


def run_duckdb_timed_script(sql, timeout_s):
    timed_outputs, timers = run_duckdb_timed_script_outputs(sql, timeout_s)
    return timed_outputs[-1][0], timers


#: DUCKPGQ_KUZU_FLAVOR=ladybug runs the Kuzu system on LadybugDB, the community fork of Kuzu (same Python API), under
#: its own database files and the system label "ladybug"; default: Kuzu itself. The fork's package is `ladybug`
#: (0.23.1 on 29 Nov 2026, Python 3.11 and later); until 0.15.3 (1 Apr 2026) it was published as `real-ladybug`,
#: which is still accepted when the newer package is absent.
KUZU_FLAVOR = os.environ.get("DUCKPGQ_KUZU_FLAVOR", "kuzu")
if KUZU_FLAVOR not in ("kuzu", "ladybug"):
    raise SystemExit(f"DUCKPGQ_KUZU_FLAVOR must be kuzu or ladybug, not {KUZU_FLAVOR}")


def require_kuzu():
    modules = ("ladybug", "real_ladybug") if KUZU_FLAVOR == "ladybug" else ("kuzu",)
    for module in modules:
        try:
            return importlib.import_module(module)
        except ImportError:
            continue
    raise SystemExit(
        f"The {modules[0]} Python package is required for --system kuzu with DUCKPGQ_KUZU_FLAVOR={KUZU_FLAVOR}. "
        f"Install it with `python3 -m pip install {modules[0]}`.")


def kuzu_store_name():
    """Directory name of the flavor's database files. A Ladybug store is tied to the version that wrote it (0.15
    and 0.23 do not read each other's files), so its directory carries the version; the stores of 0.15.3, the
    version of the first probe, stay under "ladybug"."""
    if KUZU_FLAVOR != "ladybug":
        return KUZU_FLAVOR
    try:
        version = str(getattr(require_kuzu(), "__version__", ""))
    except SystemExit:
        return KUZU_FLAVOR  # a process that never touches the system
    return "ladybug" if version.startswith("0.15") or not version else f"ladybug-{version}"


KUZU_STORE = kuzu_store_name()


def require_docker():
    docker = shutil.which("docker")
    if docker is None:
        raise SystemExit("Docker is required for --system neo4j, but the docker command was not found.")
    result = subprocess.run(
        [docker, "info", "--format", "{{.ServerVersion}}"],
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
    )
    if result.returncode != 0:
        details = result.stderr.strip() or result.stdout.strip()
        raise SystemExit(f"Docker is not available. Start Docker Desktop and retry. {details}")
    return docker


def run_checked_command(cmd, timeout_s=None):
    start = time.perf_counter()
    result = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
        timeout=timeout_s,
    )
    elapsed = time.perf_counter() - start
    if result.returncode != 0:
        sys.stderr.write(result.stdout)
        sys.stderr.write(result.stderr)
        raise RuntimeError(f"Command failed with exit code {result.returncode}: {' '.join(cmd)}")
    return result.stdout.strip(), elapsed


def directory_size(path):
    return sum(file.stat().st_size for file in path.rglob("*") if file.is_file())


def path_size(path):
    return directory_size(path) if path.is_dir() else path.stat().st_size


def command_output(cmd):
    result = subprocess.run(cmd, cwd=REPO_ROOT, text=True, capture_output=True)
    if result.returncode != 0:
        return ""
    return result.stdout.strip()


def git_metadata():
    status = command_output(["git", "status", "--porcelain"])
    return {
        "repo_commit": command_output(["git", "rev-parse", "HEAD"]),
        "repo_branch": command_output(["git", "branch", "--show-current"]),
        "repo_dirty": int(bool(status)),
    }


def benchmark_run_metadata(args, started_at, run_id):
    metadata = {
        "benchmark_run_id": run_id,
        "benchmark_started_at": started_at,
        "benchmark_system": args.system_name,
        "benchmark_profile": args.benchmark_profile,
        "benchmark_run_label": args.run_label,
        "benchmark_notes": args.notes,
        "benchmark_system_runtime_version": "",
        "host_platform": platform.platform(),
        "python_version": platform.python_version(),
        "duckdb_binary": str(BENCH_DUCKDB) if getattr(args, "system", "duckpgq") == "duckpgq" else "",
        "duckpgq_extension": str(DUCKPGQ_EXTENSION) if getattr(args, "system", "duckpgq") == "duckpgq" else "",
    }
    metadata.update(git_metadata())
    return metadata


def read_benchmark_metadata(attached_db):
    sql = """
SELECT key, value
FROM benchmark_metadata
ORDER BY key;
"""
    output, _ = run_duckdb(BENCH_DUCKDB, attached_db, sql, quiet=True)
    metadata = {}
    for row in csv.DictReader(output.splitlines()):
        metadata[f"dataset_metadata_{row['key']}"] = row["value"]
    return metadata


def read_kuzu_benchmark_metadata(dataset):
    metadata_path = graphalytics_kuzu_metadata_path(dataset)
    if not metadata_path.exists():
        raise SystemExit(
            f"Missing Kuzu benchmark metadata for {dataset}: {metadata_path}. "
            f"Run prepare --system kuzu --graphalytics-datasets {dataset} first."
        )
    raw_metadata = json.loads(metadata_path.read_text())
    return {f"dataset_metadata_{key}": value for key, value in raw_metadata.items()}


def read_neo4j_benchmark_metadata(dataset):
    metadata_path = graphalytics_neo4j_metadata_path(dataset)
    if not metadata_path.exists():
        raise SystemExit(
            f"Missing Neo4j benchmark metadata for {dataset}: {metadata_path}. "
            f"Run prepare --system neo4j --graphalytics-datasets {dataset} first."
        )
    raw_metadata = json.loads(metadata_path.read_text())
    return {f"dataset_metadata_{key}": value for key, value in raw_metadata.items()}


def is_graphalytics_target(target):
    """A benchmark target is an LDBC scale factor ("10") or a Graphalytics dataset name ("cit-Patents"); the
    Graphalytics databases carry the LDBC table names (person, person_knows_person), so every driver runs unchanged"""
    return graphalytics_name(str(target)) in GRAPHALYTICS_DATASETS


def sf_name(scale_factor):
    if is_graphalytics_target(scale_factor):
        return graphalytics_label(scale_factor)
    return f"sf{str(scale_factor).replace('.', '_')}"


def target_description(target):
    if not is_graphalytics_target(target):
        return f"SF{target}"
    name = graphalytics_name(str(target))
    return name if name in LOCAL_EDGE_LIST_DATASETS else f"Graphalytics {name}"


def resolve_target(args):
    dataset = getattr(args, "dataset", None)
    if dataset:
        if not is_graphalytics_target(dataset):
            raise SystemExit(f"Unsupported Graphalytics dataset: {dataset}. Known: {', '.join(GRAPHALYTICS_DATASETS)}")
        return graphalytics_name(dataset)
    if not getattr(args, "scale_factor", None):
        raise SystemExit("Pass --scale-factor <LDBC SF> or --dataset <Graphalytics dataset>")
    return args.scale_factor


def graphalytics_name(dataset):
    return GRAPHALYTICS_DATASET_ALIASES.get(dataset, dataset)


def expand_graphalytics_datasets(datasets):
    expanded = []
    seen = set()
    for dataset in datasets:
        key = dataset.lower()
        values = GRAPHALYTICS_DATASET_GROUPS.get(key)
        if values is None:
            values = (graphalytics_name(dataset),)
        for value in values:
            canonical = graphalytics_name(value)
            if canonical not in GRAPHALYTICS_DATASETS:
                groups = ", ".join(sorted(GRAPHALYTICS_DATASET_GROUPS))
                known = ", ".join(GRAPHALYTICS_DATASETS)
                raise SystemExit(
                    f"Unsupported Graphalytics dataset or group: {value}. "
                    f"Known groups: {groups}. Known datasets: {known}"
                )
            if canonical not in seen:
                expanded.append(canonical)
                seen.add(canonical)
    return expanded


def graphalytics_label(dataset):
    return f"graphalytics_{graphalytics_name(dataset).replace('-', '_').replace('.', '_')}"


def source_dir(scale_factor):
    return DATA_ROOT / "sources" / f"{sf_name(scale_factor)}-parquet"


def db_path(scale_factor):
    if is_graphalytics_target(scale_factor):
        return graphalytics_db_path(scale_factor)
    return DATA_ROOT / "db" / f"ldbc_{sf_name(scale_factor)}.duckdb"


def graphalytics_source_dir(dataset):
    return DATA_ROOT / "graphalytics" / "sources" / graphalytics_name(dataset)


def graphalytics_reference_dir(dataset):
    return DATA_ROOT / "graphalytics" / "references" / graphalytics_name(dataset)


def graphalytics_db_path(dataset):
    return DATA_ROOT / "graphalytics" / "db" / f"{graphalytics_name(dataset)}.duckdb"


def graphalytics_kuzu_db_path(dataset):
    return DATA_ROOT / "systems" / KUZU_STORE / "graphalytics" / f"{graphalytics_name(dataset)}.kuzu"


def graphalytics_kuzu_metadata_path(dataset):
    return graphalytics_kuzu_db_path(dataset).with_suffix(".metadata.json")


def graphalytics_neo4j_root(dataset):
    return DATA_ROOT / "systems" / "neo4j" / "graphalytics" / graphalytics_name(dataset)


def graphalytics_neo4j_data_dir(dataset):
    return graphalytics_neo4j_root(dataset) / "data"


def graphalytics_neo4j_import_dir(dataset):
    return graphalytics_neo4j_root(dataset) / "import"


def graphalytics_neo4j_logs_dir(dataset):
    return graphalytics_neo4j_root(dataset) / "logs"


def graphalytics_neo4j_metadata_path(dataset):
    return graphalytics_neo4j_root(dataset) / "metadata.json"


def neo4j_plugins_dir(image):
    image_label = re.sub(r"[^a-zA-Z0-9_.-]+", "_", image)
    return DATA_ROOT / "systems" / "neo4j" / "plugins" / image_label


def graphalytics_system_database_path(system, dataset):
    if system == "duckpgq":
        return graphalytics_db_path(dataset)
    if system == "kuzu":
        return graphalytics_kuzu_db_path(dataset)
    if system == "neo4j":
        return graphalytics_neo4j_metadata_path(dataset)
    raise ValueError(f"Unsupported benchmark system: {system}")


def graphalytics_parquet_url(dataset, kind):
    canonical = graphalytics_name(dataset)
    return f"{GRAPHALYTICS_PARQUET_BASE_URL}/{canonical}-{kind}.parquet"


def graphalytics_package_url(dataset):
    return f"https://datasets.ldbcouncil.org/graphalytics/{graphalytics_name(dataset)}.tar.zst"


def graphalytics_properties_path(dataset):
    canonical = graphalytics_name(dataset)
    return graphalytics_reference_dir(canonical) / f"{canonical}.properties"


def graphalytics_bfs_reference_path(dataset):
    canonical = graphalytics_name(dataset)
    return graphalytics_reference_dir(canonical) / f"{canonical}-BFS"


def graphalytics_bfs_pair_table_name():
    return "benchmark_pairs_graphalytics_bfs"


def find_relation_path(base_dir, relation_name):
    exact = sorted(base_dir.rglob(f"{relation_name}.parquet"))
    if exact:
        return exact[0]

    relation_dirs = [path for path in base_dir.rglob(relation_name) if path.is_dir()]
    for relation_dir in sorted(relation_dirs):
        if list(relation_dir.glob("*.parquet")):
            return relation_dir / "*.parquet"

    raise FileNotFoundError(f"Could not find {relation_name}.parquet under {base_dir}")


def generate_parquet(scale_factor, threads, force):
    out_dir = source_dir(scale_factor)
    try:
        find_relation_path(out_dir, "Person")
        find_relation_path(out_dir, "Person_knows_Person")
        if not force:
            print(f"{sf_name(scale_factor)} source parquet already exists: {out_dir}")
            return
    except FileNotFoundError:
        pass

    out_dir.parent.mkdir(parents=True, exist_ok=True)
    sql = f"""
LOAD {sql_string(GENERATOR_EXTENSION)};
CALL ldbcgen(
    sf := {scale_factor},
    target := 'files',
    output_dir := {sql_string(out_dir)},
    format := 'parquet',
    overwrite := true,
    threads := {threads}
);
"""
    print(f"Generating LDBC Parquet for {sf_name(scale_factor)} in {out_dir}")
    _, elapsed = run_duckdb(GENERATOR_DUCKDB, None, sql)
    print(f"Generated {sf_name(scale_factor)} parquet in {elapsed:.2f}s")


def materialize_database(scale_factor, pair_count, force):
    out_db = db_path(scale_factor)
    if out_db.exists() and not force:
        print(f"{sf_name(scale_factor)} DuckDB database already exists: {out_db}")
        ensure_pair_table(scale_factor, pair_count)
        return
    if out_db.exists():
        out_db.unlink()

    src_dir = source_dir(scale_factor)
    person_path = find_relation_path(src_dir, "Person")
    knows_path = find_relation_path(src_dir, "Person_knows_Person")
    out_db.parent.mkdir(parents=True, exist_ok=True)

    sql = f"""
CREATE TABLE person AS
SELECT id::BIGINT AS id
FROM read_parquet({sql_string(person_path)});

CREATE TABLE person_knows_person AS
SELECT Person1Id::BIGINT AS person1id, Person2Id::BIGINT AS person2id
FROM read_parquet({sql_string(knows_path)});

{pair_table_sql(pair_count)}

CREATE TABLE benchmark_metadata AS
SELECT *
FROM (
    VALUES
        ('scale_factor', {sql_string(scale_factor)}),
        ('person_rows', (SELECT count(*)::VARCHAR FROM person)),
        ('person_knows_person_rows', (SELECT count(*)::VARCHAR FROM person_knows_person)),
        ('pair_table', {sql_string(f"benchmark_pairs_{pair_count}")}),
        ('pair_rows', (SELECT count(*)::VARCHAR FROM benchmark_pairs_{pair_count}))
) AS metadata(key, value);

ANALYZE;
"""
    print(f"Materializing {sf_name(scale_factor)} benchmark database at {out_db}")
    _, elapsed = run_duckdb(BENCH_DUCKDB, out_db, sql)
    print(f"Materialized {sf_name(scale_factor)} database in {elapsed:.2f}s")


def materialize_local_edge_list(dataset, force):
    """Writes <dataset>-v.parquet (id) and <dataset>-e.parquet (source, target), the two files a Graphalytics download
    provides, from the dataset's local edge list; every vertex is an endpoint of an edge"""
    canonical = graphalytics_name(dataset)
    spec = LOCAL_EDGE_LIST_DATASETS[canonical]
    out_dir = graphalytics_source_dir(canonical)
    out_dir.mkdir(parents=True, exist_ok=True)
    vertex_path = out_dir / f"{canonical}-v.parquet"
    edge_path = out_dir / f"{canonical}-e.parquet"
    if vertex_path.exists() and edge_path.exists() and not force:
        print(f"{canonical} v.parquet and e.parquet already exist: {out_dir}")
        return vertex_path, edge_path

    edge_list = LOCAL_EDGE_LIST_DIR / spec["file"]
    if not edge_list.exists():
        raise SystemExit(
            f"Missing edge list for {canonical}: {edge_list}. It is {spec['member']} of {spec['archive']}; extract it "
            f"with: curl -L {spec['archive']} | tar -xzO {spec['member']} > {edge_list}, or set DUCKPGQ_EDGE_LIST_DIR "
            f"to the directory that holds {spec['file']}."
        )
    read_edges = (f"read_csv({sql_string(edge_list)}, delim = '\\t', header = false, "
                  "columns = {'src': 'BIGINT', 'dst': 'BIGINT', 'cost': 'DOUBLE'})")
    tmp_vertex_path = vertex_path.with_suffix(vertex_path.suffix + ".tmp")
    tmp_edge_path = edge_path.with_suffix(edge_path.suffix + ".tmp")
    sql = f"""
COPY (SELECT src AS source, dst AS target FROM {read_edges})
TO {sql_string(tmp_edge_path)} (FORMAT parquet);
COPY (SELECT id FROM (SELECT src AS id FROM {read_edges} UNION SELECT dst AS id FROM {read_edges}) ORDER BY id)
TO {sql_string(tmp_vertex_path)} (FORMAT parquet);
"""
    print(f"Converting {edge_list} to {out_dir}")
    _, elapsed = run_duckdb(BENCH_DUCKDB, None, sql, quiet=True)
    tmp_edge_path.replace(edge_path)
    tmp_vertex_path.replace(vertex_path)
    print(f"Converted {canonical} in {elapsed:.2f}s")
    return vertex_path, edge_path


def download_graphalytics_file(dataset, kind, force):
    canonical = graphalytics_name(dataset)
    if canonical not in GRAPHALYTICS_DATASETS:
        known = ", ".join(GRAPHALYTICS_DEFAULT_DATASETS)
        raise SystemExit(f"Unsupported Graphalytics dataset: {dataset}. Initial supported set: {known}")
    if canonical in LOCAL_EDGE_LIST_DATASETS:
        vertex_path, edge_path = materialize_local_edge_list(canonical, force)
        return vertex_path if kind == "v" else edge_path

    out_dir = graphalytics_source_dir(canonical)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{canonical}-{kind}.parquet"
    if out_path.exists() and not force:
        print(f"Graphalytics {canonical} {kind}.parquet already exists: {out_path}")
        return out_path

    url = graphalytics_parquet_url(canonical, kind)
    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
    if tmp_path.exists():
        tmp_path.unlink()

    print(f"Downloading {url}")
    start = time.perf_counter()
    request = urllib.request.Request(url, headers={"User-Agent": "curl/8.0"})
    with urllib.request.urlopen(request) as response, tmp_path.open("wb") as handle:
        while True:
            chunk = response.read(1024 * 1024)
            if not chunk:
                break
            handle.write(chunk)
    tmp_path.replace(out_path)
    elapsed = time.perf_counter() - start
    print(f"Downloaded {out_path} in {elapsed:.2f}s")
    return out_path


def download_graphalytics_dataset(dataset, force):
    vertex_path = download_graphalytics_file(dataset, "v", force)
    edge_path = download_graphalytics_file(dataset, "e", force)
    return vertex_path, edge_path


def download_url_to_file(url, out_path):
    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
    if tmp_path.exists():
        tmp_path.unlink()

    request = urllib.request.Request(url, headers={"User-Agent": "curl/8.0"})
    with urllib.request.urlopen(request) as response, tmp_path.open("wb") as handle:
        while True:
            chunk = response.read(1024 * 1024)
            if not chunk:
                break
            handle.write(chunk)
    tmp_path.replace(out_path)


def extract_graphalytics_archive_member(archive_path, member_name, out_path):
    result = subprocess.run(
        ["tar", "--zstd", "-xOf", str(archive_path), member_name],
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
    )
    if result.returncode != 0:
        sys.stderr.write(result.stdout)
        sys.stderr.write(result.stderr)
        raise SystemExit(result.returncode)
    out_path.write_text(result.stdout)


def download_graphalytics_reference_files(dataset, force):
    canonical = graphalytics_name(dataset)
    if canonical not in GRAPHALYTICS_DATASETS:
        known = ", ".join(GRAPHALYTICS_DEFAULT_DATASETS)
        raise SystemExit(f"Unsupported Graphalytics dataset: {dataset}. Initial supported set: {known}")

    ref_dir = graphalytics_reference_dir(canonical)
    ref_dir.mkdir(parents=True, exist_ok=True)
    properties_path = graphalytics_properties_path(canonical)
    bfs_path = graphalytics_bfs_reference_path(canonical)
    if canonical in LOCAL_EDGE_LIST_DATASETS:
        # No Graphalytics package: the one property the harness reads is written here, and there is no BFS reference
        # (the graphalytics_bfs pattern is not available on these graphs)
        directed = str(LOCAL_EDGE_LIST_DATASETS[canonical]["directed"]).lower()
        properties_path.write_text(f"graph.{canonical}.directed = {directed}\n")
        return properties_path, None
    if properties_path.exists() and bfs_path.exists() and not force:
        print(f"Graphalytics {canonical} properties/BFS reference already exist: {ref_dir}")
        return properties_path, bfs_path

    package_path = ref_dir / f"{canonical}.tar.zst"
    url = graphalytics_package_url(canonical)
    print(f"Downloading Graphalytics reference package {url}")
    start = time.perf_counter()
    download_url_to_file(url, package_path)
    elapsed = time.perf_counter() - start
    print(f"Downloaded reference package for {canonical} in {elapsed:.2f}s")

    extract_graphalytics_archive_member(package_path, f"{canonical}.properties", properties_path)
    extract_graphalytics_archive_member(package_path, f"{canonical}-BFS", bfs_path)
    package_path.unlink()
    return properties_path, bfs_path


def read_graphalytics_properties(dataset):
    canonical = graphalytics_name(dataset)
    properties_path = graphalytics_properties_path(canonical)
    if not properties_path.exists():
        raise SystemExit(
            f"Missing Graphalytics properties for {canonical}: {properties_path}. "
            f"Run prepare --graphalytics-datasets {canonical} first."
        )

    properties = {}
    for line in properties_path.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        properties[key.strip()] = value.strip()
    return properties


def graphalytics_bfs_source_vertex(dataset):
    canonical = graphalytics_name(dataset)
    properties = read_graphalytics_properties(canonical)
    key = f"graph.{canonical}.bfs.source-vertex"
    if key not in properties:
        raise SystemExit(f"Graphalytics BFS source vertex not found in {graphalytics_properties_path(canonical)}")
    return int(properties[key])


def graphalytics_is_directed(dataset):
    canonical = graphalytics_name(dataset)
    properties = read_graphalytics_properties(canonical)
    key = f"graph.{canonical}.directed"
    if key not in properties:
        raise SystemExit(f"Graphalytics directed flag not found in {graphalytics_properties_path(canonical)}")
    return properties[key].lower() == "true"


def graphalytics_has_weight_property(dataset):
    canonical = graphalytics_name(dataset)
    properties = read_graphalytics_properties(canonical)
    return "weight" in properties.get(f"graph.{canonical}.edge-properties.names", "").split(",")


def materialize_graphalytics_database(dataset, pair_count, force):
    canonical = graphalytics_name(dataset)
    stats = GRAPHALYTICS_DATASETS.get(canonical)
    if stats is None:
        known = ", ".join(GRAPHALYTICS_DEFAULT_DATASETS)
        raise SystemExit(f"Unsupported Graphalytics dataset: {dataset}. Initial supported set: {known}")

    out_db = graphalytics_db_path(canonical)
    if out_db.exists() and not force:
        print(f"Graphalytics {canonical} DuckDB database already exists: {out_db}")
        ensure_pair_table_for_db(out_db, graphalytics_label(canonical), pair_count)
        return
    if out_db.exists():
        out_db.unlink()

    vertex_path, edge_path = download_graphalytics_dataset(canonical, force=False)
    out_db.parent.mkdir(parents=True, exist_ok=True)
    pair_table = pair_table_name(pair_count, "random")
    directed = graphalytics_is_directed(canonical)
    weight_expr = "weight::DOUBLE" if graphalytics_has_weight_property(canonical) else "1.0::DOUBLE"
    edge_select_sql = f"""
SELECT source::BIGINT AS person1id, target::BIGINT AS person2id, {weight_expr} AS weight
FROM read_parquet({sql_string(edge_path)})
"""
    if not directed:
        edge_select_sql = f"""
SELECT source::BIGINT AS person1id, target::BIGINT AS person2id, {weight_expr} AS weight
FROM read_parquet({sql_string(edge_path)})
UNION ALL
SELECT target::BIGINT AS person1id, source::BIGINT AS person2id, {weight_expr} AS weight
FROM read_parquet({sql_string(edge_path)})
WHERE source <> target
"""

    sql = f"""
CREATE TABLE person AS
SELECT id::BIGINT AS id
FROM read_parquet({sql_string(vertex_path)});

CREATE TABLE person_knows_person AS
{edge_select_sql};

{pair_table_sql(pair_count)}

CREATE TABLE benchmark_metadata AS
SELECT *
FROM (
    VALUES
        ('dataset_kind', 'graphalytics'),
        ('dataset', {sql_string(canonical)}),
        ('graphalytics_nodes', {sql_string(stats["nodes"])}),
        ('graphalytics_edges', {sql_string(stats["edges"])}),
        ('graphalytics_scale', {sql_string(stats["scale"])}),
        ('graphalytics_package_size', {sql_string(stats["size"])}),
        ('graphalytics_directed', {sql_string(str(directed).lower())}),
        ('person_rows', (SELECT count(*)::VARCHAR FROM person)),
        ('person_knows_person_rows', (SELECT count(*)::VARCHAR FROM person_knows_person)),
        ('pair_table', {sql_string(pair_table)}),
        ('pair_rows', (SELECT count(*)::VARCHAR FROM {pair_table}))
) AS metadata(key, value);

ANALYZE;
"""
    print(f"Materializing Graphalytics {canonical} benchmark database at {out_db}")
    _, elapsed = run_duckdb(BENCH_DUCKDB, out_db, sql)
    print(f"Materialized Graphalytics {canonical} database in {elapsed:.2f}s")


def kuzu_query_single_row(conn, query):
    result = conn.execute(query)
    if hasattr(result, "get_next"):
        if not result.has_next():
            raise RuntimeError(f"Kuzu query returned no rows: {query}")
        return result.get_next()
    rows = list(result)
    if not rows:
        raise RuntimeError(f"Kuzu query returned no rows: {query}")
    return rows[0]


def kuzu_all_rows(conn, query):
    result = conn.execute(query)
    rows = []
    while result.has_next():
        rows.append(result.get_next())
    return rows


def kuzu_row_get(row, index, default=None):
    if isinstance(row, dict):
        return list(row.values())[index] if index < len(row) else default
    return row[index] if index < len(row) else default


def materialize_graphalytics_kuzu_database(dataset, threads, force):
    kuzu = require_kuzu()
    canonical = graphalytics_name(dataset)
    stats = GRAPHALYTICS_DATASETS.get(canonical)
    if stats is None:
        known = ", ".join(GRAPHALYTICS_DEFAULT_DATASETS)
        raise SystemExit(f"Unsupported Graphalytics dataset: {dataset}. Initial supported set: {known}")

    out_db = graphalytics_kuzu_db_path(canonical)
    metadata_path = graphalytics_kuzu_metadata_path(canonical)
    if out_db.exists() and not force:
        print(f"Graphalytics {canonical} Kuzu database already exists: {out_db}")
        return
    if out_db.exists():
        if out_db.is_dir():
            shutil.rmtree(out_db)
        else:
            out_db.unlink()

    vertex_path, edge_path = download_graphalytics_dataset(canonical, force=False)
    out_db.parent.mkdir(parents=True, exist_ok=True)
    directed = graphalytics_is_directed(canonical)

    print(f"Materializing Graphalytics {canonical} Kuzu database at {out_db} with {threads} threads")
    total_start = time.perf_counter()
    phase_start = time.perf_counter()
    db = kuzu.Database(str(out_db))
    conn = kuzu.Connection(db, num_threads=threads)
    conn.execute("CREATE NODE TABLE Person(id INT64 PRIMARY KEY)")
    conn.execute("CREATE REL TABLE Knows(FROM Person TO Person)")
    schema_s = time.perf_counter() - phase_start

    phase_start = time.perf_counter()
    conn.execute(f"COPY Person FROM (LOAD FROM {sql_string(vertex_path)} RETURN id)")
    vertex_import_s = time.perf_counter() - phase_start

    phase_start = time.perf_counter()
    conn.execute(f"COPY Knows FROM (LOAD FROM {sql_string(edge_path)} RETURN source, target)")
    edge_import_forward_s = time.perf_counter() - phase_start
    edge_import_reverse_s = 0.0
    if not directed:
        phase_start = time.perf_counter()
        conn.execute(
            f"""
            COPY Knows FROM (
                LOAD FROM {sql_string(edge_path)}
                WHERE source <> target
                RETURN target, source
            )
            """
        )
        edge_import_reverse_s = time.perf_counter() - phase_start

    import_s = schema_s + vertex_import_s + edge_import_forward_s + edge_import_reverse_s
    phase_start = time.perf_counter()
    person_rows = int(kuzu_row_get(kuzu_query_single_row(conn, "MATCH (p:Person) RETURN count(p.id)"), 0))
    edge_rows = int(kuzu_row_get(kuzu_query_single_row(conn, "MATCH (:Person)-[e:Knows]->(:Person) RETURN count(e)"), 0))
    validation_s = time.perf_counter() - phase_start
    conn.close()
    db.close()
    total_prepare_s = time.perf_counter() - total_start
    database_bytes = path_size(out_db)
    metadata = {
        "dataset_kind": "graphalytics",
        "dataset": canonical,
        "graphalytics_nodes": stats["nodes"],
        "graphalytics_edges": stats["edges"],
        "graphalytics_scale": stats["scale"],
        "graphalytics_package_size": stats["size"],
        "graphalytics_directed": str(directed).lower(),
        "person_rows": str(person_rows),
        "person_knows_person_rows": str(edge_rows),
        "pair_table": graphalytics_bfs_pair_table_name(),
        "pair_rows": str(person_rows),
        "system_name": "kuzu",
        "system_version": getattr(kuzu, "__version__", ""),
        "system_variant": f"persistent native graph storage, {threads} import threads",
        "system_input_prepare_s": "0.000000",
        "system_schema_s": f"{schema_s:.6f}",
        "system_vertex_import_s": f"{vertex_import_s:.6f}",
        "system_edge_import_forward_s": f"{edge_import_forward_s:.6f}",
        "system_edge_import_reverse_s": f"{edge_import_reverse_s:.6f}",
        "system_import_s": f"{import_s:.6f}",
        "system_validation_s": f"{validation_s:.6f}",
        "system_total_prepare_s": f"{total_prepare_s:.6f}",
        "system_database_bytes": str(database_bytes),
    }
    metadata_path.write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n")
    print(
        f"Materialized Graphalytics {canonical} Kuzu database: "
        f"schema={schema_s:.2f}s vertices={vertex_import_s:.2f}s "
        f"edges={edge_import_forward_s + edge_import_reverse_s:.2f}s "
        f"validation={validation_s:.2f}s total={total_prepare_s:.2f}s "
        f"size={database_bytes} bytes"
    )


def neo4j_image_version(image):
    tag = image.rsplit(":", 1)[-1]
    return tag.removesuffix("-community").removesuffix("-enterprise")


def materialize_graphalytics_neo4j_database(dataset, threads, image, force):
    docker = require_docker()
    canonical = graphalytics_name(dataset)
    stats = GRAPHALYTICS_DATASETS.get(canonical)
    if stats is None:
        known = ", ".join(GRAPHALYTICS_DEFAULT_DATASETS)
        raise SystemExit(f"Unsupported Graphalytics dataset: {dataset}. Initial supported set: {known}")

    root = graphalytics_neo4j_root(canonical)
    data_dir = graphalytics_neo4j_data_dir(canonical)
    import_dir = graphalytics_neo4j_import_dir(canonical)
    logs_dir = graphalytics_neo4j_logs_dir(canonical)
    metadata_path = graphalytics_neo4j_metadata_path(canonical)
    if metadata_path.exists() and data_dir.exists() and not force:
        print(f"Graphalytics {canonical} Neo4j database already exists: {data_dir}")
        return
    if root.exists():
        shutil.rmtree(root)

    vertex_path, edge_path = download_graphalytics_dataset(canonical, force=False)
    data_dir.mkdir(parents=True, exist_ok=True)
    import_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)
    person_path = import_dir / "person.parquet"
    knows_path = import_dir / "knows.parquet"
    directed = graphalytics_is_directed(canonical)
    edge_select_sql = f"""
SELECT source::BIGINT AS ":START_ID(Person)", target::BIGINT AS ":END_ID(Person)"
FROM read_parquet({sql_string(edge_path)})
"""
    if not directed:
        edge_select_sql = f"""
SELECT source::BIGINT AS ":START_ID(Person)", target::BIGINT AS ":END_ID(Person)"
FROM read_parquet({sql_string(edge_path)})
UNION ALL
SELECT target::BIGINT AS ":START_ID(Person)", source::BIGINT AS ":END_ID(Person)"
FROM read_parquet({sql_string(edge_path)})
WHERE source <> target
"""

    transform_sql = f"""
SET threads={threads};
COPY (
    SELECT id::BIGINT AS "id:ID(Person){{id-type:int}}"
    FROM read_parquet({sql_string(vertex_path)})
) TO {sql_string(person_path)} (FORMAT PARQUET, COMPRESSION ZSTD);
COPY ({edge_select_sql})
TO {sql_string(knows_path)} (FORMAT PARQUET, COMPRESSION ZSTD);
"""
    print(f"Preparing Neo4j Parquet input for Graphalytics {canonical}")
    _, input_prepare_s = run_duckdb(BENCH_DUCKDB, None, transform_sql)

    count_sql = f"""
SELECT (SELECT count(*) FROM read_parquet({sql_string(person_path)})) AS person_rows,
       (SELECT count(*) FROM read_parquet({sql_string(knows_path)})) AS edge_rows;
"""
    count_output, _ = run_duckdb(BENCH_DUCKDB, None, count_sql, quiet=True)
    count_rows = list(csv.DictReader(count_output.splitlines()))
    if len(count_rows) != 1:
        raise RuntimeError(f"Expected one Neo4j input count row, got: {count_output}")
    person_rows = int(count_rows[0]["person_rows"])
    edge_rows = int(count_rows[0]["edge_rows"])

    uid_gid = f"{os.getuid()}:{os.getgid()}"
    import_cmd = [
        docker,
        "run",
        "--rm",
        "--user",
        uid_gid,
        "--volume",
        f"{data_dir.resolve()}:/data",
        "--volume",
        f"{import_dir.resolve()}:/import:ro",
        "--volume",
        f"{logs_dir.resolve()}:/logs",
        image,
        "neo4j-admin",
        "database",
        "import",
        "full",
        "neo4j",
        "--overwrite-destination=true",
        "--input-type=parquet",
        "--id-type=integer",
        f"--threads={threads}",
        "--nodes=Person=/import/person.parquet",
        "--relationships=KNOWS=/import/knows.parquet",
    ]
    print(f"Bulk importing Graphalytics {canonical} into Neo4j at {data_dir}")
    _, import_s = run_checked_command(import_cmd)
    database_bytes = directory_size(data_dir)
    metadata = {
        "dataset_kind": "graphalytics",
        "dataset": canonical,
        "graphalytics_nodes": stats["nodes"],
        "graphalytics_edges": stats["edges"],
        "graphalytics_scale": stats["scale"],
        "graphalytics_package_size": stats["size"],
        "graphalytics_directed": str(directed).lower(),
        "person_rows": str(person_rows),
        "person_knows_person_rows": str(edge_rows),
        "pair_table": graphalytics_bfs_pair_table_name(),
        "pair_rows": str(person_rows),
        "system_name": "neo4j",
        "system_version": neo4j_image_version(image),
        "system_variant": "community+gds-community",
        "system_input_prepare_s": f"{input_prepare_s:.6f}",
        "system_import_s": f"{import_s:.6f}",
        "system_database_bytes": str(database_bytes),
    }
    metadata_path.write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n")
    shutil.rmtree(import_dir)
    print(
        f"Materialized Graphalytics {canonical} Neo4j database: "
        f"input={input_prepare_s:.2f}s import={import_s:.2f}s size={database_bytes} bytes"
    )


def pair_table_sql(pair_count):
    return pair_table_sql_for_shape(pair_count, "random")


def pair_table_name(pair_count, pair_shape, source_count=None, target_count=None):
    if pair_shape == "random":
        # The one-pair point is the first pair of the sample that is reachable (ensure_first_reachable_pair); its
        # table has a name of its own so that no export or copy of the earlier one-pair table is taken for it
        return ONE_PAIR_TABLE if pair_count == 1 else f"benchmark_pairs_{pair_count}"
    if pair_shape == "same_dst":
        return f"benchmark_pairs_same_dst_{pair_count}"
    if pair_shape == "same_src":
        return f"benchmark_pairs_same_src_{pair_count}"
    if pair_shape == "all_pairs":
        if source_count is None or target_count is None:
            raise ValueError("all_pairs requires source_count and target_count")
        return f"benchmark_pairs_all_pairs_s{source_count}_t{target_count}"
    raise ValueError(f"Unsupported pair shape: {pair_shape}")


def generated_pair_shape(query_pattern, pair_shape):
    if query_pattern == "point_to_point":
        return pair_shape
    if query_pattern == "sssp":
        return "same_src"
    if query_pattern == "all_pairs":
        return "all_pairs"
    if query_pattern == "graphalytics_bfs":
        return "graphalytics_bfs"
    raise ValueError(f"Unsupported query pattern: {query_pattern}")


PAIR_CANDIDATES_SQL = """
srcs AS (
    SELECT p.rowid::BIGINT AS rid, row_number() OVER (ORDER BY p.rowid) - 1 AS pos
    FROM person p WHERE EXISTS (SELECT 1 FROM person_knows_person k WHERE k.person1id = p.id)
),
dsts AS (
    SELECT p.rowid::BIGINT AS rid, row_number() OVER (ORDER BY p.rowid) - 1 AS pos
    FROM person p WHERE EXISTS (SELECT 1 FROM person_knows_person k WHERE k.person2id = p.id)
),
n AS (
    SELECT (SELECT count(*) FROM srcs)::BIGINT AS src_count, (SELECT count(*) FROM dsts)::BIGINT AS dst_count
)"""


def pair_table_sql_for_shape(pair_count, pair_shape, source_count=None, target_count=None):
    """Deterministic samples as person row ids. Sources are drawn from the vertices with an outgoing edge and
    destinations from those with an incoming edge (since 29 Oct 2026: Graphalytics generators leave many vertices
    without edges and 15% of LDBC persons have no outgoing knows edge; uniform samples measured empty searches).
    The i-th sample is the candidate at position i % count (sources) or (i * 104729 + 15485863) % count
    (destinations), so the tables are reproducible from the database alone."""
    name = pair_table_name(pair_count, pair_shape, source_count, target_count)
    if pair_shape == "random":
        return f"""
CREATE OR REPLACE TABLE {name} AS
WITH rows AS (SELECT range::BIGINT AS rn FROM range({pair_count})),
{PAIR_CANDIDATES_SQL}
SELECT s.rid AS src, d.rid AS dst
FROM rows, n
JOIN srcs s ON s.pos = rn % src_count
JOIN dsts d ON d.pos = (rn * 104729 + 15485863) % dst_count
ORDER BY rn;
"""
    if pair_shape == "same_dst":
        return f"""
CREATE OR REPLACE TABLE {name} AS
WITH rows AS (SELECT range::BIGINT AS rn FROM range({pair_count})),
{PAIR_CANDIDATES_SQL}
SELECT s.rid AS src, d.rid AS dst
FROM rows, n
JOIN srcs s ON s.pos = rn % src_count
JOIN dsts d ON d.pos = 15485863 % dst_count
ORDER BY rn;
"""
    if pair_shape == "same_src":
        return f"""
CREATE OR REPLACE TABLE {name} AS
WITH rows AS (SELECT range::BIGINT AS rn FROM range({pair_count})),
{PAIR_CANDIDATES_SQL}
SELECT s.rid AS src, d.rid AS dst
FROM rows, n
JOIN srcs s ON s.pos = 0
JOIN dsts d ON d.pos = (rn * 104729 + 15485863) % dst_count
ORDER BY rn;
"""
    if pair_shape == "all_pairs":
        if source_count is None:
            source_count = pair_count
        if target_count is None:
            target_count = pair_count
        return f"""
CREATE OR REPLACE TABLE {name} AS
WITH src_rows AS (SELECT range::BIGINT AS src_rn FROM range({source_count})),
dst_rows AS (SELECT range::BIGINT AS dst_rn FROM range({target_count})),
{PAIR_CANDIDATES_SQL}
SELECT s.rid AS src, d.rid AS dst
FROM src_rows, dst_rows, n
JOIN srcs s ON s.pos = src_rn % src_count
JOIN dsts d ON d.pos = dst_rn % dst_count
ORDER BY src_rn, dst_rn;
"""
    raise ValueError(f"Unsupported pair shape: {pair_shape}")


def pair_profile_sql(pair_table):
    return f"""
WITH pairs AS (
    SELECT src, dst
    FROM {pair_table}
),
unique_pairs AS (
    SELECT src, dst
    FROM pairs
    GROUP BY src, dst
)
SELECT count(*)::BIGINT AS pair_table_rows,
       count(DISTINCT src)::BIGINT AS distinct_src_count,
       count(DISTINCT dst)::BIGINT AS distinct_dst_count,
       (SELECT count(*)::BIGINT FROM unique_pairs) AS unique_pair_count,
       (count(*) - (SELECT count(*) FROM unique_pairs))::BIGINT AS duplicate_pair_count,
       coalesce(sum(CASE WHEN src = dst THEN 1 ELSE 0 END), 0)::BIGINT AS self_pair_count
FROM pairs;
"""


ONE_PAIR_TABLE = "benchmark_pairs_1_reachable"
#: Rows of the sample that are tried for the one-pair point
ONE_PAIR_CANDIDATES = 256


def ensure_first_reachable_pair(out_db, label):
    """The table of the one-pair point: the first pair of the random sample that has a path. The sample's first
    pair is unreachable on LDBC SF100 and on wiki-Talk (16 Dec 2026), where the point then timed a search that
    ends empty; on the other graphs the first pair is reachable and stays the pair. The first ONE_PAIR_CANDIDATES
    rows of the sample are searched over the benchmark's CSR index; a pair of a vertex with itself does not count.
    Which row it is, its keys and its length are kept in the table benchmark_pair_choice and printed. Without the
    index, or when none of the rows has a path, the sample's first pair is taken and that is said."""
    sample = f"""WITH rows AS (SELECT range::BIGINT AS rn FROM range({ONE_PAIR_CANDIDATES})),
{PAIR_CANDIDATES_SQL}
SELECT rn, s.rid AS src, d.rid AS dst
FROM rows, n
JOIN srcs s ON s.pos = rn % src_count
JOIN dsts d ON d.pos = (rn * 104729 + 15485863) % dst_count"""
    key = f"csr-index|ldbc|main|person_knows_person|{CSR_INDEX_NAME}"
    searched = f"""LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}
SET experimental_path_finding_operator=true;
ATTACH {sql_string(out_db)} AS ldbc;
USE ldbc;
CREATE OR REPLACE TEMP TABLE one_pair_sample AS {sample};
CREATE OR REPLACE TEMP TABLE one_pair_keys AS SELECT p.rn, a.id::BIGINT AS src, b.id::BIGINT AS dst
FROM one_pair_sample p JOIN person a ON a.rowid = p.src JOIN person b ON b.rowid = p.dst;
CREATE OR REPLACE TEMP TABLE one_pair_lengths AS SELECT rn, iterativelengthoperator(src, dst, 0::BIGINT, 0::BIGINT, {sql_string(key)}) AS len FROM one_pair_keys;
CREATE OR REPLACE TABLE benchmark_pair_choice AS
SELECT {sql_string(ONE_PAIR_TABLE)} AS pair_table, p.rn AS sample_row, p.src, p.dst, k.src AS src_key, k.dst AS dst_key, l.len AS length
FROM one_pair_sample p JOIN one_pair_keys k USING (rn) JOIN one_pair_lengths l USING (rn)
WHERE l.len > 0 ORDER BY p.rn LIMIT 1;
"""
    fallback = f"""LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}
ATTACH {sql_string(out_db)} AS ldbc;
USE ldbc;
CREATE OR REPLACE TABLE benchmark_pair_choice AS
SELECT {sql_string(ONE_PAIR_TABLE)} AS pair_table, p.rn AS sample_row, p.src, p.dst, a.id::BIGINT AS src_key, b.id::BIGINT AS dst_key, NULL::BIGINT AS length
FROM ({sample}) p JOIN person a ON a.rowid = p.src JOIN person b ON b.rowid = p.dst WHERE p.rn = 0;
"""
    finish = f"""CREATE OR REPLACE TABLE {ONE_PAIR_TABLE} AS SELECT src, dst FROM benchmark_pair_choice;
ANALYZE {ONE_PAIR_TABLE};
SELECT 'pair_choice', sample_row, src_key, dst_key, coalesce(length::VARCHAR, 'not searched') FROM benchmark_pair_choice;
CHECKPOINT ldbc;
"""
    reason = ""
    try:
        out = run_duckdb(BENCH_DUCKDB, None, searched + f"SELECT 'chosen', count(*) FROM benchmark_pair_choice;\n", quiet=True)[0]
        if "chosen,1" not in out.replace(" ", ""):
            reason = f"none of the first {ONE_PAIR_CANDIDATES} pairs of the sample has a path"
    except (RuntimeError, subprocess.CalledProcessError, SystemExit) as error:
        reason = f"the sample could not be searched over the index ({str(error).strip().splitlines()[-1][:120]})"
    if reason:
        run_duckdb(BENCH_DUCKDB, None, fallback, quiet=True)
    # The extension is loaded for these as well: a checkpoint of a table with a CSR index needs the index type
    out = run_duckdb(BENCH_DUCKDB, None, f"LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}\n"
                     f"ATTACH {sql_string(out_db)} AS ldbc;\nUSE ldbc;\n" + finish, quiet=True)[0]
    chosen = next((line for line in out.splitlines() if line.startswith("pair_choice,")), "pair_choice,?,?,?,?").split(",")
    print(f"{label} one-pair point: row {chosen[1]} of the sample, {chosen[2]} -> {chosen[3]}, length {chosen[4]}"
          + (f" (the sample's first pair: {reason})" if reason else ""))


def ensure_pair_table_for_db(out_db, label, pair_count, pair_shape="random", source_count=None, target_count=None):
    if not out_db.exists():
        return
    if pair_shape == "random" and pair_count == 1:
        ensure_first_reachable_pair(out_db, label)
        return

    table_name = pair_table_name(pair_count, pair_shape, source_count, target_count)
    sql = f"""
{pair_table_sql_for_shape(pair_count, pair_shape, source_count, target_count)}
ANALYZE {table_name};
"""
    print(f"Ensuring {label} {table_name} exists")
    _, elapsed = run_duckdb(BENCH_DUCKDB, out_db, sql)
    print(f"Prepared {table_name} for {label} in {elapsed:.2f}s")


def ensure_pair_table(scale_factor, pair_count, pair_shape="random", source_count=None, target_count=None):
    ensure_pair_table_for_db(db_path(scale_factor), sf_name(scale_factor), pair_count, pair_shape, source_count, target_count)


def grouped_pair_table_name(pair_count, destinations):
    return f"benchmark_pairs_grouped_{pair_count}_d{destinations}"


def ensure_grouped_pair_table(scale_factor, pair_count, destinations):
    """pair_count / destinations sources with `destinations` random destinations each: the random pairs of
    benchmark_pairs_<pair_count> in the order of (src, dst), row i with the source of row (i // destinations) *
    destinations. The all_pairs shape gives every source the same destinations (few distinct destinations, which the
    operator searches in the reverse orientation); here every source has its own."""
    ensure_pair_table(scale_factor, pair_count, "random")
    name = grouped_pair_table_name(pair_count, destinations)
    sql = f"""
CREATE OR REPLACE TABLE {name} AS
WITH base AS (SELECT src, dst, row_number() OVER (ORDER BY src, dst) - 1 AS i FROM {pair_table_name(pair_count, "random")})
SELECT s.src AS src, b.dst AS dst
FROM base b JOIN base s ON s.i = (b.i // {destinations}) * {destinations}
ORDER BY b.i;
ANALYZE {name};
"""
    run_duckdb(BENCH_DUCKDB, db_path(scale_factor), sql)
    return name


def ensure_graphalytics_bfs_pair_table(attached_db, dataset):
    canonical = graphalytics_name(dataset)
    table_name = graphalytics_bfs_pair_table_name()
    source_vertex = graphalytics_bfs_source_vertex(canonical)
    sql = f"""
CREATE OR REPLACE TABLE {table_name} AS
WITH source_vertex AS (
    SELECT rowid::BIGINT AS src
    FROM person
    WHERE id = {source_vertex}
)
SELECT source_vertex.src, person.rowid::BIGINT AS dst
FROM source_vertex, person;
ANALYZE {table_name};
"""
    print(f"Ensuring {graphalytics_label(canonical)} {table_name} exists for BFS source vertex {source_vertex}")
    _, elapsed = run_duckdb(BENCH_DUCKDB, attached_db, sql)
    print(f"Prepared {table_name} for {graphalytics_label(canonical)} in {elapsed:.2f}s")
    return table_name, source_vertex


def graphalytics_bfs_reference_profile(dataset):
    canonical = graphalytics_name(dataset)
    reference_path = graphalytics_bfs_reference_path(canonical)
    if not reference_path.exists():
        raise SystemExit(
            f"Missing Graphalytics BFS reference for {canonical}: {reference_path}. "
            f"Run prepare --graphalytics-datasets {canonical} first."
        )
    sql = f"""
WITH reference AS (
    SELECT vertex_id, distance
    FROM read_csv(
        {sql_string(reference_path)},
        delim = ' ',
        header = false,
        columns = {{'vertex_id': 'BIGINT', 'distance': 'BIGINT'}}
    )
),
reachable AS (
    SELECT distance
    FROM reference
    WHERE distance <> {GRAPHALYTICS_BFS_UNREACHABLE}
)
SELECT (SELECT count(*)::BIGINT FROM reference) AS pair_count,
       (SELECT count(*)::BIGINT FROM reachable) AS reachable_count,
       (SELECT sum(distance)::BIGINT FROM reachable) AS total_len,
       (SELECT min(distance)::BIGINT FROM reachable) AS min_len,
       (SELECT max(distance)::BIGINT FROM reachable) AS max_len;
"""
    output, _ = run_duckdb(BENCH_DUCKDB, None, sql, quiet=True)
    rows = list(csv.DictReader(output.splitlines()))
    if len(rows) != 1:
        raise RuntimeError(f"Expected one Graphalytics BFS reference profile row for {canonical}, got: {output}")
    return rows[0]


def read_pair_profile(attached_db, pair_table):
    output, _ = run_duckdb(BENCH_DUCKDB, attached_db, pair_profile_sql(pair_table), quiet=True)
    rows = list(csv.DictReader(output.splitlines()))
    if len(rows) != 1:
        raise RuntimeError(f"Expected one pair profile row for {pair_table}, got: {output}")
    return rows[0]


def prepare(args):
    if args.system != "duckpgq" and not args.graphalytics_datasets:
        raise SystemExit(f"prepare --system {args.system} currently supports only --graphalytics-datasets")

    if args.graphalytics_datasets:
        datasets = expand_graphalytics_datasets(args.graphalytics_datasets)
        for dataset in datasets:
            canonical = graphalytics_name(dataset)
            download_graphalytics_dataset(canonical, args.force)
            download_graphalytics_reference_files(canonical, args.force)
            if args.system == "duckpgq":
                materialize_graphalytics_database(canonical, args.pairs, args.force or args.force_materialize)
            elif args.system == "kuzu":
                materialize_graphalytics_kuzu_database(
                    canonical,
                    args.threads,
                    args.force or args.force_materialize,
                )
            elif args.system == "neo4j":
                materialize_graphalytics_neo4j_database(
                    canonical,
                    args.threads,
                    args.neo4j_image,
                    args.force or args.force_materialize,
                )
            else:
                raise SystemExit(f"Unsupported benchmark system: {args.system}")
        return

    for scale_factor in args.scale_factors:
        generate_parquet(scale_factor, args.threads, args.force)
        materialize_database(scale_factor, args.pairs, args.force)


def benchmark_target(args):
    dataset = getattr(args, "dataset", None)
    if dataset:
        canonical = graphalytics_name(dataset)
        if canonical not in GRAPHALYTICS_DATASETS:
            known = ", ".join(GRAPHALYTICS_DEFAULT_DATASETS)
            raise SystemExit(f"Unsupported Graphalytics dataset: {dataset}. Initial supported set: {known}")
        return canonical, graphalytics_label(canonical), graphalytics_db_path(canonical)

    if not args.scale_factor:
        raise SystemExit("Missing --scale-factor for LDBC run, or pass --dataset for a Graphalytics run.")
    return args.scale_factor, sf_name(args.scale_factor), db_path(args.scale_factor)


def csr_cte(schema_prefix, compact=False, validated_edges=False):
    person = f"{schema_prefix}.person"
    knows = f"{schema_prefix}.person_knows_person"
    edge_function = "create_compact_csr_edge" if compact else "create_csr_edge"
    edge_id_argument = "" if compact else ",\n        k.rowid"
    edge_count = (
        f"(SELECT count() FROM {knows})"
        if validated_edges
        else f"(SELECT count() FROM {knows} k JOIN {person} a ON a.id = k.person1id "
        f"JOIN {person} c ON c.id = k.person2id)"
    )
    return f"""
WITH csr_cte AS (
    SELECT cast(min({edge_function}(
        0,
        (SELECT count(a.id) FROM {person} a),
        CAST((
            SELECT sum(create_csr_vertex(
                0,
                (SELECT count(a.id) FROM {person} a),
                sub.dense_id,
                sub.cnt))
            FROM (
                SELECT a.rowid AS dense_id, count(k.person1id) AS cnt
                FROM {person} a
                LEFT JOIN {knows} k ON k.person1id = a.id
                GROUP BY a.rowid
            ) sub
        ) AS BIGINT),
        {edge_count},
        a.rowid,
        c.rowid{edge_id_argument}
    )) AS BIGINT) AS csr_id
    FROM {knows} k
    JOIN {person} a ON a.id = k.person1id
    JOIN {person} c ON c.id = k.person2id
)
"""


def operator_settings_sql(options):
    reverse_value = "true" if options.build_reverse_csr else "false"
    metrics_value = "true" if options.metrics_enabled else "false"
    dedupe_value = "true" if options.deduplicate_pairs else "false"
    grouped_value = "true" if options.grouped_batches else "false"
    return f"""
SET experimental_path_finding_operator_benchmark={metrics_value};
SET experimental_path_finding_operator_benchmark_prefix={sql_string(options.benchmark_prefix)};
SET experimental_path_finding_operator_build_reverse_csr={reverse_value};
SET experimental_path_finding_operator_deduplicate_pairs={dedupe_value};
SET experimental_path_finding_operator_grouped_batches={grouped_value};
SET experimental_path_finding_operator_threads_per_batch={options.threads_per_batch};
SET experimental_path_finding_operator_max_concurrent_batches={options.max_concurrent_batches};
SET experimental_path_finding_operator_reverse_orientation_ratio={options.reverse_orientation_ratio};
SET experimental_path_finding_operator_source_group_ratio={options.source_group_ratio};
"""


def operator_sql(options):
    pairs = f"ldbc.{options.pair_table}"
    return operator_settings_sql(options) + f"""
SELECT 'operator' AS mode, count(*) AS pair_count, count(len) AS reachable_count,
       sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len
FROM (
    SELECT src, dst, iterativelengthoperator(
        src, dst,
        struct_pack(src := pathfinding_edge_src, dst := pathfinding_edge_dst),
        {options.vertex_count}::BIGINT, {options.edge_count}::BIGINT,
        {sql_string(f"graph:{options.attached_db}")}) AS len
    FROM {pairs},
        (SELECT a.rowid::BIGINT AS pathfinding_edge_src,
                c.rowid::BIGINT AS pathfinding_edge_dst
         FROM ldbc.person_knows_person k
         JOIN ldbc.person a ON a.id = k.person1id
         JOIN ldbc.person c ON c.id = k.person2id) pathfinding_edges
);
"""


def precounted_operator_sql(options):
    pairs = f"ldbc.{options.pair_table}"
    return operator_settings_sql(options) + f"""
SELECT 'precounted_operator' AS mode, count(*) AS pair_count, count(len) AS reachable_count,
       sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len
FROM (
    SELECT src, dst, iterativelengthoperator(
        src, dst,
        struct_pack(src := pathfinding_count_src, dst := pathfinding_count_dst),
        struct_pack(src := pathfinding_edge_src, dst := pathfinding_edge_dst),
        {options.vertex_count}::BIGINT, {options.edge_count}::BIGINT,
        {sql_string(f"graph:{options.attached_db}")}) AS len
    FROM {pairs},
        (SELECT a.rowid::BIGINT AS pathfinding_count_src,
                c.rowid::BIGINT AS pathfinding_count_dst
         FROM ldbc.person_knows_person k
         JOIN ldbc.person a ON a.id = k.person1id
         JOIN ldbc.person c ON c.id = k.person2id) pathfinding_counts,
        (SELECT a.rowid::BIGINT AS pathfinding_edge_src,
                c.rowid::BIGINT AS pathfinding_edge_dst
         FROM ldbc.person_knows_person k
         JOIN ldbc.person a ON a.id = k.person1id
         JOIN ldbc.person c ON c.id = k.person2id) pathfinding_edges
);
"""


def sql_match_graph_setup_sql():
    return """
CREATE PROPERTY GRAPH pathfinding_benchmark_pg
VERTEX TABLES (
    ldbc.person PROPERTIES (id) LABEL Person
)
EDGE TABLES (
    ldbc.person_knows_person
        SOURCE KEY (person1id) REFERENCES ldbc.person (id)
        DESTINATION KEY (person2id) REFERENCES ldbc.person (id)
        LABEL Knows
);
"""


def sql_match_graphalytics_bfs_sql(options, source_vertex):
    return operator_settings_sql(options) + f"""
SELECT 'sql_match_cache' AS mode,
       {options.pair_count}::BIGINT AS pair_count,
       count(*) AS reachable_count,
       sum(len)::BIGINT AS total_len,
       min(len)::BIGINT AS min_len,
       max(len)::BIGINT AS max_len
FROM GRAPH_TABLE(pathfinding_benchmark_pg
    MATCH p = ANY SHORTEST
        (a:Person WHERE a.id = {source_vertex})-[k:Knows]->*(b:Person)
    COLUMNS (a.id AS src, b.id AS dst, path_length(p) AS len)
);
"""


CSR_INDEX_NAME = "pathfinding_benchmark_csr"
# Key format of the operator's cache-only marker for a CSR index: csr-index|catalog|schema|table|index
CSR_INDEX_KEY = f"csr-index|ldbc|main|person_knows_person|{CSR_INDEX_NAME}"


# The benchmark's directed index stores the reverse side (decided 18 Nov 2026 for the freeze after rc13): one pair,
# or a few sources with one destination each, is then searched from both ends, and many sources to one destination
# from the destination. The undirected index needs no option: its forward partitions serve both sides.
CSR_INDEX_OPTIONS = "reverse = true"


def create_csr_index_sql(if_not_exists=True):
    clause = "IF NOT EXISTS " if if_not_exists else ""
    return (f"CREATE INDEX {clause}{CSR_INDEX_NAME} ON ldbc.person_knows_person USING CSR (person1id, person2id) "
            f"WITH ({CSR_INDEX_OPTIONS});\n")


def drop_index_without_options(database, index_name, options, threads):
    """Drops `index_name` of the database when it exists without `options` in its definition (a database prepared
    before 18 Nov 2026 holds the benchmark index without the reverse side; CREATE INDEX IF NOT EXISTS would keep
    it). Returns whether an index was dropped."""
    if not options:
        return False
    out = run_duckdb(BENCH_DUCKDB, None,
                     f"LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()} ATTACH {sql_string(database)} AS ldbc (READ_ONLY); "
                     f"SELECT 'definition', sql FROM duckdb_indexes() WHERE database_name = 'ldbc' "
                     f"AND index_name = {sql_string(index_name)};", quiet=True)[0]
    definition = next((line for line in out.splitlines() if line.startswith("definition")), None)
    wanted = re.sub(r"\s+", "", options)
    if definition is None or wanted in re.sub(r"\s+", "", definition):
        return False
    print(f"Replacing index {index_name}: it was created without WITH ({options})")
    run_duckdb(BENCH_DUCKDB, None,
               f"LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()} SET threads={threads}; ATTACH {sql_string(database)} AS ldbc; "
               f"DROP INDEX ldbc.main.{index_name}; CHECKPOINT ldbc;", quiet=True)
    return True


def index_build_sql(options):
    """Rebuilds the CSR index; the build is the timed statement before the result row."""
    return f"""
DROP INDEX IF EXISTS ldbc.main.{CSR_INDEX_NAME};
{create_csr_index_sql(if_not_exists=False)}
SELECT 'index_build' AS mode, 0::BIGINT AS pair_count, NULL::BIGINT AS reachable_count,
       NULL::BIGINT AS total_len, NULL::BIGINT AS min_len, NULL::BIGINT AS max_len;
"""


def index_query_sql(options, mode_label):
    """Path lengths over the persisted CSR index; pairs are mapped from row ids to vertex keys.

    The pairs are materialized (untimed) with the keys as the first two columns: the path-finding
    operator reads src and dst from columns 0 and 1 of its pair input, and the row-id joins would
    otherwise place the hash-join build side first (observed on SF1, 21 Oct 2026: reversed pairs).
    """
    pairs = f"ldbc.{options.pair_table}"
    return operator_settings_sql(options) + create_csr_index_sql() + f"""
CREATE OR REPLACE TEMP TABLE pathfinding_index_pairs AS
SELECT a.id::BIGINT AS src, b.id::BIGINT AS dst
FROM {pairs} p
JOIN ldbc.person a ON a.rowid = p.src
JOIN ldbc.person b ON b.rowid = p.dst;
SELECT {sql_string(mode_label)} AS mode, count(*) AS pair_count, count(len) AS reachable_count,
       sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len
FROM (
    SELECT iterativelengthoperator(
        src, dst, 0::BIGINT, 0::BIGINT, {sql_string(CSR_INDEX_KEY)}) AS len
    FROM pathfinding_index_pairs
);
"""


def index_operator_sql(options):
    return index_query_sql(options, "index_operator")


def index_operator_warm_sql(options):
    """Same query twice in one process: the first call pays the lazy deserialization of the persisted index (and
    any other first-use cost), the second is timed as the resident-index query."""
    sql = index_query_sql(options, "index_operator_warm")
    statements = sql.rstrip().rstrip(";").rsplit(";", 1)
    if len(statements) != 2:
        raise RuntimeError("index_operator_warm expects the timed SELECT to be the last statement")
    return sql.rstrip() + "\n" + statements[1].strip() + ";\n"


def cached_operator_sql(options):
    # Warm repeats of --mode cached_operator read the persisted CSR index (the in-memory cache was removed)
    return index_query_sql(options, "cached_operator")


def legacy_operator_sql(options):
    pairs = f"ldbc.{options.pair_table}"
    reverse_value = "true" if options.build_reverse_csr else "false"
    metrics_value = "true" if options.metrics_enabled else "false"
    dedupe_value = "true" if options.deduplicate_pairs else "false"
    grouped_value = "true" if options.grouped_batches else "false"
    return f"""
SET experimental_path_finding_operator_benchmark={metrics_value};
SET experimental_path_finding_operator_benchmark_prefix={sql_string(options.benchmark_prefix)};
SET experimental_path_finding_operator_build_reverse_csr={reverse_value};
SET experimental_path_finding_operator_deduplicate_pairs={dedupe_value};
SET experimental_path_finding_operator_grouped_batches={grouped_value};
SET experimental_path_finding_operator_threads_per_batch={options.threads_per_batch};
SET experimental_path_finding_operator_max_concurrent_batches={options.max_concurrent_batches};
SET experimental_path_finding_operator_reverse_orientation_ratio={options.reverse_orientation_ratio};
SET experimental_path_finding_operator_source_group_ratio={options.source_group_ratio};
{csr_cte("ldbc", compact=True, validated_edges=True)}
SELECT 'legacy_operator' AS mode, count(*) AS pair_count, count(len) AS reachable_count,
       sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len
FROM (
    SELECT src, dst, iterativelengthoperator(src, dst, csr_id) AS len
    FROM {pairs}, csr_cte
);
"""


def bidirectional_operator_sql(options):
    pairs = f"ldbc.{options.pair_table}"
    reverse_value = "true" if options.build_reverse_csr else "false"
    metrics_value = "true" if options.metrics_enabled else "false"
    dedupe_value = "true" if options.deduplicate_pairs else "false"
    return f"""
SET experimental_path_finding_operator_benchmark={metrics_value};
SET experimental_path_finding_operator_benchmark_prefix={sql_string(options.benchmark_prefix)};
SET experimental_path_finding_operator_build_reverse_csr={reverse_value};
SET experimental_path_finding_operator_deduplicate_pairs={dedupe_value};
{csr_cte("ldbc", compact=True, validated_edges=True)}
SELECT 'bidirectional_operator' AS mode, count(*) AS pair_count, count(len) AS reachable_count,
       sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len
FROM (
    SELECT src, dst, bidirectionaliterativelengthoperator(src, dst, csr_id) AS len
    FROM {pairs}, csr_cte
);
"""


def pushpull_operator_sql(options):
    pairs = f"ldbc.{options.pair_table}"
    reverse_value = "true" if options.build_reverse_csr else "false"
    metrics_value = "true" if options.metrics_enabled else "false"
    dedupe_value = "true" if options.deduplicate_pairs else "false"
    return f"""
SET experimental_path_finding_operator_benchmark={metrics_value};
SET experimental_path_finding_operator_benchmark_prefix={sql_string(options.benchmark_prefix)};
SET experimental_path_finding_operator_build_reverse_csr={reverse_value};
SET experimental_path_finding_operator_push_pull_frontier_gate={options.push_pull_frontier_gate};
SET experimental_path_finding_operator_deduplicate_pairs={dedupe_value};
{csr_cte("ldbc", compact=True, validated_edges=True)}
SELECT 'pushpull_operator' AS mode, count(*) AS pair_count, count(len) AS reachable_count,
       sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len
FROM (
    SELECT src, dst, pushpulliterativelengthoperator(src, dst, csr_id) AS len
    FROM {pairs}, csr_cte
);
"""


def csr_sql(options):
    return f"""
{csr_cte("ldbc", compact=True, validated_edges=True)}
SELECT 'csr' AS mode, 0::BIGINT AS pair_count, NULL::BIGINT AS reachable_count,
       NULL::BIGINT AS total_len, NULL::BIGINT AS min_len, NULL::BIGINT AS max_len
FROM csr_cte;
"""


def scalar_sql(options):
    pairs = f"ldbc.{options.pair_table}"
    person = "ldbc.person"
    return f"""
{csr_cte("ldbc")},
csr_ready AS (
    SELECT multiply(0, count(csr_cte.csr_id)) AS temp
    FROM csr_cte
)
SELECT 'scalar' AS mode, count(*) AS pair_count, count(len) AS reachable_count,
       sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len
FROM (
    SELECT (__x.temp * 0 + iterativelength(0, (SELECT count(*) FROM {person}), p.src, p.dst)) AS len
    FROM {pairs} p
    CROSS JOIN csr_ready __x
);
"""


def recursive_sql(options):
    pairs = f"ldbc.{options.pair_table}"
    return f"""
WITH RECURSIVE
pairs AS (
    SELECT rowid::BIGINT AS pair_id, src, dst
    FROM {pairs}
),
targets AS (
    SELECT DISTINCT dst
    FROM pairs
),
edges AS (
    SELECT a.rowid::BIGINT AS src, c.rowid::BIGINT AS dst
    FROM ldbc.person_knows_person k
    JOIN ldbc.person a ON a.id = k.person1id
    JOIN ldbc.person c ON c.id = k.person2id
),
dvr(here, there, len) USING KEY (here, there) AS (
    SELECT edges.src, edges.dst, 1::BIGINT AS len
    FROM edges
    JOIN targets ON targets.dst = edges.dst
    UNION ALL (
        SELECT edges.src, dvr.there, dvr.len + 1 AS len
        FROM dvr
        JOIN edges ON edges.dst = dvr.here
        LEFT JOIN recurring.dvr rec ON rec.here = edges.src AND rec.there = dvr.there
        WHERE edges.src <> dvr.there
          AND dvr.len < {options.recursive_max_depth}
          AND dvr.len + 1 < coalesce(rec.len, 9223372036854775807)
        ORDER BY len DESC
    )
),
lengths AS (
    SELECT pairs.pair_id,
           CASE WHEN pairs.src = pairs.dst THEN 0 ELSE dvr.len END AS len
    FROM pairs
    LEFT JOIN dvr ON dvr.here = pairs.src AND dvr.there = pairs.dst
)
SELECT 'recursive' AS mode, count(*) AS pair_count, count(len) AS reachable_count,
       sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len
FROM lengths;
"""


def recursive_sssp_sql(options):
    pairs = f"ldbc.{options.pair_table}"
    return f"""
WITH RECURSIVE
pairs AS (
    SELECT rowid::BIGINT AS pair_id, src, dst
    FROM {pairs}
),
sources AS (
    SELECT DISTINCT src
    FROM pairs
),
edges AS (
    SELECT a.rowid::BIGINT AS src, c.rowid::BIGINT AS dst
    FROM ldbc.person_knows_person k
    JOIN ldbc.person a ON a.id = k.person1id
    JOIN ldbc.person c ON c.id = k.person2id
),
reach(source, here, len) USING KEY (source, here) AS (
    SELECT sources.src AS source, sources.src AS here, 0::BIGINT AS len
    FROM sources
    UNION ALL (
        SELECT reach.source, edges.dst, reach.len + 1 AS len
        FROM reach
        JOIN edges ON edges.src = reach.here
        LEFT JOIN recurring.reach rec ON rec.source = reach.source AND rec.here = edges.dst
        WHERE reach.len < {options.recursive_max_depth}
          AND reach.len + 1 < coalesce(rec.len, 9223372036854775807)
        ORDER BY len DESC
    )
),
lengths AS (
    SELECT pairs.pair_id, reach.len
    FROM pairs
    LEFT JOIN reach ON reach.source = pairs.src AND reach.here = pairs.dst
)
SELECT 'recursive' AS mode, count(*) AS pair_count, count(len) AS reachable_count,
       sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len
FROM lengths;
"""


def setup_sql(options):
    return f"""
LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}
SET threads={options.threads};
SET experimental_path_finding_operator=true;
ATTACH {sql_string(options.attached_db)} AS ldbc;
-- Initializes DuckPGQState and its internal catalog table outside the timed query.
-- The CSR id is deliberately absent, so this does not build or retain graph state.
SELECT delete_csr(2147483647) AS duckpgq_state_init;
"""


def parse_csv_row(output):
    rows = list(csv.DictReader(output.splitlines()))
    if len(rows) != 1:
        raise ValueError(f"Expected one CSV result row, got {len(rows)} rows: {output}")
    return rows[0]


def benchmark_modes(mode):
    if mode == "both":
        return ["operator", "scalar"]
    if mode == "operators":
        return ["operator", "pushpull_operator", "bidirectional_operator"]
    if mode == "all":
        return ["operator", "pushpull_operator", "bidirectional_operator", "scalar", "recursive"]
    if mode == "operator_comparison":
        return ["operator", "legacy_operator"]
    if mode == "index":
        return ["index_build", "index_operator"]
    if mode == "index_comparison":
        return ["operator", "index_build", "index_operator", "index_operator_warm"]
    return [mode]


def mode_sql(mode, options):
    if mode == "operator":
        return operator_sql(options)
    if mode == "precounted_operator":
        return precounted_operator_sql(options)
    if mode == "index_build":
        return index_build_sql(options)
    if mode == "index_operator":
        return index_operator_sql(options)
    if mode == "index_operator_warm":
        return index_operator_warm_sql(options)
    if mode == "legacy_operator":
        return legacy_operator_sql(options)
    if mode == "bidirectional_operator":
        return bidirectional_operator_sql(options)
    if mode == "pushpull_operator":
        return pushpull_operator_sql(options)
    if mode == "csr":
        return csr_sql(options)
    if mode == "scalar":
        return scalar_sql(options)
    if mode == "recursive":
        if options.query_pattern == "sssp" or options.query_pattern == "graphalytics_bfs":
            return recursive_sssp_sql(options)
        return recursive_sql(options)
    raise ValueError(f"Unsupported benchmark mode: {mode}")


def recursive_depth_hint(row, expected, actual):
    if row["mode"] != "recursive" or row.get("recursive_max_depth", "") == "":
        return ""

    depth = int(row["recursive_max_depth"])
    actual_max = int(actual["max_len"]) if actual["max_len"] else -1
    expected_reachable = int(expected["reachable_count"]) if expected["reachable_count"] else 0
    actual_reachable = int(actual["reachable_count"]) if actual["reachable_count"] else 0
    if actual_max >= depth or actual_reachable < expected_reachable:
        return f" Recursive SQL is capped by --recursive-max-depth={depth}; increase it for a fair comparison."
    return ""


def verify_result_rows(results):
    result_keys = ["pair_count", "reachable_count", "total_len", "min_len", "max_len"]
    for repeat in sorted({row["repeat"] for row in results}):
        # index_build rows carry a placeholder result (pair_count 0), not a query result
        rows = [row for row in results if row["repeat"] == repeat and row["mode"] != "index_build"]
        if len(rows) < 2:
            continue
        expected = {key: rows[0][key] for key in result_keys}
        expected_mode = rows[0]["mode"]
        for row in rows[1:]:
            actual = {key: row[key] for key in result_keys}
            if actual != expected:
                hint = recursive_depth_hint(row, expected, actual)
                raise RuntimeError(
                    f"Benchmark result mismatch for repeat {repeat}: {expected_mode}={expected}, "
                    f"{row['mode']}={actual}.{hint}"
                )


def verify_graphalytics_bfs_result(row, reference_profile):
    result_keys = ["pair_count", "reachable_count", "total_len", "min_len", "max_len"]
    mismatches = [key for key in result_keys if str(row[key]) != str(reference_profile[key])]
    if mismatches:
        details = ", ".join(
            f"{key}: observed={row[key]} reference={reference_profile[key]}" for key in mismatches
        )
        raise RuntimeError(f"Graphalytics BFS reference aggregate mismatch for {row['scale_factor']}: {details}")


def stdev(values):
    return statistics.stdev(values) if len(values) > 1 else 0.0


def phase_timing_path(benchmark_prefix):
    return Path(str(benchmark_prefix) + "_phase_timing.csv")


def query_profile_path(benchmark_prefix):
    return Path(str(benchmark_prefix) + "_query_profile.json")


def query_profiling_sql(benchmark_prefix):
    return f"""
PRAGMA enable_profiling='json';
PRAGMA profiling_output={sql_string(query_profile_path(benchmark_prefix))};
"""


def read_query_profile(benchmark_prefix):
    result = {
        "aggregation_cpu_s": "",
        "profile_query_cpu_s": "",
        "profile_query_wall_s": "",
    }
    path = query_profile_path(benchmark_prefix)
    if not path.exists():
        return result

    with path.open() as handle:
        profile = json.load(handle)

    aggregate_types = {"UNGROUPED_AGGREGATE", "HASH_GROUP_BY", "PERFECT_HASH_GROUP_BY"}

    def aggregate_time(operator):
        if not isinstance(operator, dict):
            return 0.0
        total = float(operator.get("timing", 0.0)) if operator.get("type") in aggregate_types else 0.0
        return total + sum(aggregate_time(child) for child in operator.get("children", []))

    aggregation_cpu_s = sum(aggregate_time(operator) for operator in profile.get("operator", []))
    query = profile.get("query", {})
    result["aggregation_cpu_s"] = f"{aggregation_cpu_s:.6f}"
    if "cpu_time" in query:
        result["profile_query_cpu_s"] = f"{float(query['cpu_time']):.6f}"
    if "total_time" in query:
        result["profile_query_wall_s"] = f"{float(query['total_time']):.6f}"
    return result


def bidirectional_phase_detail_path(benchmark_prefix):
    return Path(str(benchmark_prefix) + "_bidirectional_phase_detail.csv")


def pushpull_iteration_stats_path(benchmark_prefix):
    return Path(str(benchmark_prefix) + "_pushpull_iteration_stats.csv")


def pushpull_phase_detail_path(benchmark_prefix):
    return Path(str(benchmark_prefix) + "_pushpull_phase_detail.csv")


def read_phase_timing(benchmark_prefix):
    path = phase_timing_path(benchmark_prefix)
    result = {
        "partitioned_csr_cache_lookup_s": "",
        "partitioned_csr_cache_hits": "",
        "partitioned_csr_cache_misses": "",
        "partitioned_csr_cache_publish_s": "",
        "partitioned_csr_cache_publishes": "",
        "precount_scan_s": "",
        "precount_allocate_s": "",
        "precount_fill_s": "",
        "precount_sparse_finalize_s": "",
        "endpoint_radix_partition_s": "",
        "endpoint_radix_partition_memory_bytes": "",
        "endpoint_logical_partition_count": "",
        "endpoint_partition_build_s": "",
        "endpoint_partition_build_memory_bytes": "",
        "csr_build_buffer_manager_baseline_bytes": "",
        "csr_build_buffer_manager_peak_bytes": "",
        "csr_build_buffer_manager_peak_delta_bytes": "",
        "csr_build_swap_baseline_bytes": "",
        "csr_build_swap_peak_bytes": "",
        "csr_build_swap_peak_delta_bytes": "",
        "local_csr_forward_s": "",
        "local_csr_reverse_s": "",
        "local_csr_pull_s": "",
        "pair_analysis_precompute_s": "",
        "pair_analysis_materialize_s": "",
        "pair_analysis_s": "",
        "grouping_s": "",
        "grouping_strategy": "",
        "bfs_s": "",
        "bfs_batches": "",
        "dedupe_build_s": "",
        "dedupe_scatter_s": "",
        "dedupe_batches": "",
        "dedupe_scatter_batches": "",
        "dedupe_input_pairs": "",
        "dedupe_unique_pairs": "",
        "dedupe_duplicate_pairs": "",
        "dedupe_remap_memory_bytes": "",
        "source_group_build_s": "",
        "source_group_bfs_s": "",
        "source_group_scatter_s": "",
        "source_group_zero_copy": "",
        "source_group_count": "",
        "source_group_output_chunks": "",
        "source_group_scatter_rows": "",
        "source_group_scatter_chunks": "",
        "scatter_s": "",
        "local_csr_forward_memory_bytes": "",
        "local_csr_reverse_memory_bytes": "",
        "local_csr_pull_memory_bytes": "",
    }
    if not path.exists():
        return result

    local_csr_forward_ms = 0.0
    local_csr_reverse_ms = 0.0
    local_csr_pull_ms = 0.0
    pair_analysis_precompute_ms = 0.0
    pair_analysis_materialize_ms = 0.0
    bfs_ms = 0.0
    bfs_batches = 0
    dedupe_build_ms = 0.0
    dedupe_scatter_ms = 0.0
    dedupe_batches = 0
    dedupe_scatter_batches = 0
    dedupe_input_pairs = 0
    dedupe_unique_pairs = 0
    dedupe_duplicate_pairs = 0
    dedupe_remap_memory = 0
    source_group_build_ms = 0.0
    source_group_bfs_ms = 0.0
    source_group_scatter_ms = 0.0
    source_group_zero_copy = False
    source_group_count = 0
    source_group_output_chunks = 0
    source_group_scatter_rows = 0
    source_group_scatter_chunks = 0
    local_csr_forward_memory = ""
    local_csr_reverse_memory = ""
    local_csr_pull_memory = ""
    cache_lookup_ms = 0.0
    cache_hits = 0
    cache_misses = 0
    cache_publish_ms = 0.0
    cache_publishes = 0
    precount_scan_ms = 0.0
    precount_allocate_ms = 0.0
    precount_fill_ms = 0.0
    precount_sparse_finalize_ms = 0.0
    endpoint_radix_partition_ms = 0.0
    endpoint_radix_partition_memory = ""
    endpoint_logical_partition_count = ""
    endpoint_partition_build_ms = 0.0
    endpoint_partition_build_memory = ""
    csr_memory_metrics = {}
    with path.open(newline="") as handle:
        for row in csv.DictReader(handle):
            phase = row["Phase"]
            time_ms = float(row["Time_ms"])
            if phase == "partitioned_csr_cache_hit":
                cache_lookup_ms += time_ms
                cache_hits += 1
            elif phase == "partitioned_csr_cache_miss":
                cache_lookup_ms += time_ms
                cache_misses += 1
            elif phase == "partitioned_csr_cache_publish":
                cache_publish_ms += time_ms
                cache_publishes += 1
            elif phase == "precount_scan":
                precount_scan_ms += time_ms
            elif phase == "precount_allocate":
                precount_allocate_ms += time_ms
            elif phase == "precount_fill" or phase == "endpoint_spool_fill":
                precount_fill_ms += time_ms
            elif phase == "precount_sparse_finalize":
                precount_sparse_finalize_ms += time_ms
            elif phase == "endpoint_radix_partition":
                endpoint_radix_partition_ms += time_ms
                endpoint_radix_partition_memory = row["MemoryBytes"]
                endpoint_logical_partition_count = row["PartitionCount"]
            elif phase == "endpoint_partition_build":
                endpoint_partition_build_ms += time_ms
                endpoint_partition_build_memory = row["MemoryBytes"]
            elif phase.startswith("csr_build_buffer_manager_"):
                csr_memory_metrics[phase] = row["MemoryBytes"]
            elif phase == "local_csr_forward":
                local_csr_forward_ms += time_ms
                local_csr_forward_memory = row["MemoryBytes"]
            elif phase == "local_csr_reverse":
                local_csr_reverse_ms += time_ms
                local_csr_reverse_memory = row["MemoryBytes"]
            elif phase == "local_csr_pull":
                local_csr_pull_ms += time_ms
                local_csr_pull_memory = row["MemoryBytes"]
            elif phase == "pair_analysis_precompute":
                pair_analysis_precompute_ms += time_ms
            elif phase == "pair_analysis":
                pair_analysis_materialize_ms += time_ms
            elif phase == "bfs_batch" or phase == "bfs_batch_grouped":
                bfs_ms += time_ms
                bfs_batches += 1
            elif phase == "dedupe_build":
                dedupe_build_ms += time_ms
                dedupe_batches += 1
                dedupe_input_pairs += int(row["PairCount"])
                dedupe_unique_pairs += int(row["EdgeCount"])
                dedupe_duplicate_pairs += int(row["PartitionCount"])
                dedupe_remap_memory += int(row["MemoryBytes"])
            elif phase == "dedupe_scatter":
                dedupe_scatter_ms += time_ms
                dedupe_scatter_batches += 1
            elif phase == "source_group_build":
                source_group_build_ms += time_ms
                source_group_count += int(row["EdgeCount"])
                source_group_output_chunks += int(row["PartitionCount"])
            elif phase == "source_group_zero_copy":
                source_group_build_ms += time_ms
                source_group_count += int(row["EdgeCount"])
                source_group_output_chunks += int(row["PartitionCount"])
                source_group_zero_copy = True
            elif phase == "source_group_bfs":
                source_group_bfs_ms += time_ms
            elif phase == "source_group_scatter":
                source_group_scatter_ms += time_ms
                source_group_scatter_rows += int(row["PairCount"])
                source_group_scatter_chunks += int(row["EdgeCount"])

    if cache_hits or cache_misses:
        result["partitioned_csr_cache_lookup_s"] = f"{cache_lookup_ms / 1000.0:.6f}"
        result["partitioned_csr_cache_hits"] = cache_hits
        result["partitioned_csr_cache_misses"] = cache_misses
    if cache_publishes:
        result["partitioned_csr_cache_publish_s"] = f"{cache_publish_ms / 1000.0:.6f}"
        result["partitioned_csr_cache_publishes"] = cache_publishes
    if precount_scan_ms:
        result["precount_scan_s"] = f"{precount_scan_ms / 1000.0:.6f}"
    if precount_allocate_ms:
        result["precount_allocate_s"] = f"{precount_allocate_ms / 1000.0:.6f}"
    if precount_fill_ms:
        result["precount_fill_s"] = f"{precount_fill_ms / 1000.0:.6f}"
    if precount_sparse_finalize_ms:
        result["precount_sparse_finalize_s"] = f"{precount_sparse_finalize_ms / 1000.0:.6f}"
    if endpoint_radix_partition_ms:
        result["endpoint_radix_partition_s"] = f"{endpoint_radix_partition_ms / 1000.0:.6f}"
        result["endpoint_radix_partition_memory_bytes"] = endpoint_radix_partition_memory
        result["endpoint_logical_partition_count"] = endpoint_logical_partition_count
    if endpoint_partition_build_ms:
        result["endpoint_partition_build_s"] = f"{endpoint_partition_build_ms / 1000.0:.6f}"
        result["endpoint_partition_build_memory_bytes"] = endpoint_partition_build_memory
    result["csr_build_buffer_manager_baseline_bytes"] = csr_memory_metrics.get(
        "csr_build_buffer_manager_baseline", ""
    )
    result["csr_build_buffer_manager_peak_bytes"] = csr_memory_metrics.get(
        "csr_build_buffer_manager_peak", ""
    )
    result["csr_build_buffer_manager_peak_delta_bytes"] = csr_memory_metrics.get(
        "csr_build_buffer_manager_peak_delta", ""
    )
    result["csr_build_swap_baseline_bytes"] = csr_memory_metrics.get(
        "csr_build_buffer_manager_swap_baseline", ""
    )
    result["csr_build_swap_peak_bytes"] = csr_memory_metrics.get(
        "csr_build_buffer_manager_swap_peak", ""
    )
    result["csr_build_swap_peak_delta_bytes"] = csr_memory_metrics.get(
        "csr_build_buffer_manager_swap_peak_delta", ""
    )
    if local_csr_forward_ms:
        result["local_csr_forward_s"] = f"{local_csr_forward_ms / 1000.0:.6f}"
        result["local_csr_forward_memory_bytes"] = local_csr_forward_memory
    if local_csr_reverse_ms:
        result["local_csr_reverse_s"] = f"{local_csr_reverse_ms / 1000.0:.6f}"
        result["local_csr_reverse_memory_bytes"] = local_csr_reverse_memory
    if local_csr_pull_ms:
        result["local_csr_pull_s"] = f"{local_csr_pull_ms / 1000.0:.6f}"
        result["local_csr_pull_memory_bytes"] = local_csr_pull_memory
    pair_analysis_ms = pair_analysis_precompute_ms + pair_analysis_materialize_ms
    if pair_analysis_precompute_ms:
        result["pair_analysis_precompute_s"] = f"{pair_analysis_precompute_ms / 1000.0:.6f}"
    if pair_analysis_materialize_ms:
        result["pair_analysis_materialize_s"] = f"{pair_analysis_materialize_ms / 1000.0:.6f}"
    if pair_analysis_ms:
        result["pair_analysis_s"] = f"{pair_analysis_ms / 1000.0:.6f}"
    if bfs_batches or source_group_bfs_ms:
        result["bfs_s"] = f"{(bfs_ms + source_group_bfs_ms) / 1000.0:.6f}"
    if bfs_batches:
        result["bfs_batches"] = bfs_batches
    if dedupe_batches:
        result["dedupe_build_s"] = f"{dedupe_build_ms / 1000.0:.6f}"
        result["dedupe_batches"] = dedupe_batches
        result["dedupe_input_pairs"] = dedupe_input_pairs
        result["dedupe_unique_pairs"] = dedupe_unique_pairs
        result["dedupe_duplicate_pairs"] = dedupe_duplicate_pairs
        result["dedupe_remap_memory_bytes"] = dedupe_remap_memory
    if dedupe_scatter_batches:
        result["dedupe_scatter_s"] = f"{dedupe_scatter_ms / 1000.0:.6f}"
        result["dedupe_scatter_batches"] = dedupe_scatter_batches
    if source_group_count:
        result["source_group_build_s"] = f"{source_group_build_ms / 1000.0:.6f}"
        result["source_group_zero_copy"] = int(source_group_zero_copy)
        result["source_group_count"] = source_group_count
        result["source_group_output_chunks"] = source_group_output_chunks
        result["grouping_s"] = result["source_group_build_s"]
        result["grouping_strategy"] = "zero_copy_single_source" if source_group_zero_copy else "source_hash"
    if source_group_bfs_ms:
        result["source_group_bfs_s"] = f"{source_group_bfs_ms / 1000.0:.6f}"
    if source_group_scatter_rows:
        result["source_group_scatter_s"] = f"{source_group_scatter_ms / 1000.0:.6f}"
        result["source_group_scatter_rows"] = source_group_scatter_rows
        result["source_group_scatter_chunks"] = source_group_scatter_chunks
    scatter_ms = dedupe_scatter_ms + source_group_scatter_ms
    if scatter_ms:
        result["scatter_s"] = f"{scatter_ms / 1000.0:.6f}"
    return result


def mean_optional(rows, field):
    values = [float(row[field]) for row in rows if row.get(field, "")]
    return f"{statistics.mean(values):.6f}" if values else ""


def stdev_optional(rows, field):
    values = [float(row[field]) for row in rows if row.get(field, "")]
    return f"{stdev(values):.6f}" if values else ""


def mean_int_optional(rows, field):
    values = [int(row[field]) for row in rows if row.get(field, "") != ""]
    return f"{statistics.mean(values):.1f}" if values else ""


def summarize_results(results):
    stats = []
    modes = sorted({row["mode"] for row in results})
    for mode in modes:
        rows = [row for row in results if row["mode"] == mode]
        setup_times = [float(row["setup_s"]) for row in rows]
        csr_build_times = [float(row["csr_build_s"]) for row in rows if row["csr_build_s"]]
        query_times = [float(row["query_s"]) for row in rows]
        total_times = [float(row["total_s"]) for row in rows]
        row_stats = {field: rows[0].get(field, "") for field in RUN_METADATA_FIELDS + DATASET_METADATA_FIELDS}
        row_stats.update(
            {
                "scale_factor": rows[0]["scale_factor"],
                "mode": mode,
                "threads": rows[0]["threads"],
                "repeats": len(rows),
                "query_pattern": rows[0]["query_pattern"],
                "metrics_enabled": rows[0]["metrics_enabled"],
                "deduplicate_pairs": rows[0]["deduplicate_pairs"],
                "grouped_batches": rows[0]["grouped_batches"],
                "threads_per_batch": rows[0]["threads_per_batch"],
                "max_concurrent_batches": rows[0]["max_concurrent_batches"],
                "reverse_orientation_ratio": rows[0]["reverse_orientation_ratio"],
                "source_group_ratio": rows[0]["source_group_ratio"],
                "recursive_max_depth": rows[0]["recursive_max_depth"],
                "graphalytics_algorithm": rows[0].get("graphalytics_algorithm", ""),
                "graphalytics_source_vertex": rows[0].get("graphalytics_source_vertex", ""),
                "graphalytics_reference_match": rows[0].get("graphalytics_reference_match", ""),
                "pair_count": rows[0]["pair_count"],
                "pair_table": rows[0]["pair_table"],
                "pair_shape": rows[0]["pair_shape"],
                "pair_table_rows": rows[0]["pair_table_rows"],
                "distinct_src_count": rows[0]["distinct_src_count"],
                "distinct_dst_count": rows[0]["distinct_dst_count"],
                "unique_pair_count": rows[0]["unique_pair_count"],
                "duplicate_pair_count": rows[0]["duplicate_pair_count"],
                "self_pair_count": rows[0]["self_pair_count"],
                "reachable_count": rows[0]["reachable_count"],
                "total_len": rows[0]["total_len"],
                "min_len": rows[0]["min_len"],
                "max_len": rows[0]["max_len"],
                "setup_mean_s": f"{statistics.mean(setup_times):.6f}",
                "setup_stdev_s": f"{stdev(setup_times):.6f}",
                "csr_build_mean_s": f"{statistics.mean(csr_build_times):.6f}" if csr_build_times else "",
                "csr_build_stdev_s": f"{stdev(csr_build_times):.6f}" if csr_build_times else "",
                "graph_projection_mean_s": mean_optional(rows, "graph_projection_s"),
                "graph_projection_reported_mean_s": mean_optional(rows, "graph_projection_reported_s"),
                "source_lookup_mean_s": mean_optional(rows, "source_lookup_s"),
                "partitioned_csr_cache_lookup_mean_s": mean_optional(rows, "partitioned_csr_cache_lookup_s"),
                "partitioned_csr_cache_hits_mean": mean_int_optional(rows, "partitioned_csr_cache_hits"),
                "partitioned_csr_cache_misses_mean": mean_int_optional(rows, "partitioned_csr_cache_misses"),
                "partitioned_csr_cache_publish_mean_s": mean_optional(rows, "partitioned_csr_cache_publish_s"),
                "partitioned_csr_cache_publishes_mean": mean_int_optional(
                    rows, "partitioned_csr_cache_publishes"
                ),
                "precount_scan_mean_s": mean_optional(rows, "precount_scan_s"),
                "precount_allocate_mean_s": mean_optional(rows, "precount_allocate_s"),
                "precount_fill_mean_s": mean_optional(rows, "precount_fill_s"),
                "precount_sparse_finalize_mean_s": mean_optional(rows, "precount_sparse_finalize_s"),
                "endpoint_radix_partition_mean_s": mean_optional(rows, "endpoint_radix_partition_s"),
                "endpoint_radix_partition_memory_bytes_mean": mean_int_optional(
                    rows, "endpoint_radix_partition_memory_bytes"
                ),
                "endpoint_logical_partition_count_mean": mean_int_optional(
                    rows, "endpoint_logical_partition_count"
                ),
                "endpoint_partition_build_mean_s": mean_optional(rows, "endpoint_partition_build_s"),
                "endpoint_partition_build_memory_bytes_mean": mean_int_optional(
                    rows, "endpoint_partition_build_memory_bytes"
                ),
                "csr_build_buffer_manager_baseline_bytes_mean": mean_int_optional(
                    rows, "csr_build_buffer_manager_baseline_bytes"
                ),
                "csr_build_buffer_manager_peak_bytes_mean": mean_int_optional(
                    rows, "csr_build_buffer_manager_peak_bytes"
                ),
                "csr_build_buffer_manager_peak_delta_bytes_mean": mean_int_optional(
                    rows, "csr_build_buffer_manager_peak_delta_bytes"
                ),
                "csr_build_swap_baseline_bytes_mean": mean_int_optional(rows, "csr_build_swap_baseline_bytes"),
                "csr_build_swap_peak_bytes_mean": mean_int_optional(rows, "csr_build_swap_peak_bytes"),
                "csr_build_swap_peak_delta_bytes_mean": mean_int_optional(
                    rows, "csr_build_swap_peak_delta_bytes"
                ),
                "local_csr_forward_mean_s": mean_optional(rows, "local_csr_forward_s"),
                "local_csr_forward_stdev_s": stdev_optional(rows, "local_csr_forward_s"),
                "local_csr_reverse_mean_s": mean_optional(rows, "local_csr_reverse_s"),
                "local_csr_reverse_stdev_s": stdev_optional(rows, "local_csr_reverse_s"),
                "local_csr_pull_mean_s": mean_optional(rows, "local_csr_pull_s"),
                "local_csr_pull_stdev_s": stdev_optional(rows, "local_csr_pull_s"),
                "pair_analysis_precompute_mean_s": mean_optional(rows, "pair_analysis_precompute_s"),
                "pair_analysis_materialize_mean_s": mean_optional(rows, "pair_analysis_materialize_s"),
                "pair_analysis_mean_s": mean_optional(rows, "pair_analysis_s"),
                "grouping_mean_s": mean_optional(rows, "grouping_s"),
                "grouping_strategy": rows[0].get("grouping_strategy", ""),
                "bfs_mean_s": mean_optional(rows, "bfs_s"),
                "bfs_stdev_s": stdev_optional(rows, "bfs_s"),
                "dedupe_build_mean_s": mean_optional(rows, "dedupe_build_s"),
                "dedupe_build_stdev_s": stdev_optional(rows, "dedupe_build_s"),
                "dedupe_scatter_mean_s": mean_optional(rows, "dedupe_scatter_s"),
                "dedupe_scatter_stdev_s": stdev_optional(rows, "dedupe_scatter_s"),
                "dedupe_input_pairs_mean": mean_int_optional(rows, "dedupe_input_pairs"),
                "dedupe_unique_pairs_mean": mean_int_optional(rows, "dedupe_unique_pairs"),
                "dedupe_duplicate_pairs_mean": mean_int_optional(rows, "dedupe_duplicate_pairs"),
                "dedupe_remap_memory_bytes_mean": mean_int_optional(rows, "dedupe_remap_memory_bytes"),
                "source_group_build_mean_s": mean_optional(rows, "source_group_build_s"),
                "source_group_bfs_mean_s": mean_optional(rows, "source_group_bfs_s"),
                "source_group_scatter_mean_s": mean_optional(rows, "source_group_scatter_s"),
                "source_group_zero_copy_mean": mean_int_optional(rows, "source_group_zero_copy"),
                "source_group_count_mean": mean_int_optional(rows, "source_group_count"),
                "source_group_output_chunks_mean": mean_int_optional(rows, "source_group_output_chunks"),
                "source_group_scatter_rows_mean": mean_int_optional(rows, "source_group_scatter_rows"),
                "source_group_scatter_chunks_mean": mean_int_optional(rows, "source_group_scatter_chunks"),
                "scatter_mean_s": mean_optional(rows, "scatter_s"),
                "aggregation_cpu_mean_s": mean_optional(rows, "aggregation_cpu_s"),
                "profile_query_cpu_mean_s": mean_optional(rows, "profile_query_cpu_s"),
                "profile_query_wall_mean_s": mean_optional(rows, "profile_query_wall_s"),
                "query_mean_s": f"{statistics.mean(query_times):.6f}",
                "query_stdev_s": f"{stdev(query_times):.6f}",
                "query_min_s": f"{min(query_times):.6f}",
                "query_max_s": f"{max(query_times):.6f}",
                "total_mean_s": f"{statistics.mean(total_times):.6f}",
                "total_stdev_s": f"{stdev(total_times):.6f}",
                "database": rows[0]["database"],
            }
        )
        stats.append(row_stats)
    return stats


def summary_fieldnames():
    return RUN_METADATA_FIELDS + DATASET_METADATA_FIELDS + CACHE_STUDY_FIELDS + [
        "scale_factor",
        "mode",
        "threads",
        "repeat",
        "query_pattern",
        "metrics_enabled",
        "deduplicate_pairs",
        "grouped_batches",
        "threads_per_batch",
        "max_concurrent_batches",
        "reverse_orientation_ratio",
        "source_group_ratio",
        "recursive_max_depth",
        "graphalytics_algorithm",
        "graphalytics_source_vertex",
        "graphalytics_reference_match",
        "pair_count",
        "pair_table",
        "pair_shape",
        "pair_table_rows",
        "distinct_src_count",
        "distinct_dst_count",
        "unique_pair_count",
        "duplicate_pair_count",
        "self_pair_count",
        "reachable_count",
        "total_len",
        "min_len",
        "max_len",
        "setup_s",
        "csr_build_s",
        "graph_projection_s",
        "graph_projection_reported_s",
        "source_lookup_s",
        "partitioned_csr_cache_lookup_s",
        "partitioned_csr_cache_hits",
        "partitioned_csr_cache_misses",
        "partitioned_csr_cache_publish_s",
        "partitioned_csr_cache_publishes",
        "precount_scan_s",
        "precount_allocate_s",
        "precount_fill_s",
        "precount_sparse_finalize_s",
        "endpoint_radix_partition_s",
        "endpoint_radix_partition_memory_bytes",
        "endpoint_logical_partition_count",
        "endpoint_partition_build_s",
        "endpoint_partition_build_memory_bytes",
        "csr_build_buffer_manager_baseline_bytes",
        "csr_build_buffer_manager_peak_bytes",
        "csr_build_buffer_manager_peak_delta_bytes",
        "csr_build_swap_baseline_bytes",
        "csr_build_swap_peak_bytes",
        "csr_build_swap_peak_delta_bytes",
        "local_csr_forward_s",
        "local_csr_reverse_s",
        "local_csr_pull_s",
        "pair_analysis_precompute_s",
        "pair_analysis_materialize_s",
        "pair_analysis_s",
        "grouping_s",
        "grouping_strategy",
        "bfs_s",
        "bfs_batches",
        "dedupe_build_s",
        "dedupe_scatter_s",
        "dedupe_batches",
        "dedupe_scatter_batches",
        "dedupe_input_pairs",
        "dedupe_unique_pairs",
        "dedupe_duplicate_pairs",
        "dedupe_remap_memory_bytes",
        "source_group_build_s",
        "source_group_bfs_s",
        "source_group_scatter_s",
        "source_group_zero_copy",
        "source_group_count",
        "source_group_output_chunks",
        "source_group_scatter_rows",
        "source_group_scatter_chunks",
        "scatter_s",
        "aggregation_cpu_s",
        "profile_query_cpu_s",
        "profile_query_wall_s",
        "local_csr_forward_memory_bytes",
        "local_csr_reverse_memory_bytes",
        "local_csr_pull_memory_bytes",
        "query_s",
        "total_s",
        "database",
    ]


def stats_fieldnames():
    return RUN_METADATA_FIELDS + DATASET_METADATA_FIELDS + [
        "scale_factor",
        "mode",
        "threads",
        "repeats",
        "query_pattern",
        "metrics_enabled",
        "deduplicate_pairs",
        "grouped_batches",
        "threads_per_batch",
        "max_concurrent_batches",
        "reverse_orientation_ratio",
        "source_group_ratio",
        "recursive_max_depth",
        "graphalytics_algorithm",
        "graphalytics_source_vertex",
        "graphalytics_reference_match",
        "pair_count",
        "pair_table",
        "pair_shape",
        "pair_table_rows",
        "distinct_src_count",
        "distinct_dst_count",
        "unique_pair_count",
        "duplicate_pair_count",
        "self_pair_count",
        "reachable_count",
        "total_len",
        "min_len",
        "max_len",
        "setup_mean_s",
        "setup_stdev_s",
        "csr_build_mean_s",
        "csr_build_stdev_s",
        "graph_projection_mean_s",
        "graph_projection_reported_mean_s",
        "source_lookup_mean_s",
        "partitioned_csr_cache_lookup_mean_s",
        "partitioned_csr_cache_hits_mean",
        "partitioned_csr_cache_misses_mean",
        "partitioned_csr_cache_publish_mean_s",
        "partitioned_csr_cache_publishes_mean",
        "precount_scan_mean_s",
        "precount_allocate_mean_s",
        "precount_fill_mean_s",
        "precount_sparse_finalize_mean_s",
        "endpoint_radix_partition_mean_s",
        "endpoint_radix_partition_memory_bytes_mean",
        "endpoint_logical_partition_count_mean",
        "endpoint_partition_build_mean_s",
        "endpoint_partition_build_memory_bytes_mean",
        "csr_build_buffer_manager_baseline_bytes_mean",
        "csr_build_buffer_manager_peak_bytes_mean",
        "csr_build_buffer_manager_peak_delta_bytes_mean",
        "csr_build_swap_baseline_bytes_mean",
        "csr_build_swap_peak_bytes_mean",
        "csr_build_swap_peak_delta_bytes_mean",
        "local_csr_forward_mean_s",
        "local_csr_forward_stdev_s",
        "local_csr_reverse_mean_s",
        "local_csr_reverse_stdev_s",
        "local_csr_pull_mean_s",
        "local_csr_pull_stdev_s",
        "pair_analysis_precompute_mean_s",
        "pair_analysis_materialize_mean_s",
        "pair_analysis_mean_s",
        "grouping_mean_s",
        "grouping_strategy",
        "bfs_mean_s",
        "bfs_stdev_s",
        "dedupe_build_mean_s",
        "dedupe_build_stdev_s",
        "dedupe_scatter_mean_s",
        "dedupe_scatter_stdev_s",
        "dedupe_input_pairs_mean",
        "dedupe_unique_pairs_mean",
        "dedupe_duplicate_pairs_mean",
        "dedupe_remap_memory_bytes_mean",
        "source_group_build_mean_s",
        "source_group_bfs_mean_s",
        "source_group_scatter_mean_s",
        "source_group_zero_copy_mean",
        "source_group_count_mean",
        "source_group_output_chunks_mean",
        "source_group_scatter_rows_mean",
        "source_group_scatter_chunks_mean",
        "scatter_mean_s",
        "aggregation_cpu_mean_s",
        "profile_query_cpu_mean_s",
        "profile_query_wall_mean_s",
        "query_mean_s",
        "query_stdev_s",
        "query_min_s",
        "query_max_s",
        "total_mean_s",
        "total_stdev_s",
        "database",
    ]


def write_benchmark_outputs(results_dir, query_pattern, pair_shape, pair_label, mode_label, results):
    timestamp = time.time_ns()
    result_path = results_dir / f"summary_{query_pattern}_{pair_shape}_pairs{pair_label}_threads{results[0]['threads']}_mode{mode_label}_{timestamp}.csv"
    with result_path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=summary_fieldnames())
        writer.writeheader()
        writer.writerows(results)
    print(f"Wrote summary: {result_path}")

    stats = summarize_results(results)
    stats_path = results_dir / f"stats_{query_pattern}_{pair_shape}_pairs{pair_label}_threads{results[0]['threads']}_mode{mode_label}_{timestamp}.csv"
    with stats_path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=stats_fieldnames())
        writer.writeheader()
        writer.writerows(stats)
    for row in stats:
        print(json.dumps(row, sort_keys=True))
    print(f"Wrote stats: {stats_path}")
    return result_path, stats_path


def write_cache_amortization_output(
    results_dir, query_pattern, pair_shape, pair_label, mode_label, results, query_counts
):
    if not results:
        raise ValueError("Cannot write an amortization curve without query results")

    available_count = len(results)
    selected_counts = sorted({count for count in query_counts if 0 < count <= available_count})
    if not selected_counts:
        raise ValueError("No amortization query count is within the measured sequence")

    first = results[0]
    query_times = [float(row["query_s"]) for row in results]
    cold_s = query_times[0]
    rows = []
    for query_count in selected_counts:
        cumulative_s = sum(query_times[:query_count])
        warm_times = query_times[1:query_count]
        warm_total_s = sum(warm_times)
        row = {field: first.get(field, "") for field in RUN_METADATA_FIELDS + DATASET_METADATA_FIELDS}
        row.update(
            {
                "scale_factor": first["scale_factor"],
                "threads": first["threads"],
                "query_pattern": first["query_pattern"],
                "pair_shape": first["pair_shape"],
                "pair_count": first["pair_count"],
                "query_count": query_count,
                "warm_query_count": len(warm_times),
                "cold_query_s": f"{cold_s:.6f}",
                "warm_total_s": f"{warm_total_s:.6f}",
                "warm_mean_s": f"{statistics.mean(warm_times):.6f}" if warm_times else "",
                "cumulative_query_s": f"{cumulative_s:.6f}",
                "amortized_query_s": f"{cumulative_s / query_count:.6f}",
                "reuse_speedup_vs_rebuild": f"{(cold_s * query_count) / cumulative_s:.6f}",
            }
        )
        rows.append(row)

    fieldnames = RUN_METADATA_FIELDS + DATASET_METADATA_FIELDS + [
        "scale_factor",
        "threads",
        "query_pattern",
        "pair_shape",
        "pair_count",
        "query_count",
        "warm_query_count",
        "cold_query_s",
        "warm_total_s",
        "warm_mean_s",
        "cumulative_query_s",
        "amortized_query_s",
        "reuse_speedup_vs_rebuild",
    ]
    timestamp = time.time_ns()
    output_path = results_dir / (
        f"amortization_{query_pattern}_{pair_shape}_pairs{pair_label}_threads{first['threads']}_"
        f"mode{mode_label}_{timestamp}.csv"
    )
    with output_path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    for row in rows:
        print(json.dumps(row, sort_keys=True))
    print(f"Wrote amortization curve: {output_path}")
    return output_path


def reserve_local_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def neo4j_http_query(connection, statement, parameters=None):
    payload = json.dumps(
        {"statements": [{"statement": statement, "parameters": parameters or {}}]}
    )
    connection.request(
        "POST",
        "/db/neo4j/tx/commit",
        body=payload,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    response = connection.getresponse()
    body = response.read().decode("utf-8")
    if response.status != 200:
        raise RuntimeError(f"Neo4j HTTP query failed with status {response.status}: {body}")
    result = json.loads(body)
    if result.get("errors"):
        details = "; ".join(error.get("message", str(error)) for error in result["errors"])
        raise RuntimeError(f"Neo4j query failed: {details}\nQuery:\n{statement}")
    if not result.get("results"):
        return [], []
    query_result = result["results"][0]
    rows = [entry["row"] for entry in query_result.get("data", [])]
    return query_result.get("columns", []), rows


def start_neo4j_server(dataset, args):
    docker = require_docker()
    canonical = graphalytics_name(dataset)
    data_dir = graphalytics_neo4j_data_dir(canonical)
    logs_dir = graphalytics_neo4j_logs_dir(canonical)
    plugins_dir = neo4j_plugins_dir(args.neo4j_image)
    logs_dir.mkdir(parents=True, exist_ok=True)
    plugins_dir.mkdir(parents=True, exist_ok=True)
    port = reserve_local_port()
    slug = re.sub(r"[^a-z0-9_.-]+", "-", canonical.lower())
    container_name = f"duckpgq-neo4j-{slug}-{os.getpid()}-{time.time_ns() % 1000000}"
    uid_gid = f"{os.getuid()}:{os.getgid()}"
    cmd = [
        docker,
        "run",
        "--detach",
        "--rm",
        "--name",
        container_name,
        "--user",
        uid_gid,
        "--publish",
        f"127.0.0.1:{port}:7474",
        "--volume",
        f"{data_dir.resolve()}:/data",
        "--volume",
        f"{logs_dir.resolve()}:/logs",
        "--volume",
        f"{plugins_dir.resolve()}:/plugins",
        "--env",
        "NEO4J_AUTH=none",
        "--env",
        'NEO4J_PLUGINS=["graph-data-science"]',
        "--env",
        "NEO4J_dbms_security_procedures_unrestricted=gds.*",
        "--env",
        "NEO4J_dbms_security_procedures_allowlist=gds.*",
        "--env",
        f"NEO4J_server_memory_heap_initial__size={args.neo4j_heap}",
        "--env",
        f"NEO4J_server_memory_heap_max__size={args.neo4j_heap}",
        "--env",
        f"NEO4J_server_memory_pagecache_size={args.neo4j_pagecache}",
        args.neo4j_image,
    ]
    run_checked_command(cmd, timeout_s=args.timeout)

    deadline = time.monotonic() + min(args.timeout, 300)
    last_error = None
    while time.monotonic() < deadline:
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=args.timeout)
        try:
            neo4j_http_query(connection, "RETURN 1 AS ready")
            _, version_rows = neo4j_http_query(connection, "RETURN gds.version() AS version")
            if len(version_rows) != 1:
                raise RuntimeError(f"Expected one GDS version row, got {version_rows}")
            return docker, container_name, connection, str(version_rows[0][0])
        except (ConnectionError, OSError, http.client.HTTPException, RuntimeError) as exc:
            last_error = exc
            connection.close()
            time.sleep(1)

    logs = command_output([docker, "logs", container_name])
    subprocess.run(
        [docker, "stop", "--time", "30", container_name],
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
    )
    raise RuntimeError(f"Neo4j did not become ready: {last_error}\n{logs}")


def stop_neo4j_server(docker, container_name, connection):
    connection.close()
    result = subprocess.run(
        [docker, "stop", "--time", "30", container_name],
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
    )
    if result.returncode != 0 and "No such container" not in result.stderr:
        sys.stderr.write(result.stderr)


def run_duckpgq_benchmark(args):
    target_value, target_label, attached_db = benchmark_target(args)
    results_dir = DATA_ROOT / "results" / target_label
    results_dir.mkdir(parents=True, exist_ok=True)
    if not attached_db.exists():
        raise SystemExit(f"Missing benchmark database: {attached_db}. Run prepare first.")
    started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    generated_run_id = (
        f"{int(time.time())}_{args.system_name}_{target_label}_{args.query_pattern}_"
        f"{args.mode}_threads{args.threads}"
    )
    run_metadata = benchmark_run_metadata(args, started_at, args.run_id or generated_run_id)
    dataset_metadata = read_benchmark_metadata(attached_db)
    generated_shape = generated_pair_shape(args.query_pattern, args.pair_shape)
    graphalytics_algorithm = ""
    graphalytics_source_vertex = ""
    graphalytics_reference_profile = None
    if generated_shape == "graphalytics_bfs":
        if not args.dataset:
            raise SystemExit("--query-pattern graphalytics_bfs requires --dataset")
        if args.pair_table is not None:
            raise SystemExit("--query-pattern graphalytics_bfs generates its official pair table; do not pass --pair-table")
        pair_table, graphalytics_source_vertex = ensure_graphalytics_bfs_pair_table(attached_db, target_value)
        pair_shape = "graphalytics_bfs"
        pair_label = "official_bfs"
        graphalytics_algorithm = "bfs"
        graphalytics_reference_profile = graphalytics_bfs_reference_profile(target_value)
    else:
        source_count = args.source_count
        target_count = args.target_count
        pair_label = str(args.pairs)
        if generated_shape == "all_pairs":
            source_count = args.pairs if source_count is None else source_count
            target_count = args.pairs if target_count is None else target_count
            pair_label = f"{source_count}x{target_count}"
        pair_shape = "custom" if args.pair_table else generated_shape
        pair_table = args.pair_table or pair_table_name(args.pairs, generated_shape, source_count, target_count)
        if args.pair_table is None:
            ensure_pair_table_for_db(attached_db, target_label, args.pairs, generated_shape, source_count, target_count)
    pair_profile = read_pair_profile(attached_db, pair_table)
    actual_pair_count = int(pair_profile["pair_table_rows"])

    results = []
    modes = benchmark_modes(args.mode)
    if modes in (["cached_operator"], ["sql_match_cache"]):
        sql_match_cache = modes == ["sql_match_cache"]
        if sql_match_cache and generated_shape != "graphalytics_bfs":
            raise SystemExit("--mode sql_match_cache currently requires --query-pattern graphalytics_bfs")
        if args.repeats < 0:
            raise SystemExit("--repeats cannot be negative")
        if any(point < 1 for point in args.amortization_points):
            raise SystemExit("--amortization-points values must be at least 1")
        measured_count = args.repeats + 1
        if sql_match_cache:
            measured_count = max(measured_count, max(args.amortization_points))
        build_prefix = (
            results_dir
            / f"{'sql_match_cold' if sql_match_cache else 'operator_build'}_{args.query_pattern}_"
            f"{pair_shape}_pairs{pair_label}_threads{args.threads}_repeat0"
        )
        warm_prefixes = [
            results_dir
            / f"{'sql_match_warm' if sql_match_cache else 'cached_operator'}_{args.query_pattern}_"
            f"{pair_shape}_pairs{pair_label}_threads{args.threads}_repeat{repeat}"
            for repeat in range(1, measured_count)
        ]
        prefixes = [build_prefix] + warm_prefixes
        for prefix in prefixes:
            for metric_path in (
                phase_timing_path(prefix),
                query_profile_path(prefix),
                bidirectional_phase_detail_path(prefix),
                pushpull_iteration_stats_path(prefix),
                pushpull_phase_detail_path(prefix),
            ):
                if metric_path.exists():
                    metric_path.unlink()

        def cached_options(prefix):
            return BenchmarkOptions(
                attached_db=attached_db,
                query_pattern=args.query_pattern,
                pair_count=actual_pair_count,
                pair_table=pair_table,
                vertex_count=int(dataset_metadata["dataset_metadata_person_rows"]),
                edge_count=int(dataset_metadata["dataset_metadata_person_knows_person_rows"]),
                threads=args.threads,
                benchmark_prefix=prefix,
                recursive_max_depth=args.recursive_max_depth,
                build_reverse_csr=args.build_reverse_csr,
                metrics_enabled=args.metrics,
                push_pull_frontier_gate=args.push_pull_frontier_gate,
                deduplicate_pairs=args.deduplicate_pairs,
                grouped_batches=args.grouped_batches,
                threads_per_batch=args.threads_per_batch,
                max_concurrent_batches=args.max_concurrent_batches,
                reverse_orientation_ratio=args.reverse_orientation_ratio,
                source_group_ratio=args.source_group_ratio,
            )

        build_options = cached_options(build_prefix)
        warm_options = [cached_options(prefix) for prefix in warm_prefixes]
        benchmark_sql = setup_sql(build_options)
        if sql_match_cache:
            benchmark_sql += sql_match_graph_setup_sql()
        all_options = [build_options] + warm_options
        for result_index, options in enumerate(all_options):
            if args.metrics:
                benchmark_sql += query_profiling_sql(options.benchmark_prefix)
            if sql_match_cache:
                benchmark_sql += sql_match_graphalytics_bfs_sql(options, graphalytics_source_vertex)
            elif result_index == 0:
                benchmark_sql += operator_sql(options)
            else:
                benchmark_sql += cached_operator_sql(options)
        timed_outputs, timers = run_duckdb_timed_script_outputs(
            benchmark_sql, args.timeout * measured_count
        )
        if len(timed_outputs) < measured_count:
            raise RuntimeError(
                f"Expected {measured_count} build/warm result rows, got {len(timed_outputs)}"
            )
        measured_outputs = timed_outputs[-measured_count:]
        measured_query_s = sum(elapsed for _, elapsed in measured_outputs)
        shared_setup_s = max(0.0, sum(timers) - measured_query_s)

        cumulative_query_s = 0.0
        cold_query_s = measured_outputs[0][1]
        warm_query_times = []
        for result_index, ((output, query_s), prefix) in enumerate(zip(measured_outputs, prefixes)):
            if sql_match_cache:
                mode = "sql_match_cold" if result_index == 0 else "sql_match_warm"
            else:
                mode = "operator_build" if result_index == 0 else "cached_operator"
            repeat = result_index
            row = parse_csv_row(output)
            row["mode"] = mode
            row["scale_factor"] = target_value
            row["threads"] = args.threads
            row["repeat"] = repeat
            row["query_pattern"] = args.query_pattern
            row["metrics_enabled"] = int(args.metrics)
            row["deduplicate_pairs"] = int(args.deduplicate_pairs)
            row["grouped_batches"] = int(args.grouped_batches)
            row["threads_per_batch"] = args.threads_per_batch
            row["max_concurrent_batches"] = args.max_concurrent_batches
            row["reverse_orientation_ratio"] = args.reverse_orientation_ratio
            row["source_group_ratio"] = args.source_group_ratio
            row["pair_table"] = pair_table
            row["pair_shape"] = pair_shape
            row["graphalytics_algorithm"] = graphalytics_algorithm
            row["graphalytics_source_vertex"] = graphalytics_source_vertex
            row["graphalytics_reference_match"] = ""
            row.update(pair_profile)
            row["recursive_max_depth"] = ""
            row["setup_s"] = f"{shared_setup_s:.6f}" if result_index == 0 else "0.000000"
            row["query_s"] = f"{query_s:.6f}"
            row["total_s"] = f"{query_s + (shared_setup_s if result_index == 0 else 0.0):.6f}"
            cumulative_query_s += query_s
            if result_index > 0:
                warm_query_times.append(query_s)
            row["cache_state"] = "csr_cold" if result_index == 0 else "csr_warm"
            row["sequence_query_count"] = result_index + 1
            row["cold_query_s"] = f"{cold_query_s:.6f}"
            row["warm_mean_so_far_s"] = (
                f"{statistics.mean(warm_query_times):.6f}" if warm_query_times else ""
            )
            row["cumulative_query_s"] = f"{cumulative_query_s:.6f}"
            row["amortized_query_s"] = f"{cumulative_query_s / (result_index + 1):.6f}"
            row["reuse_speedup_vs_rebuild"] = (
                f"{(cold_query_s * (result_index + 1)) / cumulative_query_s:.6f}"
            )
            phase_metrics = read_phase_timing(prefix)
            row.update(phase_metrics)
            row.update(read_query_profile(prefix))
            row["csr_build_s"] = phase_metrics["local_csr_forward_s"] if result_index == 0 else ""
            row["database"] = str(attached_db)
            row.update(run_metadata)
            row.update(dataset_metadata)
            if graphalytics_reference_profile is not None and sql_match_cache:
                result_keys = ["pair_count", "reachable_count", "total_len", "min_len", "max_len"]
                expected = {key: str(graphalytics_reference_profile[key]) for key in result_keys}
                actual = {key: str(row[key]) for key in expected}
                if actual != expected:
                    raise RuntimeError(
                        f"Graphalytics SQL MATCH reference mismatch for {target_value}: "
                        f"observed={actual} reference={expected}"
                    )
                row["graphalytics_reference_match"] = 1
            elif graphalytics_reference_profile is not None:
                verify_graphalytics_bfs_result(row, graphalytics_reference_profile)
                row["graphalytics_reference_match"] = 1
            results.append(row)
            print(json.dumps(row, sort_keys=True))

        if args.verify:
            result_keys = ["pair_count", "reachable_count", "total_len", "min_len", "max_len"]
            expected = {key: results[0][key] for key in result_keys}
            for row in results[1:]:
                actual = {key: row[key] for key in result_keys}
                if actual != expected:
                    raise RuntimeError(
                        f"Cached operator result mismatch: operator_build={expected}, cached_operator={actual}"
                    )
        write_benchmark_outputs(
            results_dir, args.query_pattern, pair_shape, pair_label, args.mode, results
        )
        if sql_match_cache:
            write_cache_amortization_output(
                results_dir,
                args.query_pattern,
                pair_shape,
                pair_label,
                args.mode,
                results,
                args.amortization_points,
            )
        return

    for repeat in range(1, args.repeats + 1):
        for mode in modes:
            prefix = (
                results_dir
                / f"{mode}_{args.query_pattern}_{pair_shape}_pairs{pair_label}_threads{args.threads}_repeat{repeat}"
            )
            phase_path = phase_timing_path(prefix)
            if phase_path.exists():
                phase_path.unlink()
            profile_path = query_profile_path(prefix)
            if profile_path.exists():
                profile_path.unlink()
            bidirectional_phase_path = bidirectional_phase_detail_path(prefix)
            if bidirectional_phase_path.exists():
                bidirectional_phase_path.unlink()
            pushpull_iteration_path = pushpull_iteration_stats_path(prefix)
            if pushpull_iteration_path.exists():
                pushpull_iteration_path.unlink()
            pushpull_phase_path = pushpull_phase_detail_path(prefix)
            if pushpull_phase_path.exists():
                pushpull_phase_path.unlink()
            options = BenchmarkOptions(
                attached_db=attached_db,
                query_pattern=args.query_pattern,
                pair_count=actual_pair_count,
                pair_table=pair_table,
                vertex_count=int(dataset_metadata["dataset_metadata_person_rows"]),
                edge_count=int(dataset_metadata["dataset_metadata_person_knows_person_rows"]),
                threads=args.threads,
                benchmark_prefix=prefix,
                recursive_max_depth=args.recursive_max_depth,
                build_reverse_csr=args.build_reverse_csr,
                metrics_enabled=args.metrics,
                push_pull_frontier_gate=args.push_pull_frontier_gate,
                deduplicate_pairs=args.deduplicate_pairs,
                grouped_batches=args.grouped_batches,
                threads_per_batch=args.threads_per_batch,
                max_concurrent_batches=args.max_concurrent_batches,
                reverse_orientation_ratio=args.reverse_orientation_ratio,
                source_group_ratio=args.source_group_ratio,
            )
            query_sql = mode_sql(mode, options)
            benchmark_sql = setup_sql(options)
            if args.metrics:
                benchmark_sql += query_profiling_sql(prefix)
            benchmark_sql += query_sql
            output, timers = run_duckdb_timed_script(benchmark_sql, args.timeout)
            row = parse_csv_row(output)
            row["scale_factor"] = target_value
            row["threads"] = args.threads
            row["repeat"] = repeat
            row["query_pattern"] = args.query_pattern
            row["metrics_enabled"] = int(args.metrics)
            row["deduplicate_pairs"] = int(args.deduplicate_pairs)
            row["grouped_batches"] = int(args.grouped_batches and mode == "operator")
            row["threads_per_batch"] = args.threads_per_batch if mode == "operator" else ""
            row["max_concurrent_batches"] = args.max_concurrent_batches if mode == "operator" else ""
            row["reverse_orientation_ratio"] = args.reverse_orientation_ratio if mode == "operator" else ""
            row["source_group_ratio"] = args.source_group_ratio if mode == "operator" else ""
            row["pair_table"] = pair_table
            row["pair_shape"] = pair_shape
            row["graphalytics_algorithm"] = graphalytics_algorithm
            row["graphalytics_source_vertex"] = graphalytics_source_vertex
            row["graphalytics_reference_match"] = ""
            row.update(pair_profile)
            row["recursive_max_depth"] = args.recursive_max_depth if mode == "recursive" else ""
            if mode == "csr":
                row["setup_s"] = f"{sum(timers[:-1]):.6f}"
                row["csr_build_s"] = f"{timers[-1]:.6f}"
                row["query_s"] = f"{timers[-1]:.6f}"
            elif mode == "index_build":
                # DROP INDEX, CREATE INDEX, result row: the CREATE INDEX statement is the build
                row["setup_s"] = f"{sum(timers[:-2]):.6f}"
                row["csr_build_s"] = f"{timers[-2]:.6f}"
                row["query_s"] = f"{timers[-2]:.6f}"
            else:
                row["setup_s"] = f"{sum(timers[:-1]):.6f}"
                row["csr_build_s"] = ""
                row["query_s"] = f"{timers[-1]:.6f}"
            row["total_s"] = f"{sum(timers):.6f}"
            row.update(read_phase_timing(prefix))
            row.update(read_query_profile(prefix))
            row["database"] = str(attached_db)
            row.update(run_metadata)
            row.update(dataset_metadata)
            if graphalytics_reference_profile is not None:
                verify_graphalytics_bfs_result(row, graphalytics_reference_profile)
                row["graphalytics_reference_match"] = 1
            results.append(row)
            print(json.dumps(row, sort_keys=True))

    if args.verify:
        verify_result_rows(results)

    write_benchmark_outputs(results_dir, args.query_pattern, pair_shape, pair_label, args.mode, results)


def run_kuzu_graphalytics_bfs(args):
    if not args.dataset:
        raise SystemExit("--system kuzu currently requires --dataset")
    if args.query_pattern != "graphalytics_bfs":
        raise SystemExit("--system kuzu currently supports --query-pattern graphalytics_bfs")
    if args.pair_table is not None:
        raise SystemExit("--system kuzu graphalytics_bfs uses the official source/all-targets shape; do not pass --pair-table")

    kuzu = require_kuzu()
    target_value = graphalytics_name(args.dataset)
    target_label = graphalytics_label(target_value)
    db_path = graphalytics_kuzu_db_path(target_value)
    if not db_path.exists():
        raise SystemExit(f"Missing Kuzu benchmark database: {db_path}. Run prepare --system kuzu first.")

    results_dir = DATA_ROOT / "results" / target_label
    results_dir.mkdir(parents=True, exist_ok=True)
    source_vertex = graphalytics_bfs_source_vertex(target_value)
    reference_profile = graphalytics_bfs_reference_profile(target_value)
    max_depth = min(args.recursive_max_depth, 30)
    if args.verify and int(reference_profile["max_len"]) > max_depth:
        raise SystemExit(
            f"Kuzu shortest-path upper bound is capped at {max_depth}, but {target_value} "
            f"reference max_len is {reference_profile['max_len']}."
        )
    dataset_metadata = read_kuzu_benchmark_metadata(target_value)
    vertex_count = int(dataset_metadata["dataset_metadata_person_rows"])
    pair_profile = {
        "pair_table_rows": str(vertex_count),
        "distinct_src_count": "1",
        "distinct_dst_count": str(vertex_count),
        "unique_pair_count": str(vertex_count),
        "duplicate_pair_count": "0",
        "self_pair_count": "1",
    }

    started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    generated_run_id = f"{int(time.time())}_{args.system_name}_{target_label}_{args.query_pattern}_native_threads{args.threads}"
    run_metadata = benchmark_run_metadata(args, started_at, args.run_id or generated_run_id)
    query = f"""
MATCH (s:Person {{id: {source_vertex}}})-[e:Knows* SHORTEST 1..{max_depth}]->(d:Person)
WHERE d.id <> {source_vertex}
RETURN count(d.id), sum(length(e)), min(length(e)), max(length(e))
"""

    db = kuzu.Database(str(db_path), read_only=True)
    conn = kuzu.Connection(db, num_threads=args.threads)
    if hasattr(conn, "set_max_threads_for_exec"):
        conn.set_max_threads_for_exec(args.threads)

    results = []
    for repeat in range(1, args.repeats + 1):
        start = time.perf_counter()
        output = kuzu_query_single_row(conn, query)
        query_s = time.perf_counter() - start
        reachable_without_source = int(kuzu_row_get(output, 0, 0) or 0)
        total_without_source = int(kuzu_row_get(output, 1, 0) or 0)
        min_without_source = kuzu_row_get(output, 2, None)
        max_without_source = kuzu_row_get(output, 3, None)
        reachable_count = reachable_without_source + 1
        total_len = total_without_source
        min_len = 0
        max_len = int(max_without_source or 0)
        if min_without_source is not None:
            min_len = min(0, int(min_without_source))

        row = {
            "scale_factor": target_value,
            "mode": "native",
            "threads": args.threads,
            "repeat": repeat,
            "query_pattern": args.query_pattern,
            "metrics_enabled": 0,
            "deduplicate_pairs": 0,
            "grouped_batches": 0,
            "threads_per_batch": "",
            "max_concurrent_batches": "",
            "reverse_orientation_ratio": "",
            "source_group_ratio": "",
            "recursive_max_depth": max_depth,
            "graphalytics_algorithm": "bfs",
            "graphalytics_source_vertex": source_vertex,
            "graphalytics_reference_match": "",
            "pair_count": str(vertex_count),
            "pair_table": graphalytics_bfs_pair_table_name(),
            "pair_shape": "graphalytics_bfs",
            "reachable_count": str(reachable_count),
            "total_len": str(total_len),
            "min_len": str(min_len),
            "max_len": str(max_len),
            "setup_s": "0.000000",
            "csr_build_s": "",
            "local_csr_forward_s": "",
            "local_csr_reverse_s": "",
            "local_csr_pull_s": "",
            "bfs_s": "",
            "bfs_batches": "",
            "dedupe_build_s": "",
            "dedupe_scatter_s": "",
            "dedupe_batches": "",
            "dedupe_scatter_batches": "",
            "dedupe_input_pairs": "",
            "dedupe_unique_pairs": "",
            "dedupe_duplicate_pairs": "",
            "dedupe_remap_memory_bytes": "",
            "source_group_build_s": "",
            "source_group_bfs_s": "",
            "source_group_count": "",
            "source_group_output_chunks": "",
            "local_csr_forward_memory_bytes": "",
            "local_csr_reverse_memory_bytes": "",
            "local_csr_pull_memory_bytes": "",
            "query_s": f"{query_s:.6f}",
            "total_s": f"{query_s:.6f}",
            "database": str(db_path),
        }
        row.update(pair_profile)
        row.update(run_metadata)
        row.update(dataset_metadata)
        if args.verify:
            verify_graphalytics_bfs_result(row, reference_profile)
            row["graphalytics_reference_match"] = 1
        results.append(row)
        print(json.dumps(row, sort_keys=True))

    write_benchmark_outputs(results_dir, args.query_pattern, "graphalytics_bfs", "official_bfs", "native", results)


def run_neo4j_graphalytics_bfs(args):
    if not args.dataset:
        raise SystemExit("--system neo4j currently requires --dataset")
    if args.query_pattern != "graphalytics_bfs":
        raise SystemExit("--system neo4j currently supports --query-pattern graphalytics_bfs")
    if args.pair_table is not None:
        raise SystemExit(
            "--system neo4j graphalytics_bfs uses the official source/all-targets shape; "
            "do not pass --pair-table"
        )
    if args.threads > args.neo4j_gds_max_concurrency:
        raise SystemExit(
            f"Neo4j GDS concurrency {args.threads} exceeds the configured limit "
            f"{args.neo4j_gds_max_concurrency}. GDS Community is limited to "
            f"{NEO4J_GDS_COMMUNITY_MAX_CONCURRENCY} threads."
        )

    target_value = graphalytics_name(args.dataset)
    target_label = graphalytics_label(target_value)
    data_dir = graphalytics_neo4j_data_dir(target_value)
    metadata_path = graphalytics_neo4j_metadata_path(target_value)
    if not data_dir.exists() or not metadata_path.exists():
        raise SystemExit(
            f"Missing Neo4j benchmark database: {data_dir}. "
            "Run prepare --system neo4j first."
        )

    results_dir = DATA_ROOT / "results" / target_label
    results_dir.mkdir(parents=True, exist_ok=True)
    source_vertex = graphalytics_bfs_source_vertex(target_value)
    reference_profile = graphalytics_bfs_reference_profile(target_value)
    dataset_metadata = read_neo4j_benchmark_metadata(target_value)
    vertex_count = int(dataset_metadata["dataset_metadata_person_rows"])
    pair_profile = {
        "pair_table_rows": str(vertex_count),
        "distinct_src_count": "1",
        "distinct_dst_count": str(vertex_count),
        "unique_pair_count": str(vertex_count),
        "duplicate_pair_count": "0",
        "self_pair_count": "1",
    }

    started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    generated_run_id = (
        f"{int(time.time())}_{args.system_name}_{target_label}_{args.query_pattern}_"
        f"gds_delta_threads{args.threads}"
    )
    run_metadata = benchmark_run_metadata(args, started_at, args.run_id or generated_run_id)
    docker = container_name = connection = None
    try:
        docker, container_name, connection, gds_version = start_neo4j_server(target_value, args)
        run_metadata["benchmark_system_runtime_version"] = f"gds-{gds_version}"

        source_start = time.perf_counter()
        _, source_rows = neo4j_http_query(
            connection,
            "MATCH (source:Person {id: $source}) RETURN id(source) AS sourceNode",
            {"source": source_vertex},
        )
        source_lookup_s = time.perf_counter() - source_start
        if len(source_rows) != 1:
            raise RuntimeError(
                f"Expected one Neo4j source node for Graphalytics vertex {source_vertex}, "
                f"got {len(source_rows)}"
            )
        source_node = int(source_rows[0][0])

        projection_start = time.perf_counter()
        _, projection_rows = neo4j_http_query(
            connection,
            """
CALL gds.graph.project(
    'graphalytics',
    'Person',
    {KNOWS: {orientation: 'NATURAL'}},
    {readConcurrency: $concurrency}
)
YIELD nodeCount, relationshipCount, projectMillis
RETURN nodeCount, relationshipCount, projectMillis
""",
            {"concurrency": args.threads},
        )
        graph_projection_s = time.perf_counter() - projection_start
        if len(projection_rows) != 1:
            raise RuntimeError(f"Expected one Neo4j GDS projection row, got {projection_rows}")
        projected_nodes, projected_edges, project_millis = (int(value) for value in projection_rows[0])
        expected_edges = int(dataset_metadata["dataset_metadata_person_knows_person_rows"])
        if projected_nodes != vertex_count or projected_edges != expected_edges:
            raise RuntimeError(
                "Neo4j GDS projection count mismatch: "
                f"nodes={projected_nodes}/{vertex_count}, edges={projected_edges}/{expected_edges}"
            )

        query = """
CALL gds.allShortestPaths.delta.stream('graphalytics', {
    sourceNode: $sourceNode,
    concurrency: $concurrency,
    delta: 1.0,
    logProgress: false
})
YIELD totalCost
RETURN count(*) AS reachable_count,
       toInteger(sum(totalCost)) AS total_len,
       toInteger(min(totalCost)) AS min_len,
       toInteger(max(totalCost)) AS max_len
"""
        results = []
        for repeat in range(1, args.repeats + 1):
            start = time.perf_counter()
            _, query_rows = neo4j_http_query(
                connection,
                query,
                {"sourceNode": source_node, "concurrency": args.threads},
            )
            query_s = time.perf_counter() - start
            if len(query_rows) != 1:
                raise RuntimeError(f"Expected one Neo4j GDS result row, got {query_rows}")
            reachable_count, total_len, min_len, max_len = query_rows[0]
            first_setup_s = source_lookup_s + graph_projection_s if repeat == 1 else 0.0
            row = {
                "scale_factor": target_value,
                "mode": "native_gds_delta",
                "threads": args.threads,
                "repeat": repeat,
                "query_pattern": args.query_pattern,
                "metrics_enabled": 0,
                "deduplicate_pairs": 0,
                "grouped_batches": 0,
                "threads_per_batch": "",
                "max_concurrent_batches": "",
                "reverse_orientation_ratio": "",
                "source_group_ratio": "",
                "recursive_max_depth": "",
                "graphalytics_algorithm": "unweighted_delta_sssp",
                "graphalytics_source_vertex": source_vertex,
                "graphalytics_reference_match": "",
                "pair_count": str(vertex_count),
                "pair_table": graphalytics_bfs_pair_table_name(),
                "pair_shape": "graphalytics_bfs",
                "reachable_count": str(int(reachable_count or 0)),
                "total_len": str(int(total_len or 0)),
                "min_len": str(int(min_len or 0)),
                "max_len": str(int(max_len or 0)),
                "setup_s": f"{first_setup_s:.6f}",
                "graph_projection_s": f"{graph_projection_s:.6f}" if repeat == 1 else "",
                "graph_projection_reported_s": f"{project_millis / 1000.0:.6f}" if repeat == 1 else "",
                "source_lookup_s": f"{source_lookup_s:.6f}" if repeat == 1 else "",
                "csr_build_s": "",
                "local_csr_forward_s": "",
                "local_csr_reverse_s": "",
                "local_csr_pull_s": "",
                "bfs_s": "",
                "bfs_batches": "",
                "dedupe_build_s": "",
                "dedupe_scatter_s": "",
                "dedupe_batches": "",
                "dedupe_scatter_batches": "",
                "dedupe_input_pairs": "",
                "dedupe_unique_pairs": "",
                "dedupe_duplicate_pairs": "",
                "dedupe_remap_memory_bytes": "",
                "source_group_build_s": "",
                "source_group_bfs_s": "",
                "source_group_count": "",
                "source_group_output_chunks": "",
                "local_csr_forward_memory_bytes": "",
                "local_csr_reverse_memory_bytes": "",
                "local_csr_pull_memory_bytes": "",
                "query_s": f"{query_s:.6f}",
                "total_s": f"{query_s + first_setup_s:.6f}",
                "database": str(data_dir),
            }
            row.update(pair_profile)
            row.update(run_metadata)
            row.update(dataset_metadata)
            if args.verify:
                verify_graphalytics_bfs_result(row, reference_profile)
                row["graphalytics_reference_match"] = 1
            results.append(row)
            print(json.dumps(row, sort_keys=True))

        write_benchmark_outputs(
            results_dir,
            args.query_pattern,
            "graphalytics_bfs",
            "official_bfs",
            "native_gds_delta",
            results,
        )
    finally:
        if docker is not None and container_name is not None and connection is not None:
            stop_neo4j_server(docker, container_name, connection)


def run_benchmark(args):
    args.system_name = args.system_name or args.system
    if args.trials < 1:
        raise SystemExit("--trials must be at least 1")
    if args.trials > 1:
        if args.system != "duckpgq" or args.mode != "sql_match_cache":
            raise SystemExit("--trials currently applies only to DuckPGQ --mode sql_match_cache")
        target = args.dataset or sf_name(args.scale_factor)
        trial_group = args.run_id or (
            f"{int(time.time())}_{args.system_name}_{target}_{args.query_pattern}_"
            f"{args.mode}_threads{args.threads}"
        )
        for trial in range(1, args.trials + 1):
            trial_args = argparse.Namespace(**vars(args))
            trial_args.trials = 1
            trial_args.run_id = f"{trial_group}_trial{trial}"
            run_benchmark(trial_args)
        return
    if args.system == "duckpgq":
        run_duckpgq_benchmark(args)
    elif args.system == "kuzu":
        run_kuzu_graphalytics_bfs(args)
    elif args.system == "neo4j":
        run_neo4j_graphalytics_bfs(args)
    else:
        raise SystemExit(f"Unsupported benchmark system: {args.system}")


def sweep_graphalytics_bfs(args):
    args.system_name = args.system_name or args.system
    datasets = expand_graphalytics_datasets(args.datasets)
    thread_counts = args.threads
    if thread_counts is None:
        thread_counts = [1, 2, 4] if args.system == "neo4j" else [8, 16, 24, 32]
    completed = 0
    skipped = []
    for dataset in datasets:
        db_file = graphalytics_system_database_path(args.system, dataset)
        if args.skip_missing and not db_file.exists():
            print(f"Skipping {dataset}: missing {db_file}. Run prepare --system {args.system} --graphalytics-datasets {dataset} first.")
            skipped.append(dataset)
            continue
        for threads in thread_counts:
            run_args = argparse.Namespace(**vars(args))
            run_args.scale_factor = None
            run_args.dataset = dataset
            run_args.threads = threads
            run_args.pairs = 1024
            run_args.query_pattern = "graphalytics_bfs"
            run_args.source_count = None
            run_args.target_count = None
            run_args.pair_table = None
            run_args.pair_shape = "random"
            run_args.build_reverse_csr = False
            run_args.run_id = f"{args.run_id}_{graphalytics_label(dataset)}_threads{threads}" if args.run_id else None
            print(
                f"Running Graphalytics BFS sweep: dataset={dataset} threads={threads} "
                f"mode={run_args.mode} repeats={args.repeats}"
            )
            run_benchmark(run_args)
            completed += 1
    print(f"Completed {completed} Graphalytics BFS sweep runs.")
    if skipped:
        print("Skipped missing datasets: " + ", ".join(skipped))


# ---------------------------------------------------------------------------------------------------------------------
# Update workload (W16): a query stream interleaved with committed batches of LDBC knows inserts and deletes.
# ---------------------------------------------------------------------------------------------------------------------

UPDATE_LOG_TABLE = "knows_update_log"
UPDATE_CONFIGS = ("build", "index_auto", "index_nofold", "index_per_row")
WORK_ROOT = DATA_ROOT / "work"


def ensure_update_log(scale_factor):
    """Stages the LDBC BI insert and delete batches of Person_knows_Person as one ordered log in the benchmark
    database. Only edges between snapshot persons are kept, inserts that duplicate an existing edge and deletes
    without a matching edge are dropped, so the edge count after any prefix of the log is known exactly (the
    build-per-query route needs the exact count)."""
    database = db_path(scale_factor)
    probe = run_duckdb(BENCH_DUCKDB, database,
                       f"SELECT count(*) FROM information_schema.tables WHERE table_name = '{UPDATE_LOG_TABLE}';",
                       quiet=True)[0]
    if probe.strip().splitlines()[-1].strip() == "1":
        return
    if is_graphalytics_target(scale_factor):
        run_duckdb(BENCH_DUCKDB, database, f"CREATE TABLE {UPDATE_LOG_TABLE} (seq BIGINT, op VARCHAR, person1id BIGINT, "
                                           f"person2id BIGINT, event_time TIMESTAMP);", quiet=True)
        return
    # The generator writes the dynamic batches as <op>/dynamic/Person_knows_Person/batch_id=<date>/*.parquet
    dynamic = source_dir(scale_factor) / "graphs" / "parquet" / "bi" / "composite-merged-fk"
    inserts = dynamic / "inserts" / "dynamic" / "Person_knows_Person"
    deletes = dynamic / "deletes" / "dynamic" / "Person_knows_Person"
    for path in (inserts, deletes):
        if not path.is_dir():
            raise FileNotFoundError(f"Missing LDBC update batches: {path}")
    sql = f"""
CREATE TABLE {UPDATE_LOG_TABLE}_raw AS
WITH ops AS (
    SELECT creationDate AS event_time, 'insert' AS op, Person1Id::BIGINT AS person1id, Person2Id::BIGINT AS person2id
    FROM read_parquet({sql_string(str(inserts / "**" / "*.parquet"))})
    UNION ALL
    SELECT deletionDate, 'delete', Person1Id::BIGINT, Person2Id::BIGINT
    FROM read_parquet({sql_string(str(deletes / "**" / "*.parquet"))})
)
SELECT row_number() OVER (ORDER BY event_time, op, person1id, person2id) AS seq, op, person1id, person2id, event_time
FROM ops o
WHERE EXISTS (SELECT 1 FROM person p WHERE p.id = o.person1id)
  AND EXISTS (SELECT 1 FROM person p WHERE p.id = o.person2id);

-- inserts that duplicate a snapshot edge or an earlier insert
DELETE FROM {UPDATE_LOG_TABLE}_raw r
WHERE op = 'insert' AND (
    EXISTS (SELECT 1 FROM person_knows_person k WHERE k.person1id = r.person1id AND k.person2id = r.person2id)
    OR EXISTS (SELECT 1 FROM {UPDATE_LOG_TABLE}_raw i WHERE i.op = 'insert' AND i.person1id = r.person1id
               AND i.person2id = r.person2id AND i.seq < r.seq));

-- deletes without a matching snapshot edge or earlier insert, and repeated deletes of the same edge
DELETE FROM {UPDATE_LOG_TABLE}_raw r
WHERE op = 'delete' AND (
    NOT (EXISTS (SELECT 1 FROM person_knows_person k WHERE k.person1id = r.person1id AND k.person2id = r.person2id)
         OR EXISTS (SELECT 1 FROM {UPDATE_LOG_TABLE}_raw i WHERE i.op = 'insert' AND i.person1id = r.person1id
                    AND i.person2id = r.person2id AND i.seq < r.seq))
    OR EXISTS (SELECT 1 FROM {UPDATE_LOG_TABLE}_raw d WHERE d.op = 'delete' AND d.person1id = r.person1id
               AND d.person2id = r.person2id AND d.seq < r.seq));

CREATE TABLE {UPDATE_LOG_TABLE} AS
SELECT row_number() OVER (ORDER BY seq) AS seq, op, person1id, person2id, event_time
FROM {UPDATE_LOG_TABLE}_raw;
DROP TABLE {UPDATE_LOG_TABLE}_raw;
SELECT op, count(*) FROM {UPDATE_LOG_TABLE} GROUP BY op ORDER BY op;
"""
    print(f"Staging {UPDATE_LOG_TABLE} for {sf_name(scale_factor)}")
    output, elapsed = run_duckdb(BENCH_DUCKDB, database, sql, quiet=True)
    print(output.strip().splitlines()[-3:], f"({elapsed:.1f}s)")


def update_batch_edge_counts(scale_factor, batch_size, batches):
    """Edge count of person_knows_person after each batch, and the inserts/deletes per batch."""
    sql = f"""
WITH per_batch AS (
    SELECT ((seq - 1) // {batch_size})::BIGINT AS batch, sum(CASE WHEN op = 'insert' THEN 1 ELSE 0 END) AS ins,
           sum(CASE WHEN op = 'delete' THEN 1 ELSE 0 END) AS del
    FROM {UPDATE_LOG_TABLE} WHERE seq <= {batch_size * batches} GROUP BY 1
)
SELECT batch, ins, del, (SELECT count(*) FROM person_knows_person) + sum(ins - del) OVER (ORDER BY batch) AS edges
FROM per_batch ORDER BY batch;
"""
    output, _ = run_duckdb(BENCH_DUCKDB, db_path(scale_factor), sql, quiet=True)
    rows = list(csv.DictReader(output.strip().splitlines()))
    if len(rows) != batches:
        raise RuntimeError(f"The update log has only {len(rows)} batches of {batch_size} operations, {batches} requested")
    return rows


def update_query_sql(config, step, options, edge_count):
    """One timed query of the stream; the row identifies the step."""
    pairs = f"ldbc.{options.pair_table}"
    head = (f"SELECT 'query' AS kind, {step} AS step, count(*) AS pair_count, count(len) AS reachable_count, "
            f"sum(len) AS total_len, min(len) AS min_len, max(len) AS max_len")
    if config == "build":
        return f"""{head}
FROM (
    SELECT iterativelengthoperator(
        src, dst,
        struct_pack(src := pathfinding_edge_src, dst := pathfinding_edge_dst),
        {options.vertex_count}::BIGINT, {edge_count}::BIGINT,
        {sql_string(f"graph:{options.attached_db}")}) AS len
    FROM {pairs},
        (SELECT a.rowid::BIGINT AS pathfinding_edge_src,
                c.rowid::BIGINT AS pathfinding_edge_dst
         FROM ldbc.person_knows_person k
         JOIN ldbc.person a ON a.id = k.person1id
         JOIN ldbc.person c ON c.id = k.person2id) pathfinding_edges
);"""
    return f"""{head}
FROM (
    SELECT iterativelengthoperator(src, dst, 0::BIGINT, 0::BIGINT, {sql_string(CSR_INDEX_KEY)}) AS len
    FROM pathfinding_index_pairs
);"""


def update_run_statements(config, args, options, batch_rows, work_db):
    """Ordered (tag, step, sql) statements of one configuration; every statement gets one .timer line."""
    statements = []

    def add(tag, step, sql):
        statements.append((tag, step, sql.strip()))

    add("setup", 0, f"LOAD {sql_string(DUCKPGQ_EXTENSION)};")
    if foreign_key_setting_sql():
        add("setup", 0, foreign_key_setting_sql().strip())
    add("setup", 0, f"SET threads={args.threads};")
    add("setup", 0, "SET experimental_path_finding_operator=true;")
    add("setup", 0, f"ATTACH {sql_string(work_db)} AS ldbc;")
    add("setup", 0, "SELECT delete_csr(2147483647) AS duckpgq_state_init;")
    for line in operator_settings_sql(options).strip().splitlines():
        add("setup", 0, line)
    if config == "build":
        add("setup", 0, f"DROP INDEX IF EXISTS ldbc.main.{CSR_INDEX_NAME};")
    else:
        ratio = args.fold_ratio if config == "index_auto" else 0
        add("setup", 0, f"SET duckpgq_csr_index_fold_ratio = {ratio};")
        if config == "index_per_row":
            # Snapshot visibility decided per logged row instead of per change group (the per-row cost claim)
            add("setup", 0, "SET duckpgq_csr_index_change_groups = false;")
        add("index_build", 0, f"DROP INDEX IF EXISTS ldbc.main.{CSR_INDEX_NAME};")
        add("index_build", 0, create_csr_index_sql(if_not_exists=False))
        add("setup", 0, f"""CREATE OR REPLACE TEMP TABLE pathfinding_index_pairs AS
SELECT a.id::BIGINT AS src, b.id::BIGINT AS dst
FROM ldbc.{options.pair_table} p
JOIN ldbc.person a ON a.rowid = p.src
JOIN ldbc.person b ON b.rowid = p.dst;""")
    stats_sql = (f"SELECT 'stats' AS kind, {{step}} AS step, duckpgq_csr_index_stats('ldbc.main.person_knows_person', "
                 f"'{CSR_INDEX_NAME}') || ';' || duckpgq_csr_index_fold_stats('ldbc.main.person_knows_person', "
                 f"'{CSR_INDEX_NAME}') AS stats;")
    snapshot_edges = int(batch_rows[0]["edges"]) - int(batch_rows[0]["ins"]) + int(batch_rows[0]["del"])
    for step in range(0, args.batches + 1):
        edge_count = snapshot_edges if step == 0 else int(batch_rows[step - 1]["edges"])
        for _ in range(args.queries_per_batch):
            add("query", step, update_query_sql(config, step, options, edge_count))
        if config != "build":
            add("stats", step, stats_sql.format(step=step))
        add("count", step, f"SELECT 'count' AS kind, {step} AS step, count(*) AS edges, {edge_count} AS expected "
                           f"FROM ldbc.person_knows_person;")
        # The WAL size after the step: a drop marks a DuckDB checkpoint (automatic at checkpoint_threshold, 16 MB by
        # default), which rewrites the table's modified row groups and the dirty index; the paper reports where they
        # fall instead of changing the default
        add("wal", step, f"SELECT 'wal' AS kind, {step} AS step, (SELECT wal_size FROM pragma_database_size() "
                         f"WHERE database_name = 'ldbc') AS wal_size;")
        if step == args.batches:
            break
        lo = step * args.batch_size
        hi = lo + args.batch_size
        add("update", step + 1, "BEGIN TRANSACTION;")
        add("update", step + 1, f"""INSERT INTO ldbc.person_knows_person
SELECT person1id, person2id FROM ldbc.{UPDATE_LOG_TABLE} WHERE seq > {lo} AND seq <= {hi} AND op = 'insert';""")
        add("update", step + 1, f"""DELETE FROM ldbc.person_knows_person k
USING (SELECT person1id, person2id FROM ldbc.{UPDATE_LOG_TABLE} WHERE seq > {lo} AND seq <= {hi} AND op = 'delete') u
WHERE k.person1id = u.person1id AND k.person2id = u.person2id;""")
        add("update", step + 1, "COMMIT;")
    return statements


def run_update_script(statements, timeout_s):
    """Runs the statements in one CLI process and returns per-statement timers and the CSV result blocks."""
    script = ".timer on\n" + "\n".join(sql for _, _, sql in statements) + "\n"
    result = subprocess.run([str(BENCH_DUCKDB), "-unsigned", "-csv"], cwd=REPO_ROOT, text=True, input=script,
                            capture_output=True, timeout=timeout_s)
    output = (result.stdout + result.stderr).strip()
    if result.returncode != 0 or "Error:" in output:
        raise RuntimeError(output[-4000:])
    timers = []
    blocks = []
    current = []
    for line in output.splitlines():
        match = re.match(r"Run Time \(s\): real ([0-9.]+)", line)
        if match:
            timers.append(float(match.group(1)))
            blocks.append("\n".join(current).strip())
            current = []
        elif line.strip():
            current.append(line)
    if len(timers) != len(statements):
        raise RuntimeError(f"Expected {len(statements)} timers, got {len(timers)}:\n{output[-3000:]}")
    return timers, blocks


def parse_pretty_bytes(text):
    """Bytes from DuckDB's pretty-printed sizes ('0 bytes', '12.3 MiB', '1.2 GiB')"""
    match = re.match(r"\s*([\d.]+)\s*([KMGT]i?B|bytes?)\s*$", text or "")
    if not match:
        return ""
    value, unit = float(match.group(1)), match.group(2)
    scale = {"bytes": 1, "byte": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4,
             "KB": 1000, "MB": 1000 ** 2, "GB": 1000 ** 3, "TB": 1000 ** 4}[unit]
    return int(value * scale)


def parse_kind_row(block):
    rows = list(csv.DictReader(block.splitlines()))
    if len(rows) != 1:
        raise RuntimeError(f"Expected one result row, got: {block}")
    return rows[0]


KNOWS_SCHEMAS = ("stored", "plain", "fk")
# The CSR index requires a foreign key on each key column by default (duckpgq_csr_index_requires_foreign_key, 10 Dec).
# The benchmark databases declare no keys, so the harness switches the requirement off in every DuckPGQ session
# unless the working copy was given the keys (--knows-schema fk). The read-only numbers do not depend on it: the
# index and the queries are the same with and without the keys (probes_9dec_foreign_key).
FOREIGN_KEY_REQUIRED = False
_FOREIGN_KEY_SETTING_KNOWN = None


def foreign_key_setting_known():
    """Whether the extension under test has the setting (builds before 10 Dec do not)"""
    global _FOREIGN_KEY_SETTING_KNOWN
    if _FOREIGN_KEY_SETTING_KNOWN is None:
        result = subprocess.run([str(BENCH_DUCKDB), "-unsigned", "-csv", "-c",
                                 f"LOAD {sql_string(DUCKPGQ_EXTENSION)}; SELECT count(*) FROM duckdb_settings() "
                                 "WHERE name = 'duckpgq_csr_index_requires_foreign_key';"],
                                cwd=REPO_ROOT, text=True, capture_output=True)
        _FOREIGN_KEY_SETTING_KNOWN = result.returncode == 0 and result.stdout.strip().splitlines()[-1:] == ["1"]
    return _FOREIGN_KEY_SETTING_KNOWN


def foreign_key_setting_sql():
    if not foreign_key_setting_known():
        return ""
    return f" SET GLOBAL duckpgq_csr_index_requires_foreign_key = {'true' if FOREIGN_KEY_REQUIRED else 'false'};"


def foreign_key_driver_arguments():
    if not foreign_key_setting_known():
        return []
    return ["--set", f"duckpgq_csr_index_requires_foreign_key={'true' if FOREIGN_KEY_REQUIRED else 'false'}"]


def apply_knows_schema(work_db, variant):
    """The SNB schema of a working copy with or without declared keys (the foreign-key probe of 9 Dec).
    stored: the copy as it is. fk: person(id) PRIMARY KEY and both knows keys FOREIGN KEY REFERENCES person(id).
    plain: person_knows_person re-created and re-filled the same way without constraints, so that the two differ in
    the constraints only. DuckDB adds a PRIMARY KEY with ALTER TABLE but no FOREIGN KEY ("No support for adding
    FOREIGN_KEY constraints with ALTER TABLE"), so the keys are declared at CREATE TABLE and the rows are loaded
    into the constrained table, in their stored order. The CSR index goes with the dropped table; the caller
    creates it again. Returns the seconds of the load into the new table."""
    global FOREIGN_KEY_REQUIRED
    FOREIGN_KEY_REQUIRED = variant == "fk"
    if variant == "stored":
        return None
    columns, _ = run_duckdb(BENCH_DUCKDB, work_db, "SELECT column_name || ' ' || data_type FROM duckdb_columns() "
                            "WHERE table_name = 'person_knows_person' ORDER BY column_index;", quiet=True)
    definitions = []
    for line in columns.strip().splitlines()[1:]:
        name = line.split(" ", 1)[0]
        reference = " REFERENCES person(id)" if variant == "fk" and name in ("person1id", "person2id") else ""
        definitions.append(line.strip().strip('"') + reference)
    if len(definitions) < 2:
        raise RuntimeError(f"person_knows_person has no columns in {work_db}: {columns}")
    primary_key = "ALTER TABLE person ADD PRIMARY KEY (id);" if variant == "fk" else ""
    run_duckdb(BENCH_DUCKDB, work_db, f"""
LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}
CREATE TABLE knows_schema_stage AS SELECT * FROM person_knows_person;
DROP TABLE person_knows_person;
{primary_key}
CREATE TABLE person_knows_person({", ".join(definitions)});
""", quiet=True)
    _, load_s = run_duckdb(BENCH_DUCKDB, work_db, f"LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}\n"
                           "INSERT INTO person_knows_person SELECT * FROM knows_schema_stage;", quiet=True)
    run_duckdb(BENCH_DUCKDB, work_db, f"LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}\nDROP TABLE knows_schema_stage;\nCHECKPOINT;",
               quiet=True)
    return load_s


def drop_index_variants(work_db):
    """A working copy of a workload that writes keeps one CSR index, the benchmark's. The microbenchmarks create
    their variants (partition geometry, row buckets, the undirected index) in the benchmark database with CREATE
    INDEX IF NOT EXISTS and leave them there, and a copy of that database carries them along: every commit of the
    update stream then maintained all of them. In the sweep of 8 Dec 2026 the update steps ran with 16 CSR indexes
    on person_knows_person; the mean update took 21.8 ms where it takes 9.2 ms with one index at SF10, and 205 ms
    against 33.2 ms at SF100. Returns the names dropped."""
    load = f"LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()} "
    listed = run_duckdb(BENCH_DUCKDB, None,
                        load + f"ATTACH {sql_string(work_db)} AS ldbc (READ_ONLY); "
                        "SELECT 'csr_index', schema_name, index_name FROM duckdb_indexes() WHERE database_name = 'ldbc' "
                        "AND sql ILIKE '%USING CSR%' ORDER BY ALL;", quiet=True)[0]
    variants = [line.split(",")[1:] for line in listed.splitlines()
                if line.startswith("csr_index,") and line.split(",")[2] != CSR_INDEX_NAME]
    if variants:
        drops = "".join(f"DROP INDEX ldbc.{schema}.{name}; " for schema, name in variants)
        run_duckdb(BENCH_DUCKDB, None, load + f"ATTACH {sql_string(work_db)} AS ldbc; {drops}CHECKPOINT ldbc;", quiet=True)
        print(f"   working copy {Path(work_db).name}: dropped {len(variants)} CSR index variants "
              f"({', '.join(name for _, name in variants)})")
    return [name for _, name in variants]


def run_update_config(config, args, options, batch_rows, run_metadata):
    base_db = db_path(args.scale_factor)
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    work_db = WORK_ROOT / f"ldbc_{sf_name(args.scale_factor)}_update_{config}.duckdb"
    for stale in (work_db, Path(str(work_db) + ".wal")):
        if stale.exists():
            stale.unlink()
    shutil.copyfile(base_db, work_db)
    dropped_variants = drop_index_variants(work_db)
    apply_knows_schema(work_db, getattr(args, "knows_schema", "stored"))
    statements = update_run_statements(config, args, options, batch_rows, work_db)
    started = time.time()
    timers, blocks = run_update_script(statements, args.timeout)
    wall_s = time.time() - started

    events = []
    update_time = {}
    index_build_s = 0.0
    for (tag, step, _), elapsed, block in zip(statements, timers, blocks):
        if tag == "index_build":
            index_build_s += elapsed
        elif tag == "update":
            update_time[step] = update_time.get(step, 0.0) + elapsed
        elif tag in ("query", "stats", "count", "wal"):
            row = parse_kind_row(block)
            row["elapsed_s"] = elapsed
            events.append((tag, step, row))

    rows = []
    stats_by_step = {}
    wal_by_step = {}
    for tag, step, row in events:
        if tag == "stats":
            parts = dict(part.split("=") for part in row["stats"].split(";"))
            stats_by_step[step] = parts
        elif tag == "wal":
            wal_by_step[step] = parse_pretty_bytes(row["wal_size"])
    for tag, step, row in events:
        if tag == "count":
            if row["edges"] != row["expected"]:
                raise RuntimeError(f"{config} step {step}: {row['edges']} edges in the table, {row['expected']} expected")
            continue
        if tag != "query":
            continue
        stats = stats_by_step.get(step, {})
        batch = batch_rows[step - 1] if step > 0 else None
        rows.append({
            "config": config,
            "step": step,
            "query_s": f"{row['elapsed_s']:.6f}",
            "update_s": f"{update_time.get(step, 0.0):.6f}" if step > 0 else "",
            "batch_inserts": batch["ins"] if batch else "",
            "batch_deletes": batch["del"] if batch else "",
            "edges": batch["edges"] if batch else "",
            "pair_count": row["pair_count"],
            "reachable_count": row["reachable_count"],
            "total_len": row["total_len"],
            "min_len": row["min_len"],
            "max_len": row["max_len"],
            "epochs": stats.get("epochs", ""),
            "delta": stats.get("delta", ""),
            "tombstones": stats.get("tombstones", ""),
            "folds": stats.get("folds", ""),
            "last_fold_ms": stats.get("last_fold_ms", ""),
            "last_fold_scan_ms": stats.get("last_fold_scan_ms", ""),
            "fold_ms": stats.get("fold_ms", ""),
            "wal_bytes": wal_by_step.get(step, ""),
            # A checkpoint ran during this step's commit when the WAL is smaller than after the previous step
            "checkpoint": "1" if step > 0 and step in wal_by_step and (step - 1) in wal_by_step
                                 and wal_by_step[step] < wal_by_step[step - 1] else "0",
            "index_build_s": f"{index_build_s:.6f}",
            "config_wall_s": f"{wall_s:.3f}",
            "index_variants_dropped": len(dropped_variants),
        })
    for row in rows:
        row.update(run_metadata)
    work_db.unlink()
    return rows


def run_update_benchmark(args):
    ensure_update_log(args.scale_factor)
    pair_shape = generated_pair_shape(args.query_pattern, "random")
    pair_table = pair_table_name(args.pairs, pair_shape)
    ensure_pair_table(args.scale_factor, args.pairs, pair_shape)
    batch_rows = update_batch_edge_counts(args.scale_factor, args.batch_size, args.batches)
    vertex_count = int(run_duckdb(BENCH_DUCKDB, db_path(args.scale_factor), "SELECT count(*) FROM person;",
                                  quiet=True)[0].strip().splitlines()[-1])
    results_dir = DATA_ROOT / "results" / sf_name(args.scale_factor)
    results_dir.mkdir(parents=True, exist_ok=True)
    options = BenchmarkOptions(
        attached_db=db_path(args.scale_factor), query_pattern=args.query_pattern, pair_count=args.pairs,
        pair_table=pair_table, vertex_count=vertex_count, edge_count=0, threads=args.threads,
        benchmark_prefix=results_dir / "update_prefix", recursive_max_depth=0, build_reverse_csr=False,
        metrics_enabled=False, push_pull_frontier_gate=2, deduplicate_pairs=False, grouped_batches=False,
        threads_per_batch=0, max_concurrent_batches=0, reverse_orientation_ratio=4, source_group_ratio=4)
    run_metadata = {
        "scale_factor": args.scale_factor, "threads": args.threads, "query_pattern": args.query_pattern,
        "batch_size": args.batch_size, "batches": args.batches, "queries_per_batch": args.queries_per_batch,
        "fold_ratio": args.fold_ratio, "benchmark_notes": args.notes,
        "repo_commit": subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True,
                                      capture_output=True).stdout.strip(),
        "benchmark_started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    all_rows = []
    for config in args.configs:
        print(f"== {config}: {args.batches} batches of {args.batch_size}, {args.queries_per_batch} "
              f"{args.query_pattern} queries per batch, threads={args.threads}")
        rows = run_update_config(config, args, options, batch_rows, run_metadata)
        all_rows.extend(rows)
        queries = [float(r["query_s"]) for r in rows]
        updates = [float(r["update_s"]) for r in rows if r["update_s"]]
        folds = len({r["epochs"] for r in rows if r["epochs"]}) - 1 if rows[0]["epochs"] else 0
        print(f"   query mean {statistics.mean(queries):.4f}s (min {min(queries):.4f}, max {max(queries):.4f}), "
              f"update mean {statistics.mean(updates):.4f}s, index build {rows[0]['index_build_s']}s, "
              f"epoch changes {folds}, wall {rows[0]['config_wall_s']}s")

    # Every configuration sees the same committed state at each step
    by_step = {}
    for row in all_rows:
        by_step.setdefault(int(row["step"]), {})[row["config"]] = (row["reachable_count"], row["total_len"])
    mismatches = [(step, results) for step, results in sorted(by_step.items()) if len(set(results.values())) > 1]
    if mismatches:
        for step, results in mismatches[:10]:
            print(f"MISMATCH step {step}: {results}")
        if args.verify:
            raise RuntimeError(f"{len(mismatches)} steps with disagreeing results across configurations")
    else:
        print(f"All {len(by_step)} steps agree across {', '.join(args.configs)}")

    timestamp = time.time_ns()
    path = results_dir / (f"update_{args.query_pattern}_pairs{args.pairs}_threads{args.threads}_batch{args.batch_size}"
                          f"x{args.batches}_{timestamp}.csv")
    fieldnames = list(all_rows[0].keys())
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(all_rows)
    print(f"Wrote {path}")


# ---------------------------------------------------------------------------------------------------------------------
# Concurrent update workload: one writer connection and R reader connections in one process (C++ driver).
# ---------------------------------------------------------------------------------------------------------------------

CONCURRENT_DRIVER_SOURCE = REPO_ROOT / "scripts" / "tools" / "update_concurrent_driver.cpp"
CONCURRENT_DRIVER_BINARY = REPO_ROOT / "build" / "release" / "update_concurrent_driver"


def build_concurrent_driver():
    """Compiles the driver against the release build's libduckdb when the binary is missing or older than the source."""
    libdir = REPO_ROOT / "build" / "release" / "src"
    if CONCURRENT_DRIVER_BINARY.exists() and CONCURRENT_DRIVER_BINARY.stat().st_mtime >= CONCURRENT_DRIVER_SOURCE.stat().st_mtime:
        return
    cmd = ["g++", "-O2", "-std=c++17", f"-I{REPO_ROOT / 'duckdb' / 'src' / 'include'}", str(CONCURRENT_DRIVER_SOURCE),
           f"-L{libdir}", "-lduckdb", f"-Wl,-rpath,{libdir}", "-o", str(CONCURRENT_DRIVER_BINARY)]
    print("Compiling", CONCURRENT_DRIVER_BINARY.name)
    subprocess.run(cmd, cwd=REPO_ROOT, check=True)


def parse_peak_rss_mib(stdout):
    """The driver's last line is peak_rss_kib=<ru_maxrss>; MiB with one decimal, or "" when the line is missing"""
    match = re.search(r"^peak_rss_kib=(\d+)", stdout, re.MULTILINE)
    return f"{int(match.group(1)) / 1024:.1f}" if match else ""


def p99(values):
    """The 99th percentile by rank over a non-empty list (the same rule the throughput rows use)"""
    ordered = sorted(values)
    return ordered[int(0.99 * (len(ordered) - 1))]


def format_ms(ms):
    """Milliseconds with one decimal under 100 and none above"""
    return f"{ms:.1f}" if ms < 100 else f"{ms:.0f}"


def run_update_concurrent(args):
    pair_shape = generated_pair_shape(args.query_pattern, "random")
    pair_table = pair_table_name(args.pairs, pair_shape)
    if not args.no_prepare:
        # Both write to the scale factor's database when the update log or the pair table is missing or stale
        ensure_update_log(args.scale_factor)
        ensure_pair_table(args.scale_factor, args.pairs, pair_shape)
    build_concurrent_driver()
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    work_db = WORK_ROOT / f"ldbc_{sf_name(args.scale_factor)}_concurrent.duckdb"
    for stale in (work_db, Path(str(work_db) + ".wal")):
        if stale.exists():
            stale.unlink()
    shutil.copyfile(db_path(args.scale_factor), work_db)
    # The concurrent driver drops every other CSR index of its copy itself (dropped_other_indexes in its log)
    if args.knows_schema != "stored":
        # The re-created table has no CSR index: the driver creates it before the clock starts
        apply_knows_schema(work_db, args.knows_schema)
        args.recreate_index = True
    results_dir = DATA_ROOT / "results" / sf_name(args.scale_factor)
    results_dir.mkdir(parents=True, exist_ok=True)
    output = results_dir / (f"concurrent_{args.query_pattern}_pairs{args.pairs}_threads{args.threads}_readers{args.readers}"
                            f"_batch{args.batch_size}x{args.batches}_pause{args.writer_pause_ms}_fold{args.fold_ratio}"
                            f"_{args.tag + '_' if args.tag else ''}{time.time_ns()}.csv")
    cmd = [str(CONCURRENT_DRIVER_BINARY), "--database", str(work_db), "--extension", str(DUCKPGQ_EXTENSION),
           "--output", str(output), "--pair-table", pair_table, "--index-name", CSR_INDEX_NAME,
           "--threads", str(args.threads), "--readers", str(args.readers), "--batches", str(args.batches),
           "--batch-size", str(args.batch_size), "--writer-pause-ms", str(args.writer_pause_ms),
           "--fold-ratio", str(args.fold_ratio)]
    for setting in args.settings:
        cmd += ["--set", setting]
    cmd += foreign_key_driver_arguments()
    if args.recreate_index:
        cmd.append("--recreate-index")
    # Optional cap on the workers per query (the kernels no longer need one: they run as event chains)
    threads_per_batch = args.threads_per_batch
    if threads_per_batch:
        cmd += ["--threads-per-batch", str(threads_per_batch)]
    if args.routes == "index":
        cmd.append("--no-build")
    elif args.routes == "build":
        cmd.append("--no-index")
    print(" ".join(cmd[1:]))
    result = subprocess.run(cmd, cwd=REPO_ROOT, text=True, capture_output=True, timeout=args.timeout)
    sys.stdout.write(result.stdout)
    sys.stderr.write(result.stderr)
    work_db.unlink()
    if result.returncode != 0:
        raise SystemExit(f"concurrent driver failed with exit code {result.returncode}")
    # Append the run metadata as extra columns so the CSV is self-describing
    rows = list(csv.DictReader(output.open()))
    metadata = {
        "scale_factor": args.scale_factor, "threads": args.threads, "readers": args.readers,
        "query_pattern": args.query_pattern, "batch_size": args.batch_size, "batches": args.batches,
        "writer_pause_ms": args.writer_pause_ms, "fold_ratio": args.fold_ratio, "threads_per_batch": threads_per_batch,
        "settings": " ".join(args.settings), "benchmark_notes": args.notes,
        "repo_commit": subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True,
                                      capture_output=True).stdout.strip(),
        "peak_rss_mib": parse_peak_rss_mib(result.stdout),
    }
    for row in rows:
        row.update(metadata)
    with output.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    kinds = collections.Counter(row["kind"] for row in rows)
    for kind in ("query_index", "query_build", "commit"):
        values = [float(row["elapsed_s"]) for row in rows if row["kind"] == kind]
        if values:
            print(f"   {kind}: n={len(values)} median {statistics.median(values):.4f}s p99 {p99(values):.4f}s "
                  f"max {max(values):.4f}s")
    print(f"   mismatches={kinds.get('mismatch', 0)} errors={kinds.get('error', 0)} "
          f"peak_rss_mib={metadata['peak_rss_mib'] or '?'}")
    print(f"Wrote {output}")
    if kinds.get("mismatch", 0) or kinds.get("error", 0):
        # The index route disagreed with the build route, or a query failed: the run is a correctness failure
        raise SystemExit(f"concurrent run had {kinds.get('mismatch', 0)} mismatches and {kinds.get('error', 0)} errors")


def throughput(args):
    """Queries per second of single-pair queries from C concurrent clients, index route against build-per-query route
    (W35, 29 Oct): the index's natural workload is many short queries from many clients. One driver process per
    (route, clients): the clients run single-pair queries round robin over the random pair table for duration_s."""
    sys.stdout.reconfigure(line_buffering=True)
    scale_factor = resolve_target(args)
    ensure_update_log(scale_factor)
    pair_table = pair_table_name(args.pairs, "random")
    ensure_pair_table(scale_factor, args.pairs, "random")
    build_concurrent_driver()
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    work_db = WORK_ROOT / f"{sf_name(scale_factor)}_throughput.duckdb"
    for stale in (work_db, Path(str(work_db) + ".wal")):
        if stale.exists():
            stale.unlink()
    shutil.copyfile(db_path(scale_factor), work_db)
    results_dir = DATA_ROOT / "results" / sf_name(scale_factor)
    results_dir.mkdir(parents=True, exist_ok=True)
    stamp = time.time_ns()
    path = results_dir / f"throughput_{sf_name(scale_factor)}_threads{args.threads}_{stamp}.csv"
    writer = ResultWriter(path, ["route", "clients", "queries", "duration_s", "queries_per_s", "median_ms", "p99_ms",
                                 "mean_ms", "errors", "scale_factor", "threads", "pairs", "benchmark_notes",
                                 "repo_commit", "events_file", "peak_rss_mib"])
    commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True, capture_output=True).stdout.strip()
    events_dir = results_dir / f"throughput_events_{stamp}"
    events_dir.mkdir(exist_ok=True)
    for route in args.routes:
        for clients in args.clients:
            events = events_dir / f"{route}_clients{clients}.csv"
            cmd = [str(CONCURRENT_DRIVER_BINARY), "--database", str(work_db), "--extension", str(DUCKPGQ_EXTENSION),
                   "--output", str(events), "--pair-table", pair_table, "--index-name", CSR_INDEX_NAME,
                   "--threads", str(args.threads), "--readers", str(clients), "--mode", "throughput",
                   "--duration-s", str(args.duration_s), "--no-build" if route == "index" else "--no-index"]
            cmd += foreign_key_driver_arguments()
            result = subprocess.run(cmd, cwd=REPO_ROOT, text=True, capture_output=True, timeout=args.timeout)
            if result.returncode != 0:
                sys.stdout.write(result.stdout)
                sys.stderr.write(result.stderr)
                raise SystemExit(f"throughput driver failed with exit code {result.returncode}")
            rows = list(csv.DictReader(events.open()))
            latencies = sorted(float(r["elapsed_s"]) for r in rows if r["kind"].startswith("query_"))
            errors = sum(r["kind"] == "error" for r in rows)
            # The clients stop at the deadline: the span is the deadline, not the last query's end
            span = args.duration_s
            summary = {"route": route, "clients": clients, "queries": len(latencies), "duration_s": f"{span:.1f}",
                       "queries_per_s": f"{len(latencies) / span:.2f}" if latencies else "",
                       "median_ms": f"{1000 * statistics.median(latencies):.3f}" if latencies else "",
                       "p99_ms": f"{1000 * latencies[int(0.99 * (len(latencies) - 1))]:.3f}" if latencies else "",
                       "mean_ms": f"{1000 * statistics.mean(latencies):.3f}" if latencies else "",
                       "errors": errors, "scale_factor": scale_factor, "threads": args.threads, "pairs": args.pairs,
                       "benchmark_notes": args.notes, "repo_commit": commit, "events_file": events.name,
                       "peak_rss_mib": parse_peak_rss_mib(result.stdout)}
            writer.add(summary)
            print(f"   {route:6s} clients={clients:<3} {summary['queries_per_s']:>9s} q/s  median {summary['median_ms']:>8s} ms"
                  f"  p99 {summary['p99_ms']:>8s} ms  ({len(latencies)} queries, {errors} errors, "
                  f"peak {summary['peak_rss_mib'] or '?'} MiB)")
    work_db.unlink()
    print(f"Wrote {path}")


def throughput_table(args):
    """Prints throughput CSVs as one table: routes x clients, each cell the queries per second with the per-query
    median and p99 latency next to it (decided 2 Nov: median and p99, never the mean), and a second row per route
    with the driver process's peak resident set in GiB when the files carry the peak_rss_mib column. The last row
    per (route, clients) over the files given wins, so pass them oldest first."""
    rows = read_result_files_plain(args.files)
    routes = []
    for r in rows:
        if r["route"] not in routes:
            routes.append(r["route"])
    clients = sorted({int(r["clients"]) for r in rows})
    print(f"\n## single-pair throughput, SF{rows[0]['scale_factor']}, {rows[0]['threads']} threads, {rows[0]['duration_s']} s per point")
    print("| route | " + " | ".join(f"{c} clients" for c in clients) + " |")
    print("|---|" + "---|" * len(clients))
    for route in routes:
        cells, peaks = [], []
        for c in clients:
            point = [r for r in rows if r["route"] == route and int(r["clients"]) == c]
            if point and point[-1]["queries_per_s"]:
                cells.append(f"{float(point[-1]['queries_per_s']):.0f} q/s, median {format_ms(float(point[-1]['median_ms']))}"
                             f" / p99 {format_ms(float(point[-1]['p99_ms']))} ms")
                peaks.append(f"{float(point[-1]['peak_rss_mib']) / 1024:.1f} GiB" if point[-1].get("peak_rss_mib") else "")
            else:
                cells.append("")
                peaks.append("")
        print(f"| {route} | " + " | ".join(cells) + " |")
        if any(peaks):
            print(f"| {route} peak RSS | " + " | ".join(peaks) + " |")


def concurrent_run_key(path, rows):
    """(scale_factor, route, readers, fold_ratio, writer_pause_ms) of a concurrent CSV: from the metadata columns when
    the harness appended them, else from the file name (a run the driver ended with an error keeps the driver's bare
    columns)"""
    first = rows[0] if rows else {}
    stem = Path(path).stem
    readers = int(first["readers"]) if first.get("readers") else int(re.search(r"_readers(\d+)_", stem).group(1))
    fold_ratio = float(first["fold_ratio"]) if first.get("fold_ratio") else float(re.search(r"_fold([\d.]+)_", stem).group(1))
    pause = int(first["writer_pause_ms"]) if first.get("writer_pause_ms") else int(re.search(r"_pause(\d+)_", stem).group(1))
    scale_factor = first.get("scale_factor") or Path(path).resolve().parent.name.removeprefix("sf")
    routes = sorted({r["kind"] for r in rows if r["kind"].startswith("query_")})
    return scale_factor, routes, readers, fold_ratio, pause


def concurrent_table(args):
    """Prints concurrent CSVs (one writer, R readers) as one table per scale factor: per route and reader count the
    query median, p99 and max, the writer's commit median and p99, the number of queries, the folds the file saw
    (max folds= in its stats strings) and the process's peak RSS. The rows at the extension's default fold ratio
    (CSR_INDEX_DEFAULT_FOLD_RATIO) are the main workload; files of other ratios (the fold-latency step, the
    correctness check, runs archived before 18 Nov at a tenth) are extra rows labelled with their ratio. The newest file (run time, last field of
    the stem) per (route, readers, fold_ratio) wins; a file running both routes contributes one row per route."""
    chosen = {}
    for path in args.files:
        rows = list(csv.DictReader(open(path)))
        if not rows:
            continue
        scale_factor, routes, readers, fold_ratio, pause = concurrent_run_key(path, rows)
        stamp = int(Path(path).stem.rsplit("_", 1)[1])
        for route in routes:
            key = (scale_factor, pause, route, readers, fold_ratio)
            if key not in chosen or chosen[key][0] < stamp:
                chosen[key] = (stamp, rows)
    # One table per scale factor and writer pause: the unpaced writer is a separate experiment from the 200 ms one
    for scale_factor, pause in sorted({(k[0], k[1]) for k in chosen}, key=lambda v: (float(v[0]), v[1])):
        sample = next(rows for (sf, p, *_), (_, rows) in chosen.items() if sf == scale_factor and p == pause)[0]
        print(f"\n## readers under a writer, SF{scale_factor}: {sample.get('batch_size', '?')} operations per commit, "
              f"{pause} ms pause, {sample.get('threads', '?')} threads, query latency per route "
              f"(median / p99 / max), the writer's commit latency and the folds of the run\n")
        print("| route | readers | queries | median ms | p99 ms | max ms | commit median ms | commit p99 ms | folds | peak GiB |")
        print("|---|---|---|---|---|---|---|---|---|---|")
        order = sorted((k for k in chosen if k[0] == scale_factor and k[1] == pause),
                       key=lambda k: (k[4] != CSR_INDEX_DEFAULT_FOLD_RATIO, k[4], k[2], k[3]))
        for key in order:
            _, _, route, readers, fold_ratio = key
            rows = chosen[key][1]
            queries = [1000 * float(r["elapsed_s"]) for r in rows if r["kind"] == route]
            commits = [1000 * float(r["elapsed_s"]) for r in rows if r["kind"] == "commit"]
            folds = [int(m.group(1)) for r in rows for m in [re.search(r"folds=(\d+)", r["stats"])] if m]
            peak = rows[0].get("peak_rss_mib")
            label = route if fold_ratio == CSR_INDEX_DEFAULT_FOLD_RATIO else f"{route} (fold ratio {fold_ratio:g})"
            cells = [label, str(readers), str(len(queries)),
                     format_ms(statistics.median(queries)) if queries else "", format_ms(p99(queries)) if queries else "",
                     format_ms(max(queries)) if queries else "",
                     format_ms(statistics.median(commits)) if commits else "", format_ms(p99(commits)) if commits else "",
                     str(max(folds) if folds else 0), f"{float(peak) / 1024:.1f}" if peak else ""]
            print("| " + " | ".join(cells) + " |")


def read_result_files_plain(files):
    rows = []
    for path in files:
        rows.extend(csv.DictReader(open(path)))
    return rows


# ---------------------------------------------------------------------------------------------------------------------
# Kuzu: the same update workload (snapshot, pairs, committed batches, query stream) on Kuzu.
# ---------------------------------------------------------------------------------------------------------------------

KUZU_ROOT = DATA_ROOT / KUZU_STORE  # kuzu/, ladybug/ or ladybug-<version>/: the store formats are not interchangeable
KUZU_MAX_DEPTH = 30  # Kuzu's default cap on the upper bound of a recursive pattern; LDBC knows paths are far shorter
KUZU_GRAPHALYTICS_MAX_DEPTH = 1000  # lifted with CALL var_length_extend_max_depth on every connection (see kuzu_connect)


def kuzu_connect(kuzu, db, threads=None):
    """A Kuzu connection with the recursive-pattern depth cap raised to KUZU_MAX_DEPTH when a target needs more
    than Kuzu's default 30 (cit-Patents has shortest paths longer than 30 hops; Kuzu would miss those pairs)"""
    conn = kuzu.Connection(db, num_threads=threads) if threads else kuzu.Connection(db)
    if KUZU_MAX_DEPTH > 30:
        conn.execute(f"CALL var_length_extend_max_depth={KUZU_MAX_DEPTH}")
    return conn


def kuzu_export_dir(scale_factor):
    return KUZU_ROOT / f"{sf_name(scale_factor)}-export"


def kuzu_snapshot_db(scale_factor):
    return KUZU_ROOT / f"{sf_name(scale_factor)}.kuzu"


def ensure_kuzu_update_database(scale_factor, pair_tables, force=False):
    """Exports the snapshot, the pair tables (as keys) and the update log from the DuckDB benchmark database and loads
    them into a Kuzu database once; runs copy that database."""
    kuzu = require_kuzu()
    export_dir = kuzu_export_dir(scale_factor)
    export_dir.mkdir(parents=True, exist_ok=True)
    exports = {
        "person": "SELECT id FROM person ORDER BY id",
        "knows": "SELECT person1id, person2id FROM person_knows_person",
        "ops": f"SELECT seq, op, person1id, person2id FROM {UPDATE_LOG_TABLE} ORDER BY seq",
    }
    for table in pair_tables:
        exports[f"pairs_{table}"] = (f"SELECT row_number() OVER () AS id, a.id AS src, b.id AS dst FROM {table} p "
                                     f"JOIN person a ON a.rowid = p.src JOIN person b ON b.rowid = p.dst")
    sql = ""
    missing = False
    for name, query in exports.items():
        path = export_dir / f"{name}.parquet"
        if force or not path.exists():
            missing = True
            sql += f"COPY ({query}) TO {sql_string(path)} (FORMAT PARQUET);\n"
    if sql:
        print(f"Exporting {sf_name(scale_factor)} tables for Kuzu")
        run_duckdb(BENCH_DUCKDB, db_path(scale_factor), sql, quiet=True)
    db_file = kuzu_snapshot_db(scale_factor)
    if db_file.exists() and not (force or missing):
        return db_file
    for stale in (db_file, Path(str(db_file) + ".wal")):
        if stale.exists():
            stale.unlink()
    print(f"Loading {sf_name(scale_factor)} into Kuzu at {db_file}")
    started = time.perf_counter()
    db = kuzu.Database(str(db_file))
    conn = kuzu.Connection(db)
    conn.execute("CREATE NODE TABLE Person(id INT64 PRIMARY KEY)")
    conn.execute("CREATE REL TABLE Knows(FROM Person TO Person)")
    conn.execute("CREATE NODE TABLE Op(seq INT64 PRIMARY KEY, op STRING, person1id INT64, person2id INT64)")
    conn.execute(f"COPY Person FROM {sql_string(export_dir / 'person.parquet')}")
    conn.execute(f"COPY Knows FROM {sql_string(export_dir / 'knows.parquet')}")
    conn.execute(f"COPY Op FROM {sql_string(export_dir / 'ops.parquet')}")
    for table in pair_tables:
        conn.execute(f"CREATE NODE TABLE {table}(id INT64 PRIMARY KEY, src INT64, dst INT64)")
        conn.execute(f"COPY {table} FROM {sql_string(export_dir / f'pairs_{table}.parquet')}")
    edges = kuzu_row_get(kuzu_query_single_row(conn, "MATCH (:Person)-[e:Knows]->(:Person) RETURN count(e)"), 0)
    conn.close()
    db.close()
    print(f"Loaded Kuzu database with {edges} edges in {time.perf_counter() - started:.1f}s")
    return db_file


def kuzu_update_query(query_pattern, pair_table, source_key=None):
    """Shortest-path lengths for the pairs of `pair_table`; self pairs (length 0) are counted by the caller.

    The single source is a literal: bound through a WITH clause Kuzu ran the recursive join from every vertex
    first (20 s instead of 16 ms at SF1)."""
    if query_pattern == "sssp":
        return (f"MATCH (a:Person {{id: {source_key}}})-[e:Knows* SHORTEST 1..{KUZU_MAX_DEPTH}]->(b:Person) "
                f"WITH b.id AS d, length(e) AS l MATCH (p:{pair_table} {{dst: d}}) RETURN count(*), sum(l)")
    return (f"MATCH (p:{pair_table}), (a:Person {{id: p.src}}), (b:Person {{id: p.dst}}) "
            f"MATCH (a)-[e:Knows* SHORTEST 1..{KUZU_MAX_DEPTH}]->(b) RETURN count(*), sum(length(e))")


def run_update_kuzu(args):
    kuzu = require_kuzu()
    ensure_update_log(args.scale_factor)
    pair_shape = generated_pair_shape(args.query_pattern, "random")
    pair_table = pair_table_name(args.pairs, pair_shape)
    ensure_pair_table(args.scale_factor, args.pairs, pair_shape)
    batch_rows = update_batch_edge_counts(args.scale_factor, args.batch_size, args.batches)
    # Both pair shapes are loaded so one Kuzu snapshot serves both query patterns
    all_pair_tables = [pair_table_name(args.pairs, "random"), pair_table_name(args.pairs, "same_src")]
    for table in all_pair_tables:
        ensure_pair_table(args.scale_factor, args.pairs, "random" if table.endswith(f"_{args.pairs}") and "same" not in table else "same_src")
    snapshot = ensure_kuzu_update_database(args.scale_factor, all_pair_tables, args.force_load)
    probe = run_duckdb(BENCH_DUCKDB, db_path(args.scale_factor),
                       f"SELECT count(*) FILTER (WHERE src = dst), (SELECT a.id FROM {pair_table} q JOIN person a ON a.rowid = q.src LIMIT 1) FROM {pair_table};",
                       quiet=True)[0].strip().splitlines()[-1].split(",")
    self_pairs = int(probe[0])
    source_key = probe[1]
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    work_db = WORK_ROOT / f"{sf_name(args.scale_factor)}_update_{KUZU_STORE}.kuzu"
    for stale in (work_db, Path(str(work_db) + ".wal")):
        if stale.exists():
            stale.unlink()
    shutil.copyfile(snapshot, work_db)
    db = kuzu.Database(str(work_db))
    conn = kuzu.Connection(db, num_threads=args.threads)
    if hasattr(conn, "set_max_threads_for_exec"):
        conn.set_max_threads_for_exec(args.threads)
    query = kuzu_update_query(args.query_pattern, pair_table, source_key)
    # point_to_point: one query per pair with literal ids. Binding both ends through the pair table makes Kuzu run
    # the recursive join over far more than the pairs (64 pairs: 15 s batched, 0.15 s as 64 queries at SF1).
    pair_list = []
    if args.query_pattern == "point_to_point":
        pair_list = [(int(r[0]), int(r[1])) for r in conn.execute(f"MATCH (p:{pair_table}) RETURN p.src, p.dst ORDER BY p.id").get_all()]
    rows = []
    started = time.perf_counter()
    for step in range(0, args.batches + 1):
        for _ in range(args.queries_per_batch):
            t0 = time.perf_counter()
            if pair_list:
                reachable, total = 0, 0
                for src, dst in pair_list:
                    if src == dst:
                        continue  # counted through self_pairs below
                    result = conn.execute(f"MATCH (a:Person {{id: {src}}})-[e:Knows* SHORTEST 1..{KUZU_MAX_DEPTH}]->"
                                          f"(b:Person {{id: {dst}}}) RETURN length(e)")
                    if result.has_next():
                        reachable += 1
                        total += int(result.get_next()[0])
            else:
                result = conn.execute(query)
                reachable, total = (result.get_next() if result.has_next() else (0, None))
            elapsed = time.perf_counter() - t0
            rows.append({
                "config": KUZU_FLAVOR, "step": step, "query_s": f"{elapsed:.6f}", "update_s": "",
                "batch_inserts": batch_rows[step - 1]["ins"] if step else "", "batch_deletes": batch_rows[step - 1]["del"] if step else "",
                "edges": batch_rows[step - 1]["edges"] if step else "", "pair_count": args.pairs,
                "reachable_count": int(reachable or 0) + self_pairs, "total_len": int(total or 0),
            })
        if step == args.batches:
            break
        lo, hi = step * args.batch_size, (step + 1) * args.batch_size
        t0 = time.perf_counter()
        # Two transactions: a MATCH ... DELETE in the same transaction as the CREATE did not see a relationship
        # created by that transaction (Kuzu 0.11.3, one edge inserted and deleted in the same LDBC batch)
        conn.execute("BEGIN TRANSACTION")
        conn.execute(f"MATCH (o:Op) WHERE o.seq > {lo} AND o.seq <= {hi} AND o.op = 'insert' "
                     f"MATCH (a:Person {{id: o.person1id}}), (b:Person {{id: o.person2id}}) CREATE (a)-[:Knows]->(b)")
        conn.execute("COMMIT")
        conn.execute("BEGIN TRANSACTION")
        conn.execute(f"MATCH (o:Op) WHERE o.seq > {lo} AND o.seq <= {hi} AND o.op = 'delete' "
                     f"MATCH (a:Person {{id: o.person1id}})-[e:Knows]->(b:Person {{id: o.person2id}}) DELETE e")
        conn.execute("COMMIT")
        update_s = time.perf_counter() - t0
        rows.append({"__update__": step + 1, "update_s": update_s})
    wall = time.perf_counter() - started
    edges = kuzu_row_get(kuzu_query_single_row(conn, "MATCH (:Person)-[e:Knows]->(:Person) RETURN count(e)"), 0)
    conn.close()
    db.close()
    work_db.unlink()
    # attach update times to the query rows of the following step
    updates = {r["__update__"]: r["update_s"] for r in rows if "__update__" in r}
    rows = [r for r in rows if "__update__" not in r]
    for r in rows:
        if r["step"] in updates:
            r["update_s"] = f"{updates[r['step']]:.6f}"
    if str(edges) != str(batch_rows[-1]["edges"]):
        print(f"WARNING: Kuzu has {edges} edges after the run, {batch_rows[-1]['edges']} expected")
    metadata = {"scale_factor": args.scale_factor, "threads": args.threads, "query_pattern": args.query_pattern,
                "batch_size": args.batch_size, "batches": args.batches, "queries_per_batch": args.queries_per_batch,
                "kuzu_version": getattr(kuzu, "__version__", ""), "benchmark_notes": args.notes,
                "repo_commit": subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True,
                                              capture_output=True).stdout.strip()}
    for r in rows:
        r.update(metadata)
    results_dir = DATA_ROOT / "results" / sf_name(args.scale_factor)
    results_dir.mkdir(parents=True, exist_ok=True)
    # update_kuzu_* or update_ladybug_*: the flavors' files must not pass for one another's
    path = results_dir / (f"update_{KUZU_FLAVOR}_{args.query_pattern}_pairs{args.pairs}_threads{args.threads}"
                          f"_batch{args.batch_size}x{args.batches}_{time.time_ns()}.csv")
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    queries = [float(r["query_s"]) for r in rows]
    upd = [float(r["update_s"]) for r in rows if r["update_s"]]
    print(f"== kuzu: query mean {statistics.mean(queries):.4f}s (min {min(queries):.4f}, max {max(queries):.4f}), "
          f"update mean {statistics.mean(upd):.4f}s, wall {wall:.1f}s, final reachable {rows[-1]['reachable_count']} "
          f"total {rows[-1]['total_len']}")
    print(f"Wrote {path}")


# ---------------------------------------------------------------------------------------------------------------------
# Memgraph and FalkorDB: the same update workload over Bolt / the FalkorDB client. Both servers run in Docker
# (memgraph/memgraph on 7687 with GRAPHDB_EXPORT_ROOT mounted at /import, falkordb/falkordb on 6379).
# ---------------------------------------------------------------------------------------------------------------------

GRAPHDB_EXPORT_ROOT = DATA_ROOT / "graphdb-export"
GRAPHDB_MAX_DEPTH = 30
# The upper bound of the Cypher systems' variable-length patterns: "..30" on LDBC (unchanged since the first runs;
# knows paths are far shorter), unbounded on the Graphalytics graphs (cit-Patents has a long tail of BFS levels)
GRAPHDB_DEPTH_SUFFIX = f"..{GRAPHDB_MAX_DEPTH}"


def configure_depth_bound(target):
    """Sets the module-level depth bounds for one benchmark target before the systems are built"""
    global GRAPHDB_DEPTH_SUFFIX, KUZU_MAX_DEPTH
    if is_graphalytics_target(target):
        GRAPHDB_DEPTH_SUFFIX = ""
        KUZU_MAX_DEPTH = KUZU_GRAPHALYTICS_MAX_DEPTH
    else:
        GRAPHDB_DEPTH_SUFFIX = f"..{GRAPHDB_MAX_DEPTH}"
        KUZU_MAX_DEPTH = 30


def ensure_graphdb_export(scale_factor, pair_tables):
    """CSV exports of the snapshot, the pair tables (as keys) and the update log for the graph database loaders."""
    export_dir = GRAPHDB_EXPORT_ROOT / sf_name(scale_factor)
    export_dir.mkdir(parents=True, exist_ok=True)
    exports = {
        "person": "SELECT id FROM person ORDER BY id",
        "knows": "SELECT person1id, person2id FROM person_knows_person",
        "ops": f"SELECT seq, op, person1id, person2id FROM {UPDATE_LOG_TABLE} ORDER BY seq",
    }
    for table in pair_tables:
        exports[f"pairs_{table}"] = (f"SELECT row_number() OVER () AS id, a.id AS src, b.id AS dst FROM {table} p "
                                     f"JOIN person a ON a.rowid = p.src JOIN person b ON b.rowid = p.dst")
    sql = ""
    for name, query in exports.items():
        path = export_dir / f"{name}.csv"
        if not path.exists():
            sql += f"COPY ({query}) TO {sql_string(path)} (FORMAT CSV, HEADER);\n"
    if sql:
        print(f"Exporting {sf_name(scale_factor)} tables for the graph databases")
        run_duckdb(BENCH_DUCKDB, db_path(scale_factor), sql, quiet=True)
    return export_dir


def read_update_batches(export_dir, batch_size, batches):
    """Per batch: the inserts and deletes as lists of (person1id, person2id)."""
    result = []
    with (export_dir / "ops.csv").open() as handle:
        reader = csv.DictReader(handle)
        current_ins, current_del = [], []
        for row in reader:
            seq = int(row["seq"])
            if seq > batch_size * batches:
                break
            (current_ins if row["op"] == "insert" else current_del).append((int(row["person1id"]), int(row["person2id"])))
            if seq % batch_size == 0:
                result.append((current_ins, current_del))
                current_ins, current_del = [], []
    if len(result) != batches:
        raise RuntimeError(f"The update log has only {len(result)} batches of {batch_size} operations, {batches} requested")
    return result


def read_pairs(export_dir, pair_table):
    with (export_dir / f"pairs_{pair_table}.csv").open() as handle:
        return [(int(r["src"]), int(r["dst"])) for r in csv.DictReader(handle)]


class GraphDBSystem:
    """What a graph database needs to provide for the update workload."""

    name = ""

    def load(self, export_dir, scale_factor):
        raise NotImplementedError

    def sssp(self, source, destinations):
        """(reachable_count, total_len) for paths of length >= 1"""
        raise NotImplementedError

    def point_to_point(self, pairs):
        raise NotImplementedError

    def apply_batch(self, inserts, deletes):
        raise NotImplementedError

    def edge_count(self):
        raise NotImplementedError

    def multi_source(self, sources):
        """(reachable_count, total_len) from every source to every reachable vertex, lengths >= 1"""
        raise NotImplementedError

    # LDBC SNB queries over the undirected knows graph, hop-count variants (see ensure_ldbc_attributes); each
    # returns (reachable_count, total_len) over the (source, destination) pairs the query defines
    def load_ldbc(self, export_dir, scale_factor):
        """Person.cityId, Company nodes and WORK_AT edges on top of load()"""
        raise NotImplementedError

    def ic13(self, person1, person2):
        raise NotImplementedError

    def bi19(self, city1, city2):
        """every person in city1 x every person in city2"""
        raise NotImplementedError

    def bi20(self, company, person2):
        """every employee of company x person2"""
        raise NotImplementedError

    stop_requested = False
    #: the system can run a split of a pair or source list over several connections (client-side concurrency)
    partitionable = False
    #: extra connections of a partitioned run in flight, so a timeout cancellation reaches them
    workers = ()
    #: name used in the result rows (gets an @N suffix for client-side concurrency)
    label = None

    def worker(self, share):
        """A second connection to the same loaded graph for one of `share` concurrent client threads"""
        raise NotImplementedError

    def cancel_query(self):
        """Best effort: stop the query running on this system's connection (called from another thread)"""

    def cancel(self):
        """Stops this connection's query and those of the workers of a partitioned run; per-pair loops also check
        stop_requested so they stop issuing queries"""
        self.stop_requested = True
        self.cancel_query()
        for worker in self.workers:
            worker.stop_requested = True
            worker.cancel_query()

    # Split forms of the LDBC queries for client-side concurrency: the sources of the query, then the query from a
    # subset of them (the sum over the subsets equals the whole query)
    def bi19_sources(self, city1):
        raise NotImplementedError

    def bi19_from(self, sources, city2):
        raise NotImplementedError

    def bi20_sources(self, company):
        raise NotImplementedError

    def bi20_from(self, sources, person2):
        raise NotImplementedError

    def close(self):
        pass


def run_partitioned(system, items, call, client_threads):
    """call(connection, part) over `items` split round-robin into client_threads parts, each on its own connection
    of `system`, concurrently; returns the summed (count, total). One part (or a system without worker connections)
    runs on the system's own connection."""
    if client_threads <= 1 or len(items) < 2 or not system.partitionable:
        return call(system, items)
    parts = [items[i::client_threads] for i in range(client_threads)]
    parts = [part for part in parts if part]
    workers = [system.worker(len(parts)) for _ in parts]
    system.workers = workers
    results = [None] * len(parts)
    errors = []
    import threading

    def go(idx):
        try:
            results[idx] = call(workers[idx], parts[idx])
        except Exception as ex:  # noqa: BLE001
            errors.append(ex)

    threads = [threading.Thread(target=go, args=(idx,), daemon=True) for idx in range(len(parts))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    system.workers = ()
    for worker in workers:
        try:
            worker.close()
        except Exception:  # noqa: BLE001
            pass
    if errors:
        raise errors[0]
    return sum(r[0] for r in results), sum(r[1] for r in results)


STUCK_QUERY_WAIT_S = 300
CLOSE_WAIT_S = 30


def close_bolt(name, session, driver, stuck_thread=None):
    """Closes a Bolt session and its driver once the system's measurements are complete, without ever holding up the
    run. A query that was cancelled after a timeout may still hold the session on its worker thread
    (run_with_timeout: stuck_thread), and a session whose query was cancelled may never get the server's answer to
    its reset. Seen on 3 Dec with Memgraph after its first timed-out sources x all query: BufferError from
    session.close() under the running thread (wiki-Talk), a close that spun without returning (wiki-Talk, second
    attempt), and, with the thread ended, a close blocked on the socket for half an hour (datagen-7_7-zf); each time
    the remaining systems of the step were lost. So: the close waits for a stuck thread, up to STUCK_QUERY_WAIT_S,
    and leaves the connection alone when it still runs; every close runs on a thread of its own and is given
    CLOSE_WAIT_S; a close that fails or does not return is reported, and the connection goes with the process."""
    import threading
    if stuck_thread is not None and stuck_thread.is_alive():
        print(f"   {name}: a cancelled query still holds the connection; waiting up to {STUCK_QUERY_WAIT_S} s for it")
        stuck_thread.join(STUCK_QUERY_WAIT_S)
        if stuck_thread.is_alive():
            print(f"   {name}: the cancelled query has not ended; its connection is left open until the process exits")
            return
    for what, closing in (("session", session), ("driver", driver)):
        if closing is None:
            continue
        failure = {}

        def close(closing=closing, failure=failure):
            try:
                closing.close()
            except Exception as ex:  # noqa: BLE001
                failure["error"] = f"{type(ex).__name__}: {str(ex)[:120]}"

        closer = threading.Thread(target=close, daemon=True)
        closer.start()
        closer.join(CLOSE_WAIT_S)
        if closer.is_alive():
            print(f"   {name}: closing the {what} did not return within {CLOSE_WAIT_S} s; the connection is left to "
                  f"the end of the process")
            return
        if failure:
            print(f"   {name}: closing the {what} failed after the measurements ({failure['error']})")


def export_counts(export_dir):
    """Vertices and edges of a graph's export for the baselines: the data rows of person.csv and knows.csv"""
    def rows(name):
        with (export_dir / name).open("rb") as handle:
            return sum(1 for _ in handle) - 1
    return rows("person.csv"), rows("knows.csv")


class MemgraphSystem(GraphDBSystem):
    name = "memgraph"
    partitionable = True  # one thread per query; concurrency across Bolt sessions

    def __init__(self, uri):
        neo4j = __import__("neo4j")
        self.uri = uri
        self.driver = neo4j.GraphDatabase.driver(uri, auth=None)
        self.session = self.driver.session()

    def worker(self, share):
        return MemgraphSystem(self.uri)

    def bi19_sources(self, city1):
        return [int(r["id"]) for r in self.run("MATCH (a:Person {cityId: $c1}) RETURN a.id AS id", c1=city1)]

    def bi19_from(self, sources, city2):
        rows = self.run(f"MATCH (a:Person) WHERE a.id IN $srcs WITH a MATCH p = (a)-[:KNOWS *BFS {GRAPHDB_DEPTH_SUFFIX}]-(b:Person) "
                        f"WHERE b.cityId = $c2 RETURN count(p) AS c, sum(size(p)) AS s", srcs=sources, c2=city2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def bi20_sources(self, company):
        return [int(r["id"]) for r in self.run("MATCH (a:Person)-[:WORK_AT]->(:Company {id: $co}) RETURN DISTINCT a.id AS id", co=company)]

    def bi20_from(self, sources, person2):
        # Same shape as the single-query form (WITH barriers); the UNWIND form took 26.8 s at SF10 over 32 connections
        # where this one takes 540 ms on one
        rows = self.run(f"MATCH (a:Person) WHERE a.id IN $srcs WITH a MATCH (b:Person {{id: $p2}}) WHERE a <> b WITH a, b "
                        f"MATCH p = (a)-[:KNOWS *BFS {GRAPHDB_DEPTH_SUFFIX}]-(b) RETURN count(p) AS c, sum(size(p)) AS s",
                        srcs=sources, p2=person2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def run(self, query, **params):
        return self.session.run(query, **params).data()

    def load(self, export_dir, scale_factor):
        # The export directory is mounted at /import in the container
        mount = f"/import/{sf_name(scale_factor)}"
        self.run("STORAGE MODE IN_MEMORY_ANALYTICAL")
        self.run("MATCH (n) DETACH DELETE n")
        self.run("CREATE INDEX ON :Person(id)")
        self.run(f'LOAD CSV FROM "{mount}/person.csv" WITH HEADER AS row CREATE (:Person {{id: ToInteger(row.id)}})')
        self.run(f'LOAD CSV FROM "{mount}/knows.csv" WITH HEADER AS row '
                 f"MATCH (a:Person {{id: ToInteger(row.person1id)}}), (b:Person {{id: ToInteger(row.person2id)}}) "
                 f"CREATE (a)-[:KNOWS]->(b)")
        self.run("STORAGE MODE IN_MEMORY_TRANSACTIONAL")

    def sssp(self, source, destinations):
        rows = self.run(f"MATCH (a:Person {{id: $src}}) MATCH p = (a)-[:KNOWS *BFS {GRAPHDB_DEPTH_SUFFIX}]->(b:Person) "
                        f"WHERE b.id IN $dsts RETURN count(p) AS c, sum(size(p)) AS s", src=source, dsts=destinations)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def point_to_point(self, pairs):
        rows = self.run(f"UNWIND $pairs AS pr MATCH (a:Person {{id: pr[0]}}), (b:Person {{id: pr[1]}}) "
                        f"MATCH p = (a)-[:KNOWS *BFS {GRAPHDB_DEPTH_SUFFIX}]->(b) RETURN count(p) AS c, sum(size(p)) AS s",
                        pairs=[list(pair) for pair in pairs if pair[0] != pair[1]])
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def apply_batch(self, inserts, deletes):
        with self.session.begin_transaction() as tx:
            if inserts:
                tx.run("UNWIND $ops AS o MATCH (a:Person {id: o[0]}), (b:Person {id: o[1]}) CREATE (a)-[:KNOWS]->(b)",
                       ops=[list(op) for op in inserts]).consume()
            if deletes:
                tx.run("UNWIND $ops AS o MATCH (a:Person {id: o[0]})-[e:KNOWS]->(b:Person {id: o[1]}) DELETE e",
                       ops=[list(op) for op in deletes]).consume()
            tx.commit()

    def edge_count(self):
        return int(self.run("MATCH ()-[e:KNOWS]->() RETURN count(e) AS c")[0]["c"])

    def load_ldbc(self, export_dir, scale_factor):
        mount = f"/import/{sf_name(scale_factor)}"
        self.run("STORAGE MODE IN_MEMORY_ANALYTICAL")
        self.run("CREATE INDEX ON :Person(cityId)")
        self.run("CREATE INDEX ON :Company(id)")
        self.run(f'LOAD CSV FROM "{mount}/person_city.csv" WITH HEADER AS row '
                 f"MATCH (p:Person {{id: ToInteger(row.personid)}}) SET p.cityId = ToInteger(row.cityid)")
        self.run(f'LOAD CSV FROM "{mount}/company.csv" WITH HEADER AS row CREATE (:Company {{id: ToInteger(row.id)}})')
        self.run(f'LOAD CSV FROM "{mount}/work_at.csv" WITH HEADER AS row '
                 f"MATCH (p:Person {{id: ToInteger(row.personid)}}), (c:Company {{id: ToInteger(row.companyid)}}) "
                 f"CREATE (p)-[:WORK_AT]->(c)")
        self.run("STORAGE MODE IN_MEMORY_TRANSACTIONAL")

    def ic13(self, person1, person2):
        rows = self.run(f"MATCH (a:Person {{id: $p1}}), (b:Person {{id: $p2}}) MATCH p = (a)-[:KNOWS *BFS {GRAPHDB_DEPTH_SUFFIX}]-(b) "
                        f"RETURN count(p) AS c, sum(size(p)) AS s", p1=person1, p2=person2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def bi19(self, city1, city2):
        # Sources listed explicitly: with `(a:Person {cityId: $c1})` Memgraph takes 41.6 s at SF10 for the same
        # answer that the `a.id IN $srcs` form gives in 134 ms (planner choice), so the single-query form lists them too
        return self.bi19_from(self.bi19_sources(city1), city2)

    def bi20(self, company, person2):
        rows = self.run(f"MATCH (a:Person)-[:WORK_AT]->(:Company {{id: $co}}) WITH DISTINCT a "
                        f"MATCH (b:Person {{id: $p2}}) WHERE a <> b WITH a, b "
                        f"MATCH p = (a)-[:KNOWS *BFS {GRAPHDB_DEPTH_SUFFIX}]-(b) RETURN count(p) AS c, sum(size(p)) AS s",
                        co=company, p2=person2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def multi_source(self, sources):
        # Without the WITH barrier Memgraph scans every b and filters a after the BFS (35 s instead of 10 ms at SF1)
        rows = self.run(f"MATCH (a:Person) WHERE a.id IN $srcs WITH a MATCH p = (a)-[:KNOWS *BFS {GRAPHDB_DEPTH_SUFFIX}]->(b:Person) "
                        f"RETURN count(p) AS c, sum(size(p)) AS s", srcs=sources)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def cancel_query(self):
        with self.driver.session() as other:
            for row in other.run("SHOW TRANSACTIONS").data():
                if "KNOWS" in (row.get("query") or ""):
                    other.run(f'TERMINATE TRANSACTIONS "{row["transaction_id"]}"').consume()

    def close(self):
        close_bolt(self.name, self.session, self.driver, getattr(self, "stuck_thread", None))


class FalkorDBSystem(GraphDBSystem):
    name = "falkordb"
    partitionable = True  # one thread per GRAPH.QUERY; the server's pool runs concurrent queries

    def __init__(self, host, port, graph_name):
        falkordb = __import__("falkordb")
        self.host, self.port = host, port
        self.db = falkordb.FalkorDB(host=host, port=port)
        self.graph_name = graph_name
        self.graph = self.db.select_graph(graph_name)

    def worker(self, share):
        other = FalkorDBSystem(self.host, self.port, self.graph_name)
        other.timeout_ms = self.timeout_ms
        return other

    def bi19_sources(self, city1):
        return [int(r[0]) for r in self.query("MATCH (a:Person {cityId: $c1}) RETURN a.id", {"c1": city1})]

    def bi19_from(self, sources, city2):
        rows = self.query(f"UNWIND $srcs AS sid MATCH (a:Person {{id: sid}}), (b:Person {{cityId: $c2}}) WHERE a <> b "
                          f"WITH shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) AS p RETURN count(p), sum(length(p))",
                          {"srcs": sources, "c2": city2})
        return int(rows[0][0]), int(rows[0][1] or 0)

    def bi20_sources(self, company):
        return [int(r[0]) for r in self.query("MATCH (a:Person)-[:WORK_AT]->(:Company {id: $co}) RETURN DISTINCT a.id", {"co": company})]

    def bi20_from(self, sources, person2):
        rows = self.query(f"UNWIND $srcs AS sid MATCH (a:Person {{id: sid}}), (b:Person {{id: $p2}}) WHERE a <> b "
                          f"WITH shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) AS p RETURN count(p), sum(length(p))",
                          {"srcs": sources, "p2": person2})
        return int(rows[0][0]), int(rows[0][1] or 0)

    def query(self, text, params=None):
        # The client applies a default timeout that a 1024-destination query exceeds; the server has none. The
        # sweep sets the timeout here, so FalkorDB stops a query server-side when it is exceeded.
        return self.graph.query(text, params or {}, timeout=self.timeout_ms).result_set

    #: fixed-costs sets this: the load is what it measures. Every other step keeps a graph the server already holds
    #: when its vertices and edges are those of the export and nothing else (3 Dec: the load runs at about 21,000
    #: edges per second, 43 minutes at SF300 and 75 for dota-league, and every step of a graph repeated it). A graph
    #: that load_ldbc extended (companies, work-at edges, city ids) has other counts and is loaded again.
    fresh_load = False

    def loaded_counts(self):
        try:
            vertices = int(self.query("MATCH (n) RETURN count(n)")[0][0])
            edges = int(self.query("MATCH ()-[r]->() RETURN count(r)")[0][0])
            return vertices, edges
        except Exception:  # noqa: BLE001
            return None

    def load(self, export_dir, scale_factor):
        if not self.fresh_load:
            expected = export_counts(export_dir)
            if self.loaded_counts() == expected:
                print(f"   falkordb: the server holds {self.graph_name} with {expected[0]} vertices and {expected[1]} "
                      f"edges; not loaded again")
                return
        try:
            self.graph.delete()
        except Exception:
            pass
        self.graph = self.db.select_graph(self.graph_name)
        self.query("CREATE INDEX FOR (p:Person) ON (p.id)")
        with (export_dir / "person.csv").open() as handle:
            ids = [int(r["id"]) for r in csv.DictReader(handle)]
        for i in range(0, len(ids), 50000):
            self.query("UNWIND $rows AS r CREATE (:Person {id: r})", {"rows": ids[i:i + 50000]})
        with (export_dir / "knows.csv").open() as handle:
            edges = [[int(r["person1id"]), int(r["person2id"])] for r in csv.DictReader(handle)]
        for i in range(0, len(edges), 20000):
            self.query("UNWIND $rows AS r MATCH (a:Person {id: r[0]}), (b:Person {id: r[1]}) CREATE (a)-[:KNOWS]->(b)",
                       {"rows": edges[i:i + 20000]})

    def sssp(self, source, destinations):
        # FalkorDB only allows shortestPath in WITH or RETURN; count(p) counts the non-NULL paths
        rows = self.query(f"MATCH (a:Person {{id: $src}}), (b:Person) WHERE b.id IN $dsts "
                          f"WITH shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) AS p RETURN count(p), sum(length(p))",
                          {"src": source, "dsts": destinations})
        return int(rows[0][0]), int(rows[0][1] or 0)

    def point_to_point(self, pairs):
        rows = self.query(f"UNWIND $pairs AS pr MATCH (a:Person {{id: pr[0]}}), (b:Person {{id: pr[1]}}) "
                          f"WITH shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) AS p RETURN count(p), sum(length(p))",
                          {"pairs": [list(pair) for pair in pairs if pair[0] != pair[1]]})
        return int(rows[0][0]), int(rows[0][1] or 0)

    def apply_batch(self, inserts, deletes):
        # One query is one transaction in FalkorDB; inserts first, then deletes (a delete may hit an insert of
        # the same batch)
        if inserts:
            self.query("UNWIND $ops AS o MATCH (a:Person {id: o[0]}), (b:Person {id: o[1]}) CREATE (a)-[:KNOWS]->(b)",
                       {"ops": [list(op) for op in inserts]})
        if deletes:
            self.query("UNWIND $ops AS o MATCH (a:Person {id: o[0]})-[e:KNOWS]->(b:Person {id: o[1]}) DELETE e",
                       {"ops": [list(op) for op in deletes]})

    def edge_count(self):
        return int(self.query("MATCH ()-[e:KNOWS]->() RETURN count(e)")[0][0])

    def load_ldbc(self, export_dir, scale_factor):
        # FalkorDB has no undirected shortestPath ("does not currently support undirected shortestPath
        # traversals"), so the LDBC graph gets the reverse of every knows edge and the queries use directed patterns
        with (export_dir / "knows.csv").open() as handle:
            edges = [[int(r["person2id"]), int(r["person1id"])] for r in csv.DictReader(handle)]
        for i in range(0, len(edges), 20000):
            self.query("UNWIND $rows AS r MATCH (a:Person {id: r[0]}), (b:Person {id: r[1]}) CREATE (a)-[:KNOWS]->(b)",
                       {"rows": edges[i:i + 20000]})
        self.query("CREATE INDEX FOR (p:Person) ON (p.cityId)")
        self.query("CREATE INDEX FOR (c:Company) ON (c.id)")
        with (export_dir / "person_city.csv").open() as handle:
            rows = [[int(r["personid"]), int(r["cityid"])] for r in csv.DictReader(handle)]
        for i in range(0, len(rows), 20000):
            self.query("UNWIND $rows AS r MATCH (p:Person {id: r[0]}) SET p.cityId = r[1]", {"rows": rows[i:i + 20000]})
        with (export_dir / "company.csv").open() as handle:
            ids = [int(r["id"]) for r in csv.DictReader(handle)]
        self.query("UNWIND $rows AS r CREATE (:Company {id: r})", {"rows": ids})
        with (export_dir / "work_at.csv").open() as handle:
            rows = [[int(r["personid"]), int(r["companyid"])] for r in csv.DictReader(handle)]
        for i in range(0, len(rows), 20000):
            self.query("UNWIND $rows AS r MATCH (p:Person {id: r[0]}), (c:Company {id: r[1]}) CREATE (p)-[:WORK_AT]->(c)",
                       {"rows": rows[i:i + 20000]})

    def ic13(self, person1, person2):
        rows = self.query(f"MATCH (a:Person {{id: $p1}}), (b:Person {{id: $p2}}) "
                          f"WITH shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) AS p RETURN count(p), sum(length(p))",
                          {"p1": person1, "p2": person2})
        return int(rows[0][0]), int(rows[0][1] or 0)

    def bi19(self, city1, city2):
        rows = self.query(f"MATCH (a:Person {{cityId: $c1}}), (b:Person {{cityId: $c2}}) WHERE a <> b "
                          f"WITH shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) AS p RETURN count(p), sum(length(p))",
                          {"c1": city1, "c2": city2})
        return int(rows[0][0]), int(rows[0][1] or 0)

    def bi20(self, company, person2):
        rows = self.query(f"MATCH (a:Person)-[:WORK_AT]->(:Company {{id: $co}}) WITH DISTINCT a "
                          f"MATCH (b:Person {{id: $p2}}) WHERE a <> b "
                          f"WITH shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) AS p RETURN count(p), sum(length(p))",
                          {"co": company, "p2": person2})
        return int(rows[0][0]), int(rows[0][1] or 0)

    def multi_source(self, sources):
        # No single-source primitive with lengths: one shortestPath per (source, vertex)
        reachable, total = 0, 0
        for source in sources:
            if self.stop_requested:
                raise RuntimeError("timeout: stop requested")
            rows = self.query(f"MATCH (a:Person {{id: $src}}), (b:Person) "
                              f"WITH shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) AS p RETURN count(p), sum(length(p))",
                              {"src": source})
            reachable += int(rows[0][0])
            total += int(rows[0][1] or 0)
        return reachable, total

    def set_timeout(self, timeout_s):
        self.timeout_ms = int(timeout_s * 1000)

    timeout_ms = 3600000


def run_update_graphdb(args, system):
    ensure_update_log(args.scale_factor)
    pair_shape = generated_pair_shape(args.query_pattern, "random")
    pair_table = pair_table_name(args.pairs, pair_shape)
    all_pair_tables = [pair_table_name(args.pairs, "random"), pair_table_name(args.pairs, "same_src")]
    ensure_pair_table(args.scale_factor, args.pairs, "random")
    ensure_pair_table(args.scale_factor, args.pairs, "same_src")
    batch_rows = update_batch_edge_counts(args.scale_factor, args.batch_size, args.batches)
    export_dir = ensure_graphdb_export(args.scale_factor, all_pair_tables)
    pairs = read_pairs(export_dir, pair_table)
    self_pairs = sum(1 for src, dst in pairs if src == dst)
    batches = read_update_batches(export_dir, args.batch_size, args.batches)
    print(f"Loading {sf_name(args.scale_factor)} into {system.name}")
    started = time.perf_counter()
    system.load(export_dir, args.scale_factor)
    load_s = time.perf_counter() - started
    edges = system.edge_count()
    snapshot_edges = int(batch_rows[0]["edges"]) - int(batch_rows[0]["ins"]) + int(batch_rows[0]["del"])
    print(f"Loaded {edges} edges in {load_s:.1f}s (expected {snapshot_edges})")
    if edges != snapshot_edges:
        raise RuntimeError(f"{system.name} loaded {edges} edges, {snapshot_edges} expected")
    source = pairs[0][0]
    destinations = [dst for _, dst in pairs]
    rows = []
    updates = {}
    started = time.perf_counter()
    for step in range(0, args.batches + 1):
        for _ in range(args.queries_per_batch):
            t0 = time.perf_counter()
            if args.query_pattern == "sssp":
                reachable, total = system.sssp(source, destinations)
            else:
                reachable, total = system.point_to_point(pairs)
            elapsed = time.perf_counter() - t0
            rows.append({
                "config": system.name, "step": step, "query_s": f"{elapsed:.6f}", "update_s": "",
                "batch_inserts": batch_rows[step - 1]["ins"] if step else "",
                "batch_deletes": batch_rows[step - 1]["del"] if step else "",
                "edges": batch_rows[step - 1]["edges"] if step else "", "pair_count": args.pairs,
                "reachable_count": reachable + self_pairs, "total_len": total,
            })
        if step == args.batches:
            break
        inserts, deletes = batches[step]
        t0 = time.perf_counter()
        system.apply_batch(inserts, deletes)
        updates[step + 1] = time.perf_counter() - t0
        if args.check_counts:
            actual = system.edge_count()
            if str(actual) != str(batch_rows[step]["edges"]):
                print(f"WARNING step {step + 1}: {system.name} has {actual} edges, {batch_rows[step]['edges']} expected")
    wall = time.perf_counter() - started
    final_edges = system.edge_count()
    system.close()
    for row in rows:
        if row["step"] in updates:
            row["update_s"] = f"{updates[row['step']]:.6f}"
    if str(final_edges) != str(batch_rows[-1]["edges"]):
        print(f"WARNING: {system.name} has {final_edges} edges after the run, {batch_rows[-1]['edges']} expected")
    metadata = {"scale_factor": args.scale_factor, "threads": args.threads, "query_pattern": args.query_pattern,
                "batch_size": args.batch_size, "batches": args.batches, "queries_per_batch": args.queries_per_batch,
                "load_s": f"{load_s:.3f}", "benchmark_notes": args.notes,
                "repo_commit": subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True,
                                              capture_output=True).stdout.strip()}
    for row in rows:
        row.update(metadata)
    results_dir = DATA_ROOT / "results" / sf_name(args.scale_factor)
    results_dir.mkdir(parents=True, exist_ok=True)
    path = results_dir / (f"update_{system.name}_{args.query_pattern}_pairs{args.pairs}_threads{args.threads}"
                          f"_batch{args.batch_size}x{args.batches}_{time.time_ns()}.csv")
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    queries = [float(r["query_s"]) for r in rows]
    upd = list(updates.values())
    print(f"== {system.name}: query mean {statistics.mean(queries):.4f}s (min {min(queries):.4f}, max {max(queries):.4f}), "
          f"update mean {statistics.mean(upd):.4f}s, load {load_s:.1f}s, wall {wall:.1f}s, final reachable "
          f"{rows[-1]['reachable_count']} total {rows[-1]['total_len']}")
    print(f"Wrote {path}")


def run_update_memgraph(args):
    run_update_graphdb(args, MemgraphSystem(args.uri))


def run_update_falkordb(args):
    run_update_graphdb(args, FalkorDBSystem(args.host, args.port, f"pf_{sf_name(args.scale_factor)}"))


class Neo4jSystem(GraphDBSystem):
    """Neo4j 5 Enterprise (evaluation licence) over Bolt; `runtime` is prepended to the read queries
    (parallel is Enterprise-only)."""

    name = "neo4j"

    def __init__(self, uri, database, runtime):
        neo4j = __import__("neo4j")
        self.neo4j = neo4j
        self.driver = neo4j.GraphDatabase.driver(uri, auth=None)
        self.database = database
        self.runtime = runtime
        self.session = None

    def run(self, query, **params):
        return self.session.run(query, **params).data()

    def read(self, query, **params):
        prefix = f"CYPHER runtime={self.runtime} " if self.runtime else ""
        return self.run(prefix + query, **params)

    #: As for FalkorDB: fixed-costs loads afresh; every other step keeps a database that holds the export's vertices
    #: and edges and nothing else (dota-league: 21 minutes per load, for neo4j and again for neo4j_gds, in every step)
    fresh_load = False

    def loaded_counts(self):
        try:
            with self.driver.session(database=self.database) as session:
                vertices = session.run("MATCH (n) RETURN count(n) AS c").single()["c"]
                edges = session.run("MATCH ()-[r]->() RETURN count(r) AS c").single()["c"]
            return int(vertices), int(edges)
        except Exception:  # noqa: BLE001
            return None

    def load(self, export_dir, scale_factor):
        if not self.fresh_load:
            expected = export_counts(export_dir)
            if self.loaded_counts() == expected:
                print(f"   {self.name}: the server holds database {self.database} with {expected[0]} vertices and "
                      f"{expected[1]} edges; not loaded again")
                self.session = self.driver.session(database=self.database)
                return
        with self.driver.session(database="system") as system:
            system.run(f"CREATE OR REPLACE DATABASE {self.database} WAIT").consume()
        self.session = self.driver.session(database=self.database)
        mount = f"file:///{sf_name(scale_factor)}"
        self.run("CREATE INDEX person_id IF NOT EXISTS FOR (p:Person) ON (p.id)")
        self.run("CALL db.awaitIndexes(600)")
        self.run(f"LOAD CSV WITH HEADERS FROM '{mount}/person.csv' AS row "
                 f"CALL (row) {{ CREATE (:Person {{id: toInteger(row.id)}}) }} IN TRANSACTIONS OF 50000 ROWS")
        self.run(f"LOAD CSV WITH HEADERS FROM '{mount}/knows.csv' AS row "
                 f"CALL (row) {{ MATCH (a:Person {{id: toInteger(row.person1id)}}), "
                 f"(b:Person {{id: toInteger(row.person2id)}}) CREATE (a)-[:KNOWS]->(b) }} IN TRANSACTIONS OF 50000 ROWS")

    def sssp(self, source, destinations):
        # UNWIND rather than `b.id IN $dsts`: the IN form plans a MultiNodeIndexSeek that hands the parallel runtime
        # one row, so every shortestPath runs on a single worker (SF10: 10.3 s vs 0.76 s for the same 1024 paths)
        rows = self.read(f"MATCH (a:Person {{id: $src}}) UNWIND $dsts AS d MATCH (b:Person {{id: d}}) "
                         f"MATCH p = shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) "
                         f"RETURN count(p) AS c, sum(length(p)) AS s", src=source, dsts=destinations)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def point_to_point(self, pairs):
        rows = self.read(f"UNWIND $pairs AS pr MATCH (a:Person {{id: pr[0]}}), (b:Person {{id: pr[1]}}) "
                         f"MATCH p = shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) "
                         f"RETURN count(p) AS c, sum(length(p)) AS s",
                         pairs=[list(pair) for pair in pairs if pair[0] != pair[1]])
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def apply_batch(self, inserts, deletes):
        with self.session.begin_transaction() as tx:
            if inserts:
                tx.run("UNWIND $ops AS o MATCH (a:Person {id: o[0]}), (b:Person {id: o[1]}) CREATE (a)-[:KNOWS]->(b)",
                       ops=[list(op) for op in inserts]).consume()
            if deletes:
                tx.run("UNWIND $ops AS o MATCH (a:Person {id: o[0]})-[e:KNOWS]->(b:Person {id: o[1]}) DELETE e",
                       ops=[list(op) for op in deletes]).consume()
            tx.commit()

    def edge_count(self):
        return int(self.run("MATCH ()-[e:KNOWS]->() RETURN count(e) AS c")[0]["c"])

    def load_ldbc(self, export_dir, scale_factor):
        mount = f"file:///{sf_name(scale_factor)}"
        self.run("CREATE INDEX person_city IF NOT EXISTS FOR (p:Person) ON (p.cityId)")
        self.run("CREATE INDEX company_id IF NOT EXISTS FOR (c:Company) ON (c.id)")
        self.run("CALL db.awaitIndexes(600)")
        self.run(f"LOAD CSV WITH HEADERS FROM '{mount}/person_city.csv' AS row "
                 f"CALL (row) {{ MATCH (p:Person {{id: toInteger(row.personid)}}) SET p.cityId = toInteger(row.cityid) }} "
                 f"IN TRANSACTIONS OF 50000 ROWS")
        self.run(f"LOAD CSV WITH HEADERS FROM '{mount}/company.csv' AS row "
                 f"CALL (row) {{ CREATE (:Company {{id: toInteger(row.id)}}) }} IN TRANSACTIONS OF 50000 ROWS")
        self.run(f"LOAD CSV WITH HEADERS FROM '{mount}/work_at.csv' AS row "
                 f"CALL (row) {{ MATCH (p:Person {{id: toInteger(row.personid)}}), (c:Company {{id: toInteger(row.companyid)}}) "
                 f"CREATE (p)-[:WORK_AT]->(c) }} IN TRANSACTIONS OF 50000 ROWS")

    def ic13(self, person1, person2):
        rows = self.read(f"MATCH (a:Person {{id: $p1}}), (b:Person {{id: $p2}}) "
                         f"MATCH p = shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]-(b)) RETURN count(p) AS c, sum(length(p)) AS s",
                         p1=person1, p2=person2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def bi19(self, city1, city2):
        rows = self.read(f"MATCH (a:Person {{cityId: $c1}}) MATCH (b:Person {{cityId: $c2}}) WHERE a <> b "
                         f"MATCH p = shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]-(b)) RETURN count(p) AS c, sum(length(p)) AS s",
                         c1=city1, c2=city2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def bi20(self, company, person2):
        rows = self.read(f"MATCH (a:Person)-[:WORK_AT]->(:Company {{id: $co}}) WITH DISTINCT a "
                         f"MATCH (b:Person {{id: $p2}}) WHERE a <> b "
                         f"MATCH p = shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]-(b)) RETURN count(p) AS c, sum(length(p)) AS s",
                         co=company, p2=person2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def multi_source(self, sources):
        rows = self.read(f"UNWIND $srcs AS sid MATCH (a:Person {{id: sid}}) MATCH (b:Person) WHERE a <> b "
                         f"MATCH p = shortestPath((a)-[:KNOWS*{GRAPHDB_DEPTH_SUFFIX}]->(b)) RETURN count(p) AS c, sum(length(p)) AS s",
                         srcs=sources)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def cancel_query(self):
        with self.driver.session(database=self.database) as other:
            rows = other.run("SHOW TRANSACTIONS YIELD transactionId, currentQuery "
                             "WHERE currentQuery CONTAINS 'KNOWS' RETURN transactionId").data()
            for row in rows:
                other.run(f'TERMINATE TRANSACTIONS "{row["transactionId"]}"').consume()

    def close(self):
        close_bolt(self.name, self.session, self.driver, getattr(self, "stuck_thread", None))


class Neo4jGDSSystem(Neo4jSystem):
    """Neo4j with the Graph Data Science library: the graph is projected once after the load (static snapshot, so
    not usable in the update workload) and the queries call GDS single-source and pairwise procedures. The
    unlicensed library caps concurrency at 4 threads."""

    name = "neo4j_gds"
    GRAPH = "knows"
    CONCURRENCY = 4

    def read(self, query, **params):
        # GDS procedures cannot run under the parallel runtime (transaction.acquireStatementLock unsupported)
        return self.run(query, **params)

    def load(self, export_dir, scale_factor):
        super().load(export_dir, scale_factor)
        started = time.perf_counter()
        self.run(f"CALL gds.graph.drop({sql_string(self.GRAPH)}, false)")
        self.run(f"CALL gds.graph.project({sql_string(self.GRAPH)}, 'Person', 'KNOWS')")
        self.projection_s = time.perf_counter() - started
        print(f"   GDS projection in {self.projection_s:.1f}s")

    def sssp(self, source, destinations):
        rows = self.read(f"MATCH (a:Person {{id: $src}}) "
                         f"CALL gds.allShortestPaths.delta.stream({sql_string(self.GRAPH)}, "
                         f"{{sourceNode: a, concurrency: {self.CONCURRENCY}}}) YIELD targetNode, totalCost "
                         f"WITH gds.util.asNode(targetNode) AS b, totalCost WHERE totalCost > 0 AND b.id IN $dsts "
                         f"RETURN count(*) AS c, sum(totalCost) AS s", src=source, dsts=destinations)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def point_to_point(self, pairs):
        rows = self.read(f"UNWIND $pairs AS pr MATCH (a:Person {{id: pr[0]}}), (b:Person {{id: pr[1]}}) "
                         f"CALL gds.shortestPath.dijkstra.stream({sql_string(self.GRAPH)}, "
                         f"{{sourceNode: a, targetNode: b, concurrency: {self.CONCURRENCY}}}) YIELD totalCost "
                         f"RETURN count(*) AS c, sum(totalCost) AS s",
                         pairs=[list(pair) for pair in pairs if pair[0] != pair[1]])
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def multi_source(self, sources):
        rows = self.read(f"UNWIND $srcs AS sid MATCH (a:Person {{id: sid}}) "
                         f"CALL gds.allShortestPaths.delta.stream({sql_string(self.GRAPH)}, "
                         f"{{sourceNode: a, concurrency: {self.CONCURRENCY}}}) YIELD totalCost "
                         f"WITH totalCost WHERE totalCost > 0 RETURN count(*) AS c, sum(totalCost) AS s", srcs=sources)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    UNDIRECTED = "knows_undirected"

    def load_ldbc(self, export_dir, scale_factor):
        super().load_ldbc(export_dir, scale_factor)
        started = time.perf_counter()
        self.run(f"CALL gds.graph.drop({sql_string(self.UNDIRECTED)}, false)")
        self.run(f"CALL gds.graph.project({sql_string(self.UNDIRECTED)}, 'Person', {{KNOWS: {{orientation: 'UNDIRECTED'}}}})")
        print(f"   GDS undirected projection in {time.perf_counter() - started:.1f}s")

    def ic13(self, person1, person2):
        rows = self.read(f"MATCH (a:Person {{id: $p1}}), (b:Person {{id: $p2}}) "
                         f"CALL gds.shortestPath.dijkstra.stream({sql_string(self.UNDIRECTED)}, "
                         f"{{sourceNode: a, targetNode: b, concurrency: {self.CONCURRENCY}}}) YIELD totalCost "
                         f"RETURN count(*) AS c, sum(totalCost) AS s", p1=person1, p2=person2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def bi19(self, city1, city2):
        # One single-source run per person in city1, destinations filtered by city2
        rows = self.read(f"MATCH (a:Person {{cityId: $c1}}) "
                         f"CALL gds.allShortestPaths.delta.stream({sql_string(self.UNDIRECTED)}, "
                         f"{{sourceNode: a, concurrency: {self.CONCURRENCY}}}) YIELD targetNode, totalCost "
                         f"WITH gds.util.asNode(targetNode) AS b, totalCost WHERE totalCost > 0 AND b.cityId = $c2 "
                         f"RETURN count(*) AS c, sum(totalCost) AS s", c1=city1, c2=city2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def bi20(self, company, person2):
        rows = self.read(f"MATCH (a:Person)-[:WORK_AT]->(:Company {{id: $co}}) WITH DISTINCT a "
                         f"MATCH (b:Person {{id: $p2}}) WHERE a <> b "
                         f"CALL gds.shortestPath.dijkstra.stream({sql_string(self.UNDIRECTED)}, "
                         f"{{sourceNode: a, targetNode: b, concurrency: {self.CONCURRENCY}}}) YIELD totalCost "
                         f"RETURN count(*) AS c, sum(totalCost) AS s", co=company, p2=person2)
        return int(rows[0]["c"]), int(rows[0]["s"] or 0)

    def cancel_query(self):
        with self.driver.session(database=self.database) as other:
            rows = other.run("SHOW TRANSACTIONS YIELD transactionId, currentQuery "
                             "WHERE currentQuery CONTAINS 'gds.' RETURN transactionId").data()
            for row in rows:
                other.run(f'TERMINATE TRANSACTIONS "{row["transactionId"]}"').consume()


def run_update_neo4j(args):
    run_update_graphdb(args, Neo4jSystem(args.uri, args.database, args.runtime))


class KuzuSystem(GraphDBSystem):
    """Kuzu over the snapshot database built by ensure_kuzu_update_database (read-only for the sweep); with
    DUCKPGQ_KUZU_FLAVOR=ladybug the same system on LadybugDB, labelled "ladybug" in the result rows."""

    name = KUZU_FLAVOR
    partitionable = True  # each query is parallel inside Kuzu; several connections run several queries at once

    def __init__(self, threads, db=None):
        self.kuzu = require_kuzu()
        self.threads = threads
        self.db = db
        self.conn = kuzu_connect(self.kuzu, db, threads) if db is not None else None
        self.shared_db = db is not None

    def worker(self, share):
        return KuzuSystem(max(1, self.threads // share), db=self.db)

    def bi19_sources(self, city1):
        return [kuzu_row_get(row, 0) for row in kuzu_all_rows(self.conn, f"MATCH (pc:PersonCity {{cityid: {city1}}}) RETURN pc.personid")]

    def bi19_from(self, sources, city2):
        reachable, total = 0, 0
        for source in sources:
            if self.stop_requested:
                raise RuntimeError("timeout: stop requested")
            c, t = self.one(f"MATCH (a:Person {{id: {source}}})-[e:Knows* SHORTEST 1..{KUZU_MAX_DEPTH}]-(b:Person) "
                            f"WITH b.id AS d, length(e) AS l MATCH (pc:PersonCity {{personid: d}}) WHERE pc.cityid = {city2} "
                            f"RETURN count(*), sum(l)")
            reachable += c
            total += t
        return reachable, total

    def bi20_sources(self, company):
        return [kuzu_row_get(row, 0) for row in kuzu_all_rows(self.conn, f"MATCH (p:Person)-[:WorkAt]->(c:Company {{id: {company}}}) RETURN DISTINCT p.id")]

    def bi20_from(self, sources, person2):
        return self.point_to_point([(source, person2) for source in sources], undirected=True)

    def load(self, export_dir, scale_factor):
        all_pair_tables = [pair_table_name(1024, "random"), pair_table_name(1024, "same_src")]
        ensure_pair_table(scale_factor, 1024, "random")
        ensure_pair_table(scale_factor, 1024, "same_src")
        self.snapshot = ensure_kuzu_update_database(scale_factor, all_pair_tables)
        self.open()

    def open(self):
        self.db = self.kuzu.Database(str(self.snapshot), read_only=True)
        self.conn = kuzu_connect(self.kuzu, self.db, self.threads)

    def load_ldbc(self, export_dir, scale_factor):
        # PersonCity, Company and WorkAt tables are added to the snapshot database once
        self.close()
        db = self.kuzu.Database(str(self.snapshot))
        conn = self.kuzu.Connection(db)
        tables = {kuzu_row_get(row, 0) for row in kuzu_all_rows(conn, "CALL show_tables() RETURN name")}
        if "WorkAt" not in tables:
            print(f"   adding PersonCity, Company and WorkAt to the Kuzu snapshot")
            conn.execute("CREATE NODE TABLE PersonCity(personid INT64 PRIMARY KEY, cityid INT64)")
            conn.execute("CREATE NODE TABLE Company(id INT64 PRIMARY KEY)")
            conn.execute("CREATE REL TABLE WorkAt(FROM Person TO Company)")
            conn.execute(f"COPY PersonCity FROM {sql_string(export_dir / 'person_city.csv')} (HEADER=true)")
            conn.execute(f"COPY Company FROM {sql_string(export_dir / 'company.csv')} (HEADER=true)")
            conn.execute(f"COPY WorkAt FROM {sql_string(export_dir / 'work_at.csv')} (HEADER=true)")
        conn.close()
        db.close()
        self.open()

    def ic13(self, person1, person2):
        if person1 == person2:
            return 0, 0
        return self.one(f"MATCH (a:Person {{id: {person1}}})-[e:Knows* SHORTEST 1..{KUZU_MAX_DEPTH}]-(b:Person {{id: {person2}}}) "
                        f"RETURN count(*), sum(length(e))")

    def bi19(self, city1, city2):
        # One single-source query per person in city1 (literal source, see kuzu_update_query), destinations
        # filtered by city2
        return self.bi19_from(self.bi19_sources(city1), city2)

    def bi20(self, company, person2):
        return self.bi20_from(self.bi20_sources(company), person2)

    def one(self, query):
        result = self.conn.execute(query)
        row = result.get_next() if result.has_next() else (0, None)
        return int(row[0] or 0), int(row[1] or 0)

    def sssp(self, source, destinations):
        dsts = ", ".join(str(d) for d in destinations)
        return self.one(f"MATCH (a:Person {{id: {source}}})-[e:Knows* SHORTEST 1..{KUZU_MAX_DEPTH}]->(b:Person) "
                        f"WHERE list_contains([{dsts}], b.id) RETURN count(*), sum(length(e))")

    def point_to_point(self, pairs, undirected=False):
        reachable, total = 0, 0
        arrow = "-" if undirected else "->"
        for src, dst in pairs:
            if src == dst:
                continue
            if self.stop_requested:
                raise RuntimeError("timeout: stop requested")
            result = self.conn.execute(f"MATCH (a:Person {{id: {src}}})-[e:Knows* SHORTEST 1..{KUZU_MAX_DEPTH}]{arrow}"
                                       f"(b:Person {{id: {dst}}}) RETURN length(e)")
            if result.has_next():
                reachable += 1
                total += int(result.get_next()[0])
        return reachable, total

    def multi_source(self, sources):
        reachable, total = 0, 0
        for source in sources:
            if self.stop_requested:
                raise RuntimeError("timeout: stop requested")
            c, t = self.one(f"MATCH (a:Person {{id: {source}}})-[e:Knows* SHORTEST 1..{KUZU_MAX_DEPTH}]->(b:Person) "
                            f"RETURN count(*), sum(length(e))")
            reachable += c
            total += t
        return reachable, total

    def edge_count(self):
        return self.one("MATCH (:Person)-[e:Knows]->(:Person) RETURN count(e), 0")[0]

    def cancel_query(self):
        if self.conn:
            self.conn.interrupt()

    def close(self):
        if self.conn:
            self.conn.close()
            self.conn = None
        if self.db and not self.shared_db:
            self.db.close()


class UmbraSystem(GraphDBSystem):
    """Umbra with its navigational index (Nav-Index: Reif and Neumann, PVLDB 19(11), 2026), the binary of that
    paper's artifact. One bin/sql process over an in-memory database for the whole sweep, fed statement by statement
    through its stdin; a statement has ended when the process prints its timing line. The edges are loaded as
    (src, dest, cost 1), so a shortest path is a fewest-hops path, and are directed, as for the other systems.
    with_index=False ("umbra"): no stored index, the system's default mode, where its cost model chooses per query
    between Dijkstra and a contraction hierarchy built inside the query. with_index=True ("umbra_navindex"):
    CREATE INDEX ... USING navigational once after the load, as the artifact's system comparison does. A query is one
    statement over a pair table (shortest_path per row), so Umbra parallelises over the pairs itself; the time is
    the client's wall time from sending the statement to its timing line, as for the other baselines. Sources x all
    is one statement per source (shortest_path to every vertex), as the other baselines answer it: there is no
    single-source form, and the paths of one source are all the process holds at a time (about 1 GiB on OSM
    Oberbayern). A watchdog stops the process above UMBRA_MEMORY_LIMIT_GIB; the point is then an error."""

    def __init__(self, with_index, threads):
        self.with_index = with_index
        self.name = "umbra_navindex" if with_index else "umbra"
        self.threads = threads
        self.proc = None
        self.export_dir = None
        self.relations = {}
        self.extra_relations = 0
        self.table_load_s = None
        self.index_build_s = None
        self.memory_exceeded = False

    def start(self):
        binary = UMBRA_ROOT / "bin" / "sql"
        if not binary.exists():
            raise SystemExit(f"Umbra's command line client is missing: {binary}. It is umbra/bin/sql of the Nav-Index "
                             f"reproducibility artifact (https://gitlab.db.in.tum.de/max.reif/nav-index-reproducibility); "
                             f"clone it to ~/navindex/artifact or set DUCKPGQ_UMBRA_ROOT to its umbra directory.")
        # PARALLEL is Umbra's worker count (the artifact sets it the same way)
        self.proc = subprocess.Popen([str(binary), ""], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True, bufsize=1,
                                     env=dict(os.environ, PARALLEL=str(self.threads)))
        import threading
        threading.Thread(target=self.watch_memory, args=(self.proc,), daemon=True).start()

    def watch_memory(self, proc):
        """Stops the process when its resident memory passes the limit (the box has no swap)"""
        while proc.poll() is None:
            try:
                with open(f"/proc/{proc.pid}/status") as handle:
                    resident_kib = next((int(line.split()[1]) for line in handle if line.startswith("VmRSS:")), 0)
            except OSError:
                return
            if resident_kib > UMBRA_MEMORY_LIMIT_GIB * 1024 * 1024:
                self.memory_exceeded = True
                proc.kill()
                return
            time.sleep(0.2)

    def statement(self, sql):
        """Result lines of one statement (header first). An error or the end of the process (a cancelled query)
        raises; after an error the process is stopped, because its output is no longer in step with the statements"""
        proc = self.proc
        stopped = "timeout: the Umbra process was stopped"
        over_limit = f"Umbra was stopped above the memory limit of {UMBRA_MEMORY_LIMIT_GIB:g} GiB"
        if self.memory_exceeded:
            raise RuntimeError(over_limit)
        if proc is None:
            raise RuntimeError(stopped if self.stop_requested else "Umbra is not loaded")
        try:
            proc.stdin.write(sql.strip() + "\n")
            proc.stdin.flush()
        except (BrokenPipeError, ValueError):
            raise RuntimeError(stopped if self.stop_requested else "Umbra exited")
        lines = []
        for line in proc.stdout:
            line = line.strip()
            if line.startswith("ERROR"):
                if proc is self.proc:
                    self.stop_process()
                raise RuntimeError(f"Umbra: {line[:200]}")
            if "execution: (" in line:
                return lines
            if line and not line.startswith(("NOTICE", "WARNING", "INFO")):
                lines.append(line)
        if self.memory_exceeded:
            raise RuntimeError(over_limit)
        raise RuntimeError(stopped if self.stop_requested else f"Umbra exited with {proc.wait()} during: {sql[:120]}")

    def counts(self, sql):
        """(count, total) of a statement that returns one row of two integers"""
        fields = self.statement(sql)[-1].split()
        return int(fields[0]), int(fields[1])

    def copy_csv(self, table, columns, path):
        self.statement(f"create table {table} ({', '.join(f'{column} bigint' for column in columns)});")
        self.statement(f"copy {table} from {sql_string(path)} with (format csv, header);")

    def load(self, export_dir, scale_factor):
        self.export_dir = export_dir
        self.load_tables()

    def load_tables(self):
        """A new process with the edges, the vertices and every exported pair table, then the index"""
        self.memory_exceeded = False
        self.start()
        export_dir = self.export_dir
        started = time.perf_counter()
        self.copy_csv("e0", ["src", "dest"], export_dir / "knows.csv")
        self.statement("create table e as select src, dest, cast(1 as float) as cost from e0;")
        self.statement("drop table e0;")
        self.copy_csv("v", ["id"], export_dir / "person.csv")
        self.table_load_s = time.perf_counter() - started
        # The pair and source tables of the sweep are loaded before the clock of any query starts; a query finds
        # its table by the pair list it is given
        self.relations = {}
        self.extra_relations = 0
        for path in sorted(export_dir.glob("pairs_*.csv")):
            table = f"p_{path.stem[len('pairs_'):]}"
            self.copy_csv(table, ["id", "src", "dst"], path)
            with path.open() as handle:
                pairs = tuple((int(r["src"]), int(r["dst"])) for r in csv.DictReader(handle))
            self.relations[pairs] = table
            self.relations[("sources",) + tuple(sorted({src for src, _ in pairs}))] = table
        if self.with_index:
            started = time.perf_counter()
            self.statement("create index on e using navigational(src, dest, cost);")
            self.index_build_s = time.perf_counter() - started

    def relation(self, key, pairs):
        """The table that holds this pair list: one loaded with the graph, or a new one copied from a temporary file
        (a pair list that is not one of the exported tables)"""
        if key not in self.relations:
            self.extra_relations += 1
            table = f"p_extra_{self.extra_relations}"
            with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as handle:
                handle.write("id,src,dst\n")
                handle.writelines(f"{idx},{src},{dst}\n" for idx, (src, dst) in enumerate(pairs, 1))
            try:
                self.copy_csv(table, ["id", "src", "dst"], handle.name)
            finally:
                os.unlink(handle.name)
            self.relations[key] = table
        return self.relations[key]

    def point_to_point(self, pairs):
        # shortest_path returns the path's vertices, NULL when there is none: hops = array length - 1
        table = self.relation(tuple(pairs), pairs)
        return self.counts("select count(l), coalesce(sum(l - 1), 0) from (select array_length(shortest_path(table "
                           f"(select * from e), src, dst), 1) as l from {table} where src <> dst) x;")

    def multi_source(self, sources):
        # One statement per source; the source comes from the source table (shortest_path takes columns)
        table = self.relation(("sources",) + tuple(sorted(set(sources))), [(source, source) for source in sources])
        reachable, total = 0, 0
        for source in sources:
            if self.stop_requested:
                raise RuntimeError("timeout: stop requested")
            c, t = self.counts("select count(l), coalesce(sum(l - 1), 0) from (select array_length(shortest_path(table "
                               f"(select * from e), s.src, v.id), 1) as l from (select distinct src from {table} "
                               f"where src = {source}) s, v where v.id <> s.src) x;")
            reachable += c
            total += t
        return reachable, total

    def sssp(self, source, destinations):
        return self.point_to_point([(source, destination) for destination in destinations])

    def edge_count(self):
        return self.counts("select count(*), 0 from e;")[0]

    def stop_process(self):
        proc, self.proc = self.proc, None
        if proc is not None:
            proc.kill()
            proc.wait()

    def cancel_query(self):
        """The command line client has no cancel: the process is stopped (the statement waiting on it sees the end of
        its output) and the graph is loaded into a new one here, outside the time of the next point"""
        self.stop_process()
        if self.export_dir is not None:
            started = time.perf_counter()
            self.load_tables()
            print(f"   {self.name}: process stopped at the timeout, graph loaded again in {time.perf_counter() - started:.1f}s")

    def close(self):
        self.stop_process()


class DuckPGQSystem(GraphDBSystem):
    """DuckPGQ through the CLI, one process per query so the timeout can kill it: 'build' builds the CSR per query,
    'index' reads the persisted CSR index (resident after a warm-up query). With symmetric=True the edge table is
    the symmetric closure of knows (LDBC's undirected semantics)."""

    def __init__(self, route, scale_factor, threads, timeout_s, symmetric=False, settings=None, index_with=None,
                 multi_source_pair_mode=False, index_suffix=None, paths=False):
        self.route = route
        self.name = f"duckpgq_{route}"
        self.scale_factor = scale_factor
        self.threads = threads
        self.timeout_s = timeout_s
        self.symmetric = symmetric
        # Microbenchmark controls: extra SET statements, an extra CREATE INDEX WITH clause (e.g. "reverse = true"), and
        # the pair-list form of the sources x all shape instead of the reach mode
        self.settings = dict(settings or {})
        self.index_with = index_with
        self.multi_source_pair_mode = multi_source_pair_mode
        # paths: shortestpathoperator (vertex and edge ids of one shortest path per pair) instead of lengths; the
        # counts reported are the number of paths and the sum of their lengths, so they agree with the length routes
        self.paths = paths
        self.database = db_path(scale_factor)
        # Build route: the symmetric closure table and a cache key that tells the operator the edge set is
        # symmetric (a reverse search may use the forward partitions); index route: an undirected index on knows
        self.edge_table = "person_knows_person_sym" if symmetric else "person_knows_person"
        self.cache_key = "graph:sweep|undirected" if symmetric else "graph:sweep"
        self.index_table = "person_knows_person"
        self.index_name = f"{CSR_INDEX_NAME}_undirected" if symmetric else CSR_INDEX_NAME
        if index_with:
            self.index_name += "_" + re.sub(r"[^a-z0-9]+", "_", index_with.lower()).strip("_")
        # Settings that shape the index at CREATE INDEX (partition geometry) get their own index
        self.index_suffix = index_suffix
        if index_suffix:
            self.index_name += "_" + index_suffix
        self.index_key = f"csr-index|ldbc|main|{self.index_table}|{self.index_name}"

    def load(self, export_dir, scale_factor):
        if self.symmetric:
            ensure_ldbc_attributes(scale_factor)
        counts = run_duckdb(BENCH_DUCKDB, self.database,
                            f"SELECT count(*) FROM person; SELECT count(*) FROM {self.edge_table};", quiet=True)[0]
        values = [line.strip() for line in counts.strip().splitlines() if line.strip().isdigit()]
        self.vertex_count, self.edge_count_value = int(values[0]), int(values[1])
        if self.route == "index":
            # The configuration's settings apply at CREATE INDEX too (partition geometry is frozen there)
            settings = "".join(f"SET {name}={value}; " for name, value in self.settings.items()) if self.index_suffix else ""
            drop_index_without_options(self.database, self.index_name, self.default_index_options(), self.threads)
            run_duckdb(BENCH_DUCKDB, None, f"LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()} SET threads={self.threads}; {settings}"
                                          f"ATTACH {sql_string(self.database)} AS ldbc; "
                                          f"CREATE INDEX IF NOT EXISTS {self.index_name} ON ldbc.{self.index_table} "
                                          f"USING CSR (person1id, person2id){self.index_with_clause()};", quiet=True)

    def default_index_options(self):
        """The reverse side of the benchmark's directed index, unless the configuration sets `reverse` itself"""
        if self.symmetric or (self.index_with and "reverse" in self.index_with):
            return ""
        return CSR_INDEX_OPTIONS

    def index_with_clause(self):
        options = ((["undirected = true"] if self.symmetric else [])
                   + ([self.default_index_options()] if self.default_index_options() else [])
                   + ([self.index_with] if self.index_with else []))
        return f" WITH ({', '.join(options)})" if options else ""

    def edge_count(self):
        return self.edge_count_value

    def load_ldbc(self, export_dir, scale_factor):
        pass  # ensure_ldbc_attributes ran in load()

    def pair_forms(self, pair_table):
        """(row-id pair relation for the build route, key pair relation for the index route) of a pair table; a
        multi-source table yields its sources only and the query runs in reach mode (every vertex each source
        reaches, no destination list)"""
        if pair_table.startswith(multi_source_table_name("")):
            if self.multi_source_pair_mode:
                # The microbenchmark of the reach mode: the sources x all persons pair list, streamed from a cross join
                return (f"(SELECT s.src AS src, p.rowid::BIGINT AS dst FROM ldbc.{pair_table} s, ldbc.person p)",
                        f"(SELECT a.id::BIGINT AS src, p.id::BIGINT AS dst FROM ldbc.{pair_table} s "
                        f"JOIN ldbc.person a ON a.rowid = s.src, ldbc.person p)")
            return (f"(SELECT /*reach*/ s.src AS src, s.src AS dst FROM ldbc.{pair_table} s)",
                    f"(SELECT /*reach*/ a.id::BIGINT AS src, a.id::BIGINT AS dst FROM ldbc.{pair_table} s "
                    f"JOIN ldbc.person a ON a.rowid = s.src)")
        return (f"ldbc.{pair_table}",
                f"(SELECT a.id::BIGINT AS src, b.id::BIGINT AS dst FROM ldbc.{pair_table} p "
                f"JOIN ldbc.person a ON a.rowid = p.src JOIN ldbc.person b ON b.rowid = p.dst)")

    def script(self, rowid_pairs, key_pairs, warm):
        reach = "/*reach*/" in rowid_pairs
        edge_struct = "struct_pack(src := pathfinding_edge_src, dst := pathfinding_edge_dst)"
        edge_columns = "a.rowid::BIGINT AS pathfinding_edge_src, c.rowid::BIGINT AS pathfinding_edge_dst"
        if reach:
            # reachoperator yields [dst, len] per reached vertex; count and sum over the lengths as in pair mode
            select = "SELECT count(r[2]), coalesce(sum(r[2]), 0) FROM (SELECT reachoperator(src, dst, "
            result = ") AS r"
        elif self.paths:
            # A path is [v0, e0, v1, e1, ..., vk]: its length is (list length - 1) / 2; the build route carries the
            # edge row ids through the endpoint input
            select = "SELECT count(p), coalesce(sum((len(p) - 1) // 2), 0) FROM (SELECT shortestpathoperator(src, dst, "
            result = ") AS p"
            edge_struct = "struct_pack(src := pathfinding_edge_src, dst := pathfinding_edge_dst, id := pathfinding_edge_id)"
            edge_columns = edge_columns + ", k.rowid::BIGINT AS pathfinding_edge_id"
        else:
            select = "SELECT count(len), coalesce(sum(len), 0) FROM (SELECT iterativelengthoperator(src, dst, "
            result = ") AS len"
        if self.route == "build":
            query = f"""{select}{edge_struct},
        {self.vertex_count}::BIGINT, {self.edge_count_value}::BIGINT, {sql_string(self.cache_key)}{result}
    FROM {rowid_pairs} AS pathfinding_pairs,
        (SELECT {edge_columns}
         FROM ldbc.{self.edge_table} k JOIN ldbc.person a ON a.id = k.person1id JOIN ldbc.person c ON c.id = k.person2id) pathfinding_edges);"""
            prelude = ""
        else:
            # The key pairs are materialised untimed (the operator then reads a plain table)
            prelude = f"CREATE OR REPLACE TEMP TABLE pathfinding_index_pairs AS SELECT * FROM {key_pairs};"
            query = f"{select}0::BIGINT, 0::BIGINT, {sql_string(self.index_key)}{result} FROM pathfinding_index_pairs);"
        warm_up = query + "\n" if warm else ""
        settings = "".join(f"SET {name}={value};\n" for name, value in self.settings.items())
        return f"""LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}
SET threads={self.threads};
SET experimental_path_finding_operator=true;
{settings}ATTACH {sql_string(self.database)} AS ldbc (READ_ONLY);
SELECT delete_csr(2147483647) AS duckpgq_state_init;
{prelude}
{warm_up}.timer on
{query}
.timer off
SELECT 'strategy=' || duckpgq_path_finding_strategy();
SELECT 'peak_rss_kib=' || regexp_extract(content, 'VmHWM:\\s+(\\d+)', 1) FROM read_text('/proc/self/status');
"""

    def timed(self, rowid_pairs, key_pairs, warm=True):
        """(seconds, reachable_count, total_len) of the operator over the given pair relations"""
        script = self.script(rowid_pairs, key_pairs, warm)
        result = subprocess.run([str(BENCH_DUCKDB), "-unsigned", "-csv"], cwd=REPO_ROOT, text=True, input=script,
                                capture_output=True, timeout=self.timeout_s)
        output = result.stdout + result.stderr
        if result.returncode < 0:
            raise RuntimeError(f"duckdb killed by signal {-result.returncode} (out of memory?)")
        if result.returncode != 0 or "Error" in output:
            # The error line first (the sweep log prints the first line of the message), then the output tail
            errors = [line for line in output.splitlines() if "Error" in line]
            raise RuntimeError("\n".join(errors[:3] + ["--- output tail ---", output[-2000:]]))
        timers = re.findall(r"Run Time \(s\): real ([0-9.]+)", output)
        rows = [line for line in output.splitlines() if re.match(r"^\d+,", line)]
        reachable, total = rows[-1].split(",")[:2]
        # The strategy the operator chose and the process peak RSS (the index load is part of it), for the
        # microbenchmarks; kept on the object so the three-value return stays
        strategy = re.search(r"^strategy=(.*)$", output, re.M)
        self.last_strategy = strategy.group(1).strip().strip('"') if strategy else ""
        peak = re.search(r"peak_rss_kib=(\d+)", output)
        self.last_peak_rss_mib = f"{int(peak.group(1)) / 1024:.1f}" if peak else ""
        return float(timers[-1]), int(reachable), int(0 if total in ("", "NULL") else total)

    def timed_table(self, pair_table, warm=True):
        return self.timed(*self.pair_forms(pair_table), warm=warm)

    def ic13(self, person1, person2):
        rowid_pairs = f"(SELECT a.rowid::BIGINT AS src, b.rowid::BIGINT AS dst FROM ldbc.person a, ldbc.person b WHERE a.id = {person1} AND b.id = {person2})"
        key_pairs = f"(SELECT {person1}::BIGINT AS src, {person2}::BIGINT AS dst)"
        return self.timed(rowid_pairs, key_pairs)

    def bi19(self, city1, city2):
        where = f"ca.cityid = {city1} AND cb.cityid = {city2} AND a.id <> b.id"
        rowid_pairs = (f"(SELECT a.rowid::BIGINT AS src, b.rowid::BIGINT AS dst FROM ldbc.person a JOIN ldbc.person_city ca ON ca.personid = a.id, "
                       f"ldbc.person b JOIN ldbc.person_city cb ON cb.personid = b.id WHERE {where})")
        key_pairs = (f"(SELECT a.id::BIGINT AS src, b.id::BIGINT AS dst FROM ldbc.person a JOIN ldbc.person_city ca ON ca.personid = a.id, "
                     f"ldbc.person b JOIN ldbc.person_city cb ON cb.personid = b.id WHERE {where})")
        return self.timed(rowid_pairs, key_pairs)

    def bi20(self, company, person2):
        where = f"w.companyid = {company} AND b.id = {person2} AND a.id <> b.id"
        rowid_pairs = (f"(SELECT DISTINCT a.rowid::BIGINT AS src, b.rowid::BIGINT AS dst FROM ldbc.person a JOIN ldbc.person_work_at w ON w.personid = a.id, "
                       f"ldbc.person b WHERE {where})")
        key_pairs = (f"(SELECT DISTINCT a.id::BIGINT AS src, b.id::BIGINT AS dst FROM ldbc.person a JOIN ldbc.person_work_at w ON w.personid = a.id, "
                     f"ldbc.person b WHERE {where})")
        return self.timed(rowid_pairs, key_pairs)


class DuckPGQNativeSystem(DuckPGQSystem):
    """DuckDB-native routes through the same CLI-per-query runner as the operator routes: 'recursive' is WITH
    RECURSIVE ... USING KEY (shortest lengths by keyed minimum, depth cap 1000 that LDBC knows never reaches, longest
    shortest path seen 26 at SF300); 'scalar' is the CIDR 2023 UDF route (create_csr_edge / create_csr_vertex build
    the CSR, iterativelength() answers each pair, MS-BFS lanes per vector of pairs). No warm-up query: a native query
    of minutes would count twice against the timeout, and both routes rebuild their state per query by construction."""

    RECURSIVE_DEPTH_CAP = 1000

    def __init__(self, route, scale_factor, threads, timeout_s):
        super().__init__("build", scale_factor, threads, timeout_s)
        self.native_route = route
        self.name = f"duckpgq_{route}"

    def script(self, rowid_pairs, key_pairs, warm):
        reach = "/*reach*/" in rowid_pairs
        query = self.recursive_query(rowid_pairs, reach) if self.native_route == "recursive" else self.scalar_query(rowid_pairs, reach)
        return f"""LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}
SET threads={self.threads};
ATTACH {sql_string(self.database)} AS ldbc (READ_ONLY);
.timer on
{query}
"""

    def recursive_query(self, rowid_pairs, reach):
        edges = """edges AS (
    SELECT a.rowid::BIGINT AS src, c.rowid::BIGINT AS dst
    FROM ldbc.person_knows_person k
    JOIN ldbc.person a ON a.id = k.person1id
    JOIN ldbc.person c ON c.id = k.person2id
)"""
        cap = self.RECURSIVE_DEPTH_CAP
        if reach:
            # Every vertex each source reaches, the source itself at length 0, as the operator's reach mode counts
            return f"""WITH RECURSIVE
sources AS (SELECT DISTINCT src FROM {rowid_pairs} s),
{edges},
reach(source, here, len) USING KEY (source, here) AS (
    SELECT sources.src AS source, sources.src AS here, 0::BIGINT AS len FROM sources
    UNION ALL (
        SELECT reach.source, edges.dst, reach.len + 1 AS len
        FROM reach
        JOIN edges ON edges.src = reach.here
        LEFT JOIN recurring.reach rec ON rec.source = reach.source AND rec.here = edges.dst
        WHERE reach.len < {cap}
          AND reach.len + 1 < coalesce(rec.len, 9223372036854775807)
        ORDER BY len DESC
    )
)
SELECT count(*), coalesce(sum(len), 0) FROM reach;"""
        return f"""WITH RECURSIVE
pairs AS (SELECT src, dst FROM {rowid_pairs} p),
targets AS (SELECT DISTINCT dst FROM pairs),
{edges},
dvr(here, there, len) USING KEY (here, there) AS (
    SELECT edges.src, edges.dst, 1::BIGINT AS len
    FROM edges JOIN targets ON targets.dst = edges.dst
    UNION ALL (
        SELECT edges.src, dvr.there, dvr.len + 1 AS len
        FROM dvr
        JOIN edges ON edges.dst = dvr.here
        LEFT JOIN recurring.dvr rec ON rec.here = edges.src AND rec.there = dvr.there
        WHERE edges.src <> dvr.there
          AND dvr.len < {cap}
          AND dvr.len + 1 < coalesce(rec.len, 9223372036854775807)
        ORDER BY len DESC
    )
),
lengths AS (
    SELECT CASE WHEN pairs.src = pairs.dst THEN 0 ELSE dvr.len END AS len
    FROM pairs LEFT JOIN dvr ON dvr.here = pairs.src AND dvr.there = pairs.dst
)
SELECT count(len), coalesce(sum(len), 0) FROM lengths;"""

    def scalar_query(self, rowid_pairs, reach):
        pairs = (f"(SELECT s.src AS src, p.rowid::BIGINT AS dst FROM {rowid_pairs} s, ldbc.person p)" if reach
                 else rowid_pairs)
        return f"""{csr_cte("ldbc")},
csr_ready AS (SELECT multiply(0, count(csr_cte.csr_id)) AS temp FROM csr_cte)
SELECT count(len), coalesce(sum(len), 0) FROM (
    SELECT (__x.temp * 0 + iterativelength(0, (SELECT count(*) FROM ldbc.person), p.src, p.dst)) AS len
    FROM {pairs} p CROSS JOIN csr_ready __x
);"""


SWEEP_PAIR_COUNTS = [1, 16, 128, 1024, 2048, 16384, 65536]
SWEEP_SOURCE_COUNTS = [1, 16, 128, 1024]


def graph_statistics(scale_factor):
    """Vertex and edge counts and how many vertices have an outgoing / incoming edge (the sampling populations)"""
    out = run_duckdb(BENCH_DUCKDB, db_path(scale_factor), """
SELECT (SELECT count(*) FROM person) AS vertices, (SELECT count(*) FROM person_knows_person) AS edges,
       (SELECT count(*) FROM person p WHERE EXISTS (SELECT 1 FROM person_knows_person k WHERE k.person1id = p.id)) AS with_out_edge,
       (SELECT count(*) FROM person p WHERE EXISTS (SELECT 1 FROM person_knows_person k WHERE k.person2id = p.id)) AS with_in_edge;
""", quiet=True)[0]
    row = list(csv.DictReader(out.strip().splitlines()))[-1]
    return {key: int(value) for key, value in row.items()}


def multi_source_table_name(source_count):
    return f"benchmark_pairs_multi_{source_count}"


def ensure_multi_source_table(scale_factor, source_count):
    """source_count sampled persons as row ids (src = dst), each with at least one outgoing knows edge (the rc1
    SF300 single source had none and reached only itself, so the point measured nothing); the sources x all persons
    product is never materialised, the queries stream it from a cross join (1024 x 1.2M persons at SF300)"""
    table = multi_source_table_name(source_count)
    sql = f"""
CREATE TABLE IF NOT EXISTS {table} AS
SELECT s.rowid::BIGINT AS src, s.rowid::BIGINT AS dst
FROM (SELECT p.rowid AS rowid FROM person p
      WHERE EXISTS (SELECT 1 FROM person_knows_person k WHERE k.person1id = p.id)
      ORDER BY hash(p.id + 7) LIMIT {source_count}) s;
"""
    run_duckdb(BENCH_DUCKDB, db_path(scale_factor), sql, quiet=True)
    return table


def run_with_timeout(system, fn, timeout_s):
    """Runs fn() on a worker thread; after timeout_s calls system.cancel() and reports a timeout."""
    outcome = {}

    def worker():
        try:
            outcome["value"] = fn()
        except Exception as ex:  # noqa: BLE001
            outcome["error"] = str(ex)

    import threading
    system.stop_requested = False
    thread = threading.Thread(target=worker, daemon=True)
    started = time.perf_counter()
    thread.start()
    thread.join(timeout_s)
    if thread.is_alive():
        system.stop_requested = True
        try:
            system.cancel()
        except Exception as ex:  # noqa: BLE001
            print(f"   cancel failed: {str(ex)[:120]}")
        thread.join(60)
        if thread.is_alive():
            # The query did not end within a minute of the cancel: its thread still holds the system's connection
            # (close_bolt waits for it before it touches the session)
            system.stuck_thread = thread
        return None, time.perf_counter() - started, "timed_out"
    elapsed = time.perf_counter() - started
    if "error" in outcome:
        if "timed out" in outcome["error"].lower() or "timeout" in outcome["error"].lower():
            return None, elapsed, "timed_out"
        return None, elapsed, f"error: {outcome['error'][:200]}"
    return outcome["value"], elapsed, "ok"


def sweep_pairs(args):
    """Pair-count and source-count sweep over DuckPGQ and the graph databases, with a per-query timeout."""
    sys.stdout.reconfigure(line_buffering=True)
    scale_factor = resolve_target(args)
    configure_depth_bound(scale_factor)
    ensure_update_log(scale_factor)
    pair_tables = [pair_table_name(n, "random") for n in args.pair_counts]
    for n in args.pair_counts:
        ensure_pair_table(scale_factor, n, "random")
    source_tables = [ensure_multi_source_table(scale_factor, k) for k in args.source_counts]
    export_dir = ensure_graphdb_export(scale_factor, pair_tables + source_tables)
    with (export_dir / "person.csv").open() as handle:
        vertex_count = sum(1 for _ in handle) - 1
    stats = graph_statistics(scale_factor)
    print(f"== {target_description(scale_factor)}: {stats['vertices']} vertices, {stats['edges']} edges, "
          f"{stats['with_out_edge']} vertices with an outgoing edge ({100 * stats['with_out_edge'] / stats['vertices']:.1f}%), "
          f"{stats['with_in_edge']} with an incoming edge ({100 * stats['with_in_edge'] / stats['vertices']:.1f}%); "
          f"sources are sampled from the former, destinations from the latter")
    systems = make_systems(args, scale_factor)
    results_dir = DATA_ROOT / "results" / sf_name(scale_factor)
    results_dir.mkdir(parents=True, exist_ok=True)
    path = results_dir / f"sweep_pairs_{sf_name(scale_factor)}_threads{args.threads}_{time.time_ns()}.csv"
    fieldnames = ["system", "scale_factor", "shape", "pairs", "sources", "repeat", "status", "query_s",
                  "reachable_count", "total_len", "threads", "client_threads", "timeout_s", "benchmark_notes", "repo_commit",
                  "peak_rss_mib"]
    commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True, capture_output=True).stdout.strip()
    rows = []

    def record(system, shape, pairs, sources, repeat, status, elapsed, value):
        row = {"system": system_label(system, args), "scale_factor": scale_factor, "shape": shape, "pairs": pairs,
               "sources": sources, "repeat": repeat, "status": status, "query_s": f"{elapsed:.6f}",
               "reachable_count": value[0] if value else "", "total_len": value[1] if value else "",
               "threads": args.threads, "client_threads": args.client_threads, "timeout_s": args.timeout_s,
               "benchmark_notes": args.notes, "repo_commit": commit,
               # DuckPGQ: the process peak RSS of the timed run (the reach result storage shows here)
               "peak_rss_mib": getattr(system, "last_peak_rss_mib", "") if status == "ok" else ""}
        rows.append(row)
        with path.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
        shown = f"{value[0]}/{value[1]}" if value else status
        if value and shape == "random_pairs":
            shown += f" ({100 * value[0] / pairs:.1f}% of the pairs reachable)"
        elif value and shape == "multi_source":
            shown += f" ({100 * value[0] / (sources * vertex_count):.1f}% of the vertices reached per source)"
        print(f"   {system_label(system, args):14s} {shape:12s} pairs={pairs:<7} sources={sources:<5} repeat {repeat}: {elapsed:8.3f}s {shown}")

    for system in systems:
        print(f"== {system.name}: loading {sf_name(scale_factor)}")
        started = time.perf_counter()
        system.load(export_dir, scale_factor)
        print(f"   loaded in {time.perf_counter() - started:.1f}s, {system.edge_count()} edges")
        system_vertex_count = vertex_count
        # Random pairs; once a count times out the larger counts are recorded as exceeded without running
        shape_exceeded = False
        for n in args.pair_counts:
            table = pair_table_name(n, "random")
            pairs = read_pairs(export_dir, table)
            self_pairs = sum(1 for src, dst in pairs if src == dst)
            if shape_exceeded:
                record(system, "random_pairs", n, "", 1, "timed_out_inferred", 0.0, None)
                continue
            exceeded = False
            for repeat in range(1, args.repeats + 1):
                if exceeded:
                    break
                if isinstance(system, DuckPGQSystem):
                    try:
                        elapsed, reachable, total = system.timed_table(table)
                        value, status = (reachable, total), "ok"
                    except subprocess.TimeoutExpired:
                        value, elapsed, status = None, args.timeout_s, "timed_out"
                    except RuntimeError as ex:
                        value, elapsed, status = None, 0.0, f"error: {str(ex)[:200]}"
                else:
                    value, elapsed, status = run_with_timeout(
                        system, lambda: run_partitioned(system, pairs, lambda w, part: w.point_to_point(part), args.client_threads),
                        args.timeout_s)
                    if value:
                        value = (value[0] + self_pairs, value[1])
                record(system, "random_pairs", n, "", repeat, status, elapsed, value)
                exceeded = status == "timed_out"
                shape_exceeded = shape_exceeded or exceeded
        # Sources x all destinations
        shape_exceeded = False
        for k in args.source_counts:
            table = multi_source_table_name(k)
            source_keys = sorted({src for src, _ in read_pairs(export_dir, table)})
            if shape_exceeded:
                record(system, "multi_source", "", k, 1, "timed_out_inferred", 0.0, None)
                continue
            exceeded = False
            for repeat in range(1, args.repeats + 1):
                if exceeded:
                    break
                if (isinstance(system, DuckPGQSystem) and system.multi_source_pair_mode
                        and len(source_keys) * system_vertex_count > args.max_pairs):
                    # Only the pair-list formulation materialises sources x vertices rows (SF300, 1024 sources: 1.2G
                    # pairs, 58 GB, the process was killed on 23 Oct). The baselines answer per source and DuckPGQ's
                    # reach mode has no pair list: both run every point under the timeout (4 Nov; the guard applied
                    # to the baselines until then and skipped points they could run, e.g. Kuzu 1024 sources on
                    # cit-Patents, where a source reaches 0.1% of the vertices)
                    value, elapsed, status = None, 0.0, f"exceeds_pair_limit_{args.max_pairs}"
                elif isinstance(system, DuckPGQSystem):
                    try:
                        elapsed, reachable, total = system.timed_table(table)
                        value, status = (reachable, total), "ok"
                    except subprocess.TimeoutExpired:
                        value, elapsed, status = None, args.timeout_s, "timed_out"
                    except RuntimeError as ex:
                        value, elapsed, status = None, 0.0, f"error: {str(ex)[:200]}"
                else:
                    value, elapsed, status = run_with_timeout(
                        system, lambda: run_partitioned(system, source_keys, lambda w, part: w.multi_source(part), args.client_threads),
                        args.timeout_s)
                    if value:
                        value = (value[0] + len(source_keys), value[1])  # the source itself, length 0
                record(system, "multi_source", "", k, repeat, status, elapsed, value)
                exceeded = status == "timed_out"
                shape_exceeded = shape_exceeded or exceeded
        system.close()
    # Agreement across systems: every ok result of a point must equal the first system's
    by_point = {}
    for row in rows:
        if row["status"] != "ok":
            continue
        key = (row["shape"], row["pairs"], row["sources"])
        by_point.setdefault(key, set()).add((row["reachable_count"], row["total_len"]))
    disagreements = {k: v for k, v in by_point.items() if len(v) > 1}
    print(f"Wrote {path}")
    if disagreements:
        print("DISAGREEMENTS:", disagreements)
    else:
        print(f"All {len(by_point)} points agree across the systems that completed them")
    finish_measured_run(rows, disagreements, args)


EXIT_ERROR_ROWS = 3
EXIT_DISAGREEMENT = 4


def finish_measured_run(rows, disagreements, args):
    """The exit status of a measuring subcommand. A row whose status starts with "error" ends the run with status 3
    and a disagreement between systems or configurations on a point with status 4, after every point has run and
    the result file is written; the rows are listed last, so the end of a step's log says what went wrong. Until
    2 Dec 2026 both were a row status and a printed line under exit 0: the flat explore variants of rc14 crashed
    on 104 rows and the step was marked done. --expected-errors names the systems or configurations whose errors
    are known (the recursive-CTE baseline runs out of memory): they are listed and do not fail the run. Timeouts,
    budgets and the pair limit are outcomes, not errors."""
    expected = set(getattr(args, "expected_errors", None) or [])
    errors, tolerated = [], []
    for row in rows:
        if not str(row.get("status", "")).startswith("error"):
            continue
        names = {str(row.get("system", "")), str(row.get("system", "")).split("@")[0], str(row.get("config", ""))}
        (tolerated if names & expected else errors).append(row)

    def show(row):
        where = " ".join(f"{key}={row[key]}" for key in ("system", "config", "shape", "query", "pairs", "sources",
                                                         "param_index", "repeat") if row.get(key) not in (None, ""))
        return f"   {where}: {' '.join(str(row['status']).split())[:160]}"

    if tolerated:
        print(f"EXPECTED ERRORS ({len(tolerated)} rows, --expected-errors {' '.join(sorted(expected))}):")
        for row in tolerated:
            print(show(row))
    if errors:
        print(f"ERROR ROWS ({len(errors)}):")
        for row in errors:
            print(show(row))
    if disagreements:
        print(f"FAILED: {len(disagreements)} points with different answers (exit {EXIT_DISAGREEMENT})")
        raise SystemExit(EXIT_DISAGREEMENT)
    if errors:
        print(f"FAILED: {len(errors)} rows ended in an error (exit {EXIT_ERROR_ROWS})")
        raise SystemExit(EXIT_ERROR_ROWS)


def read_result_files(files):
    """Rows of several result CSVs; when a system's rows for a shape (or query) appear in more than one file only
    those from the last file listed count, so a rerun of one system replaces its earlier numbers point by point"""
    rows_by_file = [list(csv.DictReader(open(path))) for path in files]

    def key(row):
        return row["system"], row.get("shape") or row.get("query")

    last_file = {}
    for file_idx, rows in enumerate(rows_by_file):
        for row in rows:
            last_file[key(row)] = file_idx
    result = []
    for file_idx, rows in enumerate(rows_by_file):
        result.extend(row for row in rows if last_file[key(row)] == file_idx)
    return result


def merged_disagreements(rows, point_fields):
    """Points of merged result files (read_result_files) on which the systems that finished gave different answers.
    A run checks its own systems; rows that come from different runs (reused baselines) are checked here."""
    answers = {}
    for row in rows:
        if row.get("status") == "ok":
            point = tuple(row.get(field, "") for field in point_fields)
            answers.setdefault(point, {}).setdefault((row["reachable_count"], row["total_len"]), set()).add(row["system"])
    return {point: found for point, found in answers.items() if len(found) > 1}


def fail_on_merged_disagreements(rows, point_fields):
    disagreements = merged_disagreements(rows, point_fields)
    if disagreements:
        # LDBC queries: the rows of a parameter set carry its parameters. When those differ the files come from
        # different data (each machine generates its own LDBC data and parameter sets), not from a wrong answer
        inputs = {}
        for row in rows:
            if row.get("status") == "ok" and row.get("params"):
                inputs.setdefault(tuple(row.get(field, "") for field in point_fields), set()).add(row["params"])
        different_inputs = sum(1 for point in disagreements if len(inputs.get(point, ())) > 1)
        print(f"\nDISAGREEMENTS between the systems of the merged files ({len(disagreements)} points):")
        for point, found in sorted(disagreements.items()):
            print("  ", dict(zip(point_fields, point)), {answer: sorted(systems) for answer, systems in found.items()})
        if different_inputs:
            print(f"{different_inputs} of these points have rows with different parameters: the merged files were "
                  f"measured on different data and cannot share a table")
        raise SystemExit(EXIT_DISAGREEMENT)


def sweep_pairs_table(args):
    """Prints the sweep as one table per shape: systems x pair counts, median seconds of the repeats or the timeout
    status (medians since 29 Oct: a baseline's first repeat is often cold). Exit status 4 when the systems of a point
    disagree on the answer."""
    sweep_pairs_table_body(args)
    fail_on_merged_disagreements(read_result_files(args.files), ("scale_factor", "shape", "pairs", "sources"))


def sweep_pairs_table_body(args):
    rows = read_result_files(args.files)
    for shape, column in (("random_pairs", "pairs"), ("multi_source", "sources")):
        shape_rows = [r for r in rows if r["shape"] == shape]
        if not shape_rows:
            continue
        counts = sorted({int(r[column]) for r in shape_rows})
        systems = []
        for r in shape_rows:
            if r["system"] not in systems:
                systems.append(r["system"])
        print(f"\n## {shape}: median seconds per query, SF{shape_rows[0]['scale_factor']}, {shape_rows[0]['threads']} threads, timeout {shape_rows[0].get('timeout_s') or shape_rows[0].get('budget_s')} s\n")
        print("| system | " + " | ".join(f"{column}={c}" for c in counts) + " |")
        print("|---|" + "---|" * len(counts))
        for system in systems:
            cells = []
            for c in counts:
                point = [r for r in shape_rows if r["system"] == system and int(r[column]) == c]
                ok = [float(r["query_s"]) for r in point if r["status"] == "ok"]
                if ok:
                    mean = statistics.median(ok)
                    cells.append(f"{mean*1000:.0f} ms" if mean < 1 else f"{mean:.1f} s")
                elif any(r["status"].startswith(("timed_out", "budget_exceeded")) for r in point):
                    cells.append(f"> {point[0].get('timeout_s') or point[0].get('budget_s')} s")
                elif any(r["status"].startswith("exceeds_pair_limit") for r in point):
                    cells.append("not run")
                elif point:
                    cells.append("error")
                else:
                    cells.append("")
            print(f"| {system} | " + " | ".join(cells) + " |")
        if shape == "random_pairs":
            fractions = []
            for c in counts:
                ok = [r for r in shape_rows if int(r[column]) == c and r["status"] == "ok" and r["reachable_count"]]
                fractions.append(f"{100 * int(ok[0]['reachable_count']) / c:.1f}%" if ok else "")
            print("| reachable pairs | " + " | ".join(fractions) + " |")
        else:
            reached = []
            for c in counts:
                ok = [r for r in shape_rows if int(r[column]) == c and r["status"] == "ok" and r["reachable_count"]]
                reached.append(f"{int(ok[0]['reachable_count']) // c}" if ok else "")
            print("| vertices reached per source | " + " | ".join(reached) + " |")


# ---------------------------------------------------------------------------------------------------------------------
# Microbenchmarks (W19): the DuckPGQ routes under one mechanism switched off or one threshold moved at a time
# ---------------------------------------------------------------------------------------------------------------------
OPT = "experimental_path_finding_operator_"
MICROBENCH_CONFIGS = {
    # name: (SET overrides, index WITH clause, multi-source pair mode)
    "baseline": ({}, None, False),
    # Pair batching and scheduling (MS-BFS kernel)
    "no_grouped_batches": ({OPT + "grouped_batches": "false"}, None, False),
    "dedupe_pairs": ({OPT + "deduplicate_pairs": "true"}, None, False),
    "threads_per_batch_4": ({OPT + "threads_per_batch": 4}, None, False),
    # Kernel choice: lengths group by source (per-source frontier kernel for few sources, MS-BFS waves of one lane per
    # source otherwise); ratio 0 runs the former MS-BFS batches of one lane per pair instead
    "no_source_grouping": ({OPT + "source_group_ratio": 0, OPT + "few_sources_limit": 0}, None, False),
    "no_few_sources_rule": ({OPT + "few_sources_limit": 0}, None, False),
    # Per-source frontier kernel internals
    "no_early_termination": ({OPT + "target_early_termination": "false"}, None, False),
    # A level is expanded by row lookups when frontier x divisor < vertices and by a sweep otherwise: 0 sweeps every
    # level, 1 never sweeps. Until 18 Nov 2026 sparse_frontier set 2000000000, which also sweeps every level (the
    # condition is never true), so the rows of both configurations up to rc13 are sweeps
    "dense_frontier": ({OPT + "sparse_frontier_divisor": 0}, None, False),
    "sparse_frontier": ({OPT + "sparse_frontier_divisor": 1}, None, False),
    # Orientation
    "no_reverse_orientation": ({OPT + "reverse_orientation_ratio": 0}, None, False),
    # Index side
    "no_snapshot_cache": ({OPT + "snapshot_cache": "false"}, None, False),
    # The benchmark index has the reverse side since 18 Nov (CSR_INDEX_OPTIONS), so baseline runs with it:
    # no_reverse_index is the index of the frozen run rc13 (forward side only), one_end the search from the source
    # only on the benchmark index (bidirectional_pair off). The reverse_index* configurations predate the default
    # and create their own index WITH (reverse = true), the same as the baseline's
    "no_reverse_index": ({}, "reverse = false", False),
    "one_end": ({OPT + "bidirectional_pair": "false"}, None, False),
    "reverse_index": ({}, "reverse = true", False),
    "reverse_index_forward_only": ({OPT + "reverse_orientation_ratio": 0}, "reverse = true", False),
    "reverse_index_one_end": ({OPT + "bidirectional_pair": "false"}, "reverse = true", False),
    # The search from both ends with other sweep thresholds: a level is swept when its frontier holds at least
    # 1 / sparse_frontier_divisor of the vertices (default 64; 1 never sweeps, 0 sweeps every level)
    "reverse_index_no_sweep": ({OPT + "sparse_frontier_divisor": 1}, "reverse = true", False),
    "reverse_index_sweep_8": ({OPT + "sparse_frontier_divisor": 8}, "reverse = true", False),
    "reverse_index_always_sweep": ({OPT + "sparse_frontier_divisor": 0}, "reverse = true", False),
    # Reach mode on per-source searches instead of lane waves (reach_lanes, 2 Nov)
    "reach_per_source": ({OPT + "reach_lanes": "false"}, None, False),
    # Reach mode vs the pair list for sources x all persons
    "pair_mode": ({}, None, True),
    # Partitioning (more partitions than 2 x threads)
    "light_partitions_4": ({OPT + "light_partition_multiplier": 4}, None, False),
}
for _n in (1, 2, 4, 8, 16):
    MICROBENCH_CONFIGS[f"threads_{_n}"] = ({"threads": _n}, None, False)
# Batch scheduling (W31). The grouped scheduler runs min(batches, threads) worker groups whose level tasks are one
# per task_edges edges of the graph (at least the group's share of the threads, at most the threads);
# max_concurrent_batches fixes the window and threads_per_batch the tasks per group, so fixed shapes G x W are
# "sched_g<G>_w<W>" (sched_g1_w32: one batch at a time on every thread). task_edges_<N> sweeps the edges per task
# (0: no split by edges, a group's share of the threads only).
for _g, _w in ((1, 32), (2, 16), (4, 8), (8, 4), (16, 2), (32, 1), (4, 32), (8, 32), (16, 32), (32, 32)):
    MICROBENCH_CONFIGS[f"sched_g{_g}_w{_w}"] = ({OPT + "max_concurrent_batches": _g, OPT + "threads_per_batch": _w},
                                                None, False)
for _n in (65536, 262144, 1048576, 4194304, 16777216, 0):
    MICROBENCH_CONFIGS[f"task_edges_{_n}"] = ({OPT + "task_edges": _n}, None, False)
# Paths (shortestpathoperator: one shortest path per pair with vertex and edge ids) against lengths; 5th tuple element
MICROBENCH_CONFIGS["paths"] = ({}, None, False, None, True)
# Lane-per-source waves off: many-source pair lists fall back to one single-source search per group
MICROBENCH_CONFIGS["no_lane_waves"] = ({OPT + "lane_waves": "false"}, None, False)
# The source groups in the order their sources first appear in the pairs instead of by source id (19 Nov 2026)
MICROBENCH_CONFIGS["arrival_group_order"] = ({OPT + "sort_source_groups": "false"}, None, False)
# Partition geometry (W32): vertices per partition instead of 2 x threads partitions; the index route builds one
# index per geometry (4th tuple element: index name suffix)
for _pv in (4096, 8192, 16384, 32768, 65535):
    MICROBENCH_CONFIGS[f"partitions_{_pv}"] = ({OPT + "partition_vertices": _pv}, None, False, f"pv{_pv}")
MICROBENCH_CONFIGS["no_sub_range_tasks"] = ({OPT + "sub_range_tasks": "false"}, None, False)
MICROBENCH_CONFIGS["partitions_65535_nosub"] = ({OPT + "partition_vertices": 65535, OPT + "sub_range_tasks": "false"}, None, False, "pv65535")
# The thread rule (2 x threads partitions) as an explicit geometry, for when the default becomes the coarse one
MICROBENCH_CONFIGS["threads_rule_partitions"] = ({OPT + "partition_vertices": 0}, None, False, "threads")
# Memory traffic of the explore phase (W31 step 3): the frontier summary bitmap and the visit-line prefetch
MICROBENCH_CONFIGS["no_frontier_bitmap"] = ({OPT + "frontier_bitmap": "false"}, None, False)
MICROBENCH_CONFIGS["bitmap_filter_on"] = ({OPT + "frontier_bitmap_filter": 1}, None, False)
MICROBENCH_CONFIGS["bitmap_filter_off"] = ({OPT + "frontier_bitmap_filter": 0}, None, False)
MICROBENCH_CONFIGS["visit_prefetch_8"] = ({OPT + "visit_prefetch": 8}, None, False)
MICROBENCH_CONFIGS["visit_prefetch_16"] = ({OPT + "visit_prefetch": 16}, None, False)
# Sparse levels of the lane kernel (row lookup of the active vertices instead of a sweep) share the per-source
# kernel's divisor; 0 sweeps every level
MICROBENCH_CONFIGS["no_sparse_levels"] = ({OPT + "sparse_level_divisor": 0}, None, False)
MICROBENCH_CONFIGS["sparse_levels_8"] = ({OPT + "sparse_level_divisor": 8}, None, False)
MICROBENCH_CONFIGS["sparse_levels_64"] = ({OPT + "sparse_level_divisor": 64}, None, False)
MICROBENCH_CONFIGS["plain_explore"] = ({OPT + "frontier_bitmap": "false", OPT + "frontier_bitmap_filter": 0, OPT + "sparse_level_divisor": 0}, None, False)
# Row index of the sparse rows (20 Oct): rows per bucket; the index route builds one index per value (the buckets are
# built with the CSR), 0 is the binary search the buckets replaced
for _rb in (0, 1, 2, 4, 8, 16, 64):
    MICROBENCH_CONFIGS[f"row_buckets_{_rb}"] = ({OPT + "row_bucket_rows": _rb}, None, False, f"rb{_rb}")
# Section 3 crossover (2 Nov): the three ways of running k distinct sources, forced. The per-source frontier kernel
# (one traversal per source), MS-BFS waves of one lane per distinct source, and the former MS-BFS batches of one lane
# per pair; the default picks by the few-sources limit (16) and the source group ratio (4)
MICROBENCH_CONFIGS["single_source_kernel"] = ({OPT + "few_sources_limit": 1000000}, None, False)
MICROBENCH_CONFIGS["multi_source_dedup"] = ({OPT + "few_sources_limit": 0}, None, False)
MICROBENCH_CONFIGS["lane_per_pair"] = ({OPT + "source_group_ratio": 0}, None, False)
# Deep-graph rule (19 Nov, my-beans-83ld): off, the source count alone chooses between the two kernels as up to rc13
MICROBENCH_CONFIGS["no_shape_probe"] = ({OPT + "deep_graph_levels": 0}, None, False)
# Sparse check (1 Dec, my-beans-yz5j): off, the check phase passes over every vertex after every level, as up to rc14
MICROBENCH_CONFIGS["no_sparse_check"] = ({OPT + "sparse_check": "false"}, None, False)
# Experiment of 2 Dec: a pairs query of more than the pairs limit chooses its kernel from a timed sample of its own
# searches and one wave of lanes under a budget (experimental_path_finding_operator_pairs_trial)
MICROBENCH_CONFIGS["pairs_trial"] = ({OPT + "pairs_trial": "true"}, None, False)
# Experiment of 3 Dec: a pairs query on the lanes searches every wave from both ends
# (experimental_path_finding_operator_both_ends_lanes)
MICROBENCH_CONFIGS["both_ends_lanes"] = ({OPT + "both_ends_lanes": "true"}, None, False)
# 3 Dec: the pairs of a query above the pairs limit choose their kernel from what a sample of their searches read and
# the size of the graph (experimental_path_finding_operator_pairs_cost_rule, the default since then);
# no_pairs_cost_rule is the fixed rule before it: lanes above the limit unless the probe finds a deep graph
MICROBENCH_CONFIGS["pairs_cost_rule"] = ({OPT + "pairs_cost_rule": "true"}, None, False)
MICROBENCH_CONFIGS["no_pairs_cost_rule"] = ({OPT + "pairs_cost_rule": "false"}, None, False)
# no_pairs_cost_split: a source with several destinations is always one search from its source (a lane from two
# sources on), as before 8 Dec; the pairs keep the cost rule
MICROBENCH_CONFIGS["no_pairs_cost_split"] = ({OPT + "pairs_cost_split": "false"}, None, False)
MICROBENCH_GROUPS = {
    "crossover": ["single_source_kernel", "multi_source_dedup", "lane_per_pair"],
    "kernel": ["baseline", "no_grouped_batches", "dedupe_pairs", "threads_per_batch_4", "no_source_grouping",
               "no_few_sources_rule", "no_early_termination",
               "dense_frontier", "sparse_frontier", "light_partitions_4"],
    "index": ["baseline", "no_snapshot_cache", "reverse_index", "reverse_index_forward_only", "no_reverse_orientation",
              "reach_per_source"],
    "row_buckets": [f"row_buckets_{_rb}" for _rb in (0, 1, 2, 4, 8, 16, 64)],
    "reach": ["baseline", "pair_mode"],
    "threads": ["baseline"] + [f"threads_{n}" for n in (1, 2, 4, 8, 16)],
    "memory": ["baseline", "no_frontier_bitmap", "no_sparse_levels", "sparse_levels_8", "sparse_levels_64",
               "bitmap_filter_on", "bitmap_filter_off", "visit_prefetch_8", "plain_explore"],
    # Section 3 of the paper: the kernel switch for one pair, 20 sources x 200 destinations, paths against lengths
    "section3": ["baseline", "no_source_grouping", "no_lane_waves", "paths"],
    "partitions": ["baseline"] + [f"partitions_{pv}" for pv in (4096, 8192, 16384, 32768, 65535)]
                  + ["partitions_65535_nosub", "no_sub_range_tasks", "threads_rule_partitions"],
    "scheduling": ["baseline", "no_grouped_batches",
                   "sched_g1_w32", "sched_g2_w16", "sched_g4_w8", "sched_g8_w4", "sched_g16_w2", "sched_g32_w1",
                   "sched_g4_w32", "sched_g8_w32", "sched_g16_w32", "sched_g32_w32"],
    "task_edges": ["baseline"] + [f"task_edges_{n}" for n in (65536, 262144, 1048576, 4194304, 16777216, 0)],
}
MICROBENCH_GROUPS["all"] = list(dict.fromkeys(sum((v for k, v in MICROBENCH_GROUPS.items() if k not in ("scheduling", "memory", "partitions")), [])))
# Until 18 Nov the group was baseline (no reverse side), reverse_index, reverse_index_one_end: the files under
# repro/results/probes_18nov_bidirectional use those names
MICROBENCH_GROUPS["bidirectional"] = ["baseline", "one_end", "no_reverse_index"]
MICROBENCH_GROUPS["bidirectional_sweep"] = ["reverse_index", "reverse_index_no_sweep", "reverse_index_sweep_8",
                                           "reverse_index_always_sweep", "reverse_index_one_end"]
MICROBENCH_INDEX_ONLY = {"no_snapshot_cache", "reverse_index", "reverse_index_forward_only", "reverse_index_one_end",
                         "no_reverse_index", "one_end",
                         "reverse_index_no_sweep", "reverse_index_sweep_8", "reverse_index_always_sweep"}


def microbench_configs(names):
    out = []
    for name in names:
        for config in MICROBENCH_GROUPS.get(name, [name]):
            if config not in MICROBENCH_CONFIGS:
                raise SystemExit(f"unknown microbenchmark config {config}; known: {', '.join(MICROBENCH_CONFIGS)}")
            if config not in out:
                out.append(config)
    return out


# Ablation of the partitioned CSR (17 Nov 2026): the explore phase of the lane kernel on one unpartitioned CSR with
# 32-bit destinations. flat_serial = one partition with one owner; flat_ranges = each worker owns a destination
# range without physical partitioning; flat_atomic / flat_locked = source morsels writing shared lane words with
# fetch_or / striped spinlocks. Index route only: the flat CSR is derived from the index partitions in the warm-up
# query and cached for the process, while the build route would convert in every timed query. Next to them the
# partition widths (one index each) and the widest partitions without sub-range tasks, so one file holds the
# one-partition, partition-count and locked rows.
# EXPLORE_VARIANTS: (label, config at the run's thread count, SET overrides, index suffix)
EXPLORE_VARIANTS = [("partitioned, width 65535", "baseline", {}, None)]
for _variant in ("flat_serial", "flat_ranges", "flat_atomic", "flat_locked"):
    EXPLORE_VARIANTS.append((_variant, f"explore_{_variant}", {OPT + "explore_variant": f"'{_variant}'"}, None))
for _pv in (4096, 8192, 16384, 32768):
    EXPLORE_VARIANTS.append((f"partitioned, width {_pv}", f"partitions_{_pv}", {OPT + "partition_vertices": _pv},
                             f"pv{_pv}"))
EXPLORE_VARIANTS.append(("partitioned, width 65535, no sub-range tasks", "partitions_65535_nosub",
                         {OPT + "partition_vertices": 65535, OPT + "sub_range_tasks": "false"}, "pv65535"))
# Thread counts below the run's own (--threads, 32 in the paper): each variant at 1, 2, 4, 8, 16 threads and at the
# run's count shows how it scales. At one thread the gap to the partitioned explore is the cost of the synchronised
# update and of the layout alone; how the gap moves with threads is what sharing the lane words adds.
EXPLORE_SCALING_THREADS = (1, 2, 4, 8, 16)
# config -> (variant label, thread count or None for the run's own)
EXPLORE_SCALING = {}
MICROBENCH_GROUPS["explore_variants"] = []
MICROBENCH_GROUPS["explore_scaling"] = []
MICROBENCH_GROUPS["explore_threads"] = []
for _label, _config, _settings, _suffix in EXPLORE_VARIANTS:
    _flat = OPT + "explore_variant" in _settings
    if _config not in MICROBENCH_CONFIGS:
        MICROBENCH_CONFIGS[_config] = (_settings, None, False, _suffix)
    if _flat:
        MICROBENCH_INDEX_ONLY.add(_config)
    EXPLORE_SCALING[_config] = (_label, None)
    MICROBENCH_GROUPS["explore_variants"].append(_config)
    for _n in EXPLORE_SCALING_THREADS:
        _name = "explore_partitioned_t%d" % _n if _config == "baseline" else f"{_config}_t{_n}"
        MICROBENCH_CONFIGS[_name] = (dict(_settings, threads=_n), None, False, _suffix)
        if _flat:
            MICROBENCH_INDEX_ONLY.add(_name)
        EXPLORE_SCALING[_name] = (_label, _n)
        MICROBENCH_GROUPS["explore_scaling"].append(_name)
        if _flat or _config == "baseline":
            MICROBENCH_GROUPS["explore_threads"].append(_name)
    MICROBENCH_GROUPS["explore_scaling"].append(_config)
    if _flat or _config == "baseline":
        # explore_threads: the partitioned explore and the four flat variants only (no index per width)
        MICROBENCH_GROUPS["explore_threads"].append(_config)


def microbenchmarks(args):
    """One DuckPGQ route x one configuration at a time over the sweep shapes, each point repeated with a timeout.
    A configuration is a set of SET overrides and, for the index route, a CREATE INDEX WITH clause."""
    sys.stdout.reconfigure(line_buffering=True)
    scale_factor = resolve_target(args)
    ensure_update_log(scale_factor)
    points = []  # (shape, table, pairs, sources)
    if "random" in args.shapes:
        for n in args.pair_counts:
            ensure_pair_table(scale_factor, n, "random")
            points.append(("random_pairs", pair_table_name(n, "random"), n, ""))
    if "same_dst" in args.shapes:
        for n in args.pair_counts:
            ensure_pair_table(scale_factor, n, "same_dst")
            points.append(("same_dst", pair_table_name(n, "same_dst"), n, ""))
    if "multi_source" in args.shapes:
        for k in args.source_counts:
            points.append(("multi_source", ensure_multi_source_table(scale_factor, k), "", k))
    if "all_pairs" in args.shapes:
        # s sources x t destinations as a pair list (Section 3: 20 x 200; the crossover sweep: every s of a list);
        # recorded as pairs = s*t, sources = s
        for s_count in args.source_count:
            t_count = args.target_count
            ensure_pair_table(scale_factor, s_count * t_count, "all_pairs", source_count=s_count, target_count=t_count)
            points.append(("all_pairs", pair_table_name(s_count * t_count, "all_pairs", s_count, t_count),
                           s_count * t_count, s_count))
    if "grouped" in args.shapes:
        # n pairs over n / d sources with d destinations of their own each; recorded as pairs = n, sources = n / d
        for n in args.pair_counts:
            for d in args.group_destinations:
                points.append(("grouped", ensure_grouped_pair_table(scale_factor, n, d), n, n // d))
    configs = microbench_configs(args.configs)
    extra_settings = {}
    for setting in args.settings:
        name, _, value = setting.partition("=")
        if not name or not value:
            raise SystemExit(f"--set expects name=value, got {setting}")
        extra_settings[name if name.startswith(("experimental_", "duckpgq_")) or name == "threads" else OPT + name] = value
    results_dir = DATA_ROOT / "results" / sf_name(scale_factor)
    results_dir.mkdir(parents=True, exist_ok=True)
    path = results_dir / f"microbench_{sf_name(scale_factor)}_threads{args.threads}_{time.time_ns()}.csv"
    fieldnames = ["system", "config", "settings", "shape", "pairs", "sources", "repeat", "status", "query_s",
                  "reachable_count", "total_len", "threads", "timeout_s", "benchmark_notes", "repo_commit",
                  "peak_rss_mib", "strategy"]
    writer = ResultWriter(path, fieldnames)
    commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True, capture_output=True).stdout.strip()
    for route in args.routes:
        for config in configs:
            entry = MICROBENCH_CONFIGS[config]
            settings, index_with, pair_mode = entry[0], entry[1], entry[2]
            index_suffix = entry[3] if len(entry) > 3 else None
            paths = entry[4] if len(entry) > 4 else False
            if route == "build" and config in MICROBENCH_INDEX_ONLY:
                continue
            # --set: settings of the whole run, under every configuration (a configuration's own value wins)
            settings = dict(extra_settings, **settings)
            system = DuckPGQSystem(route, scale_factor, args.threads, args.timeout_s, settings=settings,
                                   index_with=index_with, multi_source_pair_mode=pair_mode, index_suffix=index_suffix,
                                   paths=paths)
            started = time.perf_counter()
            system.load(None, scale_factor)
            print(f"== duckpgq_{route} [{config}] loaded in {time.perf_counter() - started:.1f}s"
                  + (f" (index {system.index_name})" if route == "index" else ""))
            settings_text = " ".join(f"{k}={v}" for k, v in settings.items())
            if index_with:
                settings_text = f"index WITH ({index_with}) {settings_text}".strip()
            if pair_mode:
                settings_text = f"pair_mode {settings_text}".strip()
            # The larger points of a shape are not run after a timeout (timed_out_inferred) or after an error
            # (skipped_after_error: a crash or an out-of-memory kill would repeat, and the run fails at its end)
            exceeded_shapes = {}
            for shape, table, pairs, sources in points:
                if shape in exceeded_shapes:
                    writer.add({"system": system.name, "config": config, "settings": settings_text, "shape": shape,
                                "pairs": pairs, "sources": sources, "repeat": 1, "status": exceeded_shapes[shape],
                                "query_s": "", "reachable_count": "", "total_len": "", "threads": args.threads,
                                "timeout_s": args.timeout_s, "benchmark_notes": args.notes, "repo_commit": commit,
                                "peak_rss_mib": "", "strategy": ""})
                    continue
                for repeat in range(1, args.repeats + 1):
                    system.last_strategy, system.last_peak_rss_mib = "", ""
                    try:
                        elapsed, reachable, total = system.timed_table(table)
                        value, status = (reachable, total), "ok"
                    except subprocess.TimeoutExpired:
                        value, elapsed, status = None, args.timeout_s, "timed_out"
                    except RuntimeError as ex:
                        value, elapsed, status = None, 0.0, f"error: {str(ex)[:200]}"
                    writer.add({"system": system.name, "config": config, "settings": settings_text, "shape": shape,
                                "pairs": pairs, "sources": sources, "repeat": repeat, "status": status,
                                "query_s": f"{elapsed:.6f}", "reachable_count": value[0] if value else "",
                                "total_len": value[1] if value else "", "threads": args.threads,
                                "timeout_s": args.timeout_s, "benchmark_notes": args.notes, "repo_commit": commit,
                                "peak_rss_mib": system.last_peak_rss_mib, "strategy": system.last_strategy})
                    shown = f"{value[0]}/{value[1]}" if value else status
                    print(f"   {config:28s} {shape:12s} pairs={pairs!s:<7} sources={sources!s:<5} repeat {repeat}: "
                          f"{elapsed:8.3f}s {shown}")
                    if status != "ok":
                        exceeded_shapes[shape] = "timed_out_inferred" if status == "timed_out" else "skipped_after_error"
                        break
    # Every configuration must return the same answer per point
    by_point = {}
    for row in writer.rows:
        if row["status"] == "ok":
            by_point.setdefault((row["shape"], row["pairs"], row["sources"]), set()).add(
                (row["reachable_count"], row["total_len"]))
    disagreements = {k: v for k, v in by_point.items() if len(v) > 1}
    print(f"Wrote {path}")
    print("DISAGREEMENTS:" if disagreements else f"All {len(by_point)} points agree across configurations",
          disagreements if disagreements else "")
    finish_measured_run(writer.rows, disagreements, args)


def microbenchmarks_table(args):
    """One table per route and shape: configurations x points, median seconds and the ratio to the baseline."""
    rows = []
    for file in args.files:
        rows.extend(csv.DictReader(open(file)))
    for route in sorted({r["system"] for r in rows}):
        for shape, column in (("random_pairs", "pairs"), ("same_dst", "pairs"), ("multi_source", "sources"),
                              ("all_pairs", "pairs")):
            shape_rows = [r for r in rows if r["system"] == route and r["shape"] == shape]
            if not shape_rows:
                continue
            counts = sorted({int(r[column]) for r in shape_rows})
            configs = list(dict.fromkeys(r["config"] for r in shape_rows))
            sf = shape_rows[0].get("benchmark_notes", "")
            print(f"\n## {route} {shape}: median seconds (x baseline), {shape_rows[0]['threads']} threads, "
                  f"timeout {shape_rows[0]['timeout_s']} s")
            print("| config | " + " | ".join(f"{column}={c}" for c in counts) + " |")
            print("|---|" + "---|" * len(counts))

            def mean_of(config, count):
                ok = [float(r["query_s"]) for r in shape_rows
                      if r["config"] == config and int(r[column]) == count and r["status"] == "ok"]
                point = [r for r in shape_rows if r["config"] == config and int(r[column]) == count]
                return (statistics.median(ok) if ok else None), point

            for config in configs:
                cells = []
                for count in counts:
                    mean, point = mean_of(config, count)
                    base, _ = mean_of("baseline" if "baseline" in configs else configs[0], count)
                    if mean is None:
                        if any(r["status"].startswith("timed_out") for r in point):
                            cells.append(f"> {point[0]['timeout_s']} s")
                        else:
                            cells.append("error" if point else "")
                        continue
                    text = f"{mean*1000:.0f} ms" if mean < 1 else f"{mean:.2f} s"
                    if base and config != ("baseline" if "baseline" in configs else configs[0]):
                        text += f" ({mean / base:.2f}x)"
                    cells.append(text)
                print(f"| {config} | " + " | ".join(cells) + " |")


CROSSOVER_KERNELS = [("single_source_kernel", "single-source traversal"), ("multi_source_dedup", "lanes per distinct source"),
                     ("lane_per_pair", "one lane per pair")]


def strategy_working_set_mb(strategy):
    """The kernel's working memory from the strategy string: the per-source search's bytes, the MS-BFS waves' or the
    batches' working sets (whichever the run recorded), in MB"""
    for key in ("wave_grouped_working_sets_mb", "grouped_working_sets_mb", "source_search_mb"):
        match = re.search(rf"(?:^|;){key}=(\d+)", strategy or "")
        if match:
            return int(match.group(1))
    return None


def crossover_points(rows):
    """{(shape, k): {config: (median_s, working_set_mb, peak_rss_mib)}} over the ok rows of the crossover configs; k is
    the distinct source count (the pair count for random pairs, the source count for sources x destinations)"""
    points = {}
    for shape in ("random_pairs", "all_pairs"):
        for config, _ in CROSSOVER_KERNELS:
            by_k = {}
            for r in rows:
                if r["shape"] != shape or r["config"] != config or r["status"] != "ok":
                    continue
                k = int(r["pairs"]) if shape == "random_pairs" else int(r["sources"])
                by_k.setdefault(k, []).append(r)
            for k, point_rows in by_k.items():
                medians = statistics.median(float(r["query_s"]) for r in point_rows)
                sets = [strategy_working_set_mb(r.get("strategy")) for r in point_rows]
                sets = [x for x in sets if x is not None]
                peaks = [float(r["peak_rss_mib"]) for r in point_rows if r.get("peak_rss_mib")]
                points.setdefault((shape, k), {})[config] = (medians, max(sets) if sets else None,
                                                             max(peaks) if peaks else None)
    return points


def crossover_k(points, shape):
    """The k from which the single-source traversal stays slower than the best of the other two by more than 10%
    (the next k after the largest one where it is still within the margin); None when it never falls behind. The
    margin absorbs noise, and for one source every way runs the same per-source search."""
    ks = sorted(k for (point_shape, k) in points if point_shape == shape)
    last_winning = None
    for k in ks:
        kernels = points[(shape, k)]
        if "single_source_kernel" not in kernels or len(kernels) < 2:
            continue
        others = min(kernels[c][0] for c in kernels if c != "single_source_kernel")
        if kernels["single_source_kernel"][0] <= 1.1 * others:
            last_winning = k
    later = [k for k in ks if last_winning is None or k > last_winning]
    return later[0] if later and (last_winning is None or last_winning != ks[-1]) else None


def explore_scaling_table(args):
    """Ablation of the partitioned CSR: per run (benchmark notes) and point, variant x thread count as median seconds,
    then every variant's time relative to the partitioned explore of the same thread count, then every variant's
    speed-up over its own single-thread time"""
    # The steps of the matrix note "CSR ablation ..."; the probes of 17 Nov noted "explore variants ..."
    prefixes = (args.notes_prefix,) if args.notes_prefix else ("CSR ablation", "explore ")
    rows = [r for r in read_result_files_plain(args.files)
            if r["config"] in EXPLORE_SCALING and r["benchmark_notes"].startswith(prefixes)]
    for notes in sorted({r["benchmark_notes"] for r in rows}):
        run = [r for r in rows if r["benchmark_notes"] == notes]
        own = int(run[0]["threads"])
        samples, timed_out, points = {}, set(), []
        for r in run:
            label, threads = EXPLORE_SCALING[r["config"]]
            point = f"{r['pairs']} random pairs" if r["shape"] == "random_pairs" else f"{r['sources']} sources x all"
            if point not in points:
                points.append(point)
            key = (point, label, threads or own)
            if r["status"] == "ok":
                samples.setdefault(key, []).append(float(r["query_s"]))
            else:
                timed_out.add(key)
        threads = sorted({key[2] for key in list(samples) + list(timed_out)})
        labels = [label for label, _, _, _ in EXPLORE_VARIANTS if any(key[1] == label for key in list(samples) + list(timed_out))]
        reference = EXPLORE_VARIANTS[0][0]

        def median(point, label, count):
            values = samples.get((point, label, count))
            return statistics.median(values) if values else None

        def print_rows(title, cell, skip_reference=False):
            print(f"\n{title}")
            print("| variant | " + " | ".join(str(count) for count in threads) + " |")
            print("|---|" + "---|" * len(threads))
            for label in labels:
                if skip_reference and label == reference:
                    continue
                print(f"| {label} | " + " | ".join(cell(label, count) for count in threads) + " |")

        for point in points:
            print(f"\n## {notes}: {point}, index route, by thread count")

            def seconds(label, count):
                value = median(point, label, count)
                if value is None:
                    return "timeout" if (point, label, count) in timed_out else ""
                return f"{value:.3f}"

            def slower(label, count):
                value, base = median(point, label, count), median(point, reference, count)
                if value is None or base is None:
                    return ""
                return f"{value / base:.2f}x slower" if value >= base else f"{base / value:.2f}x faster"

            def speedup(label, count):
                value, single = median(point, label, count), median(point, label, 1)
                return f"{single / value:.2f}" if value is not None and single is not None else ""

            print_rows("median seconds", seconds)
            if len(labels) > 1:
                print_rows(f"relative to {reference} at the same thread count", slower, skip_reference=True)
            if 1 in threads and len(threads) > 1:
                print_rows("speed-up over the variant's own single-thread time", speedup)


def crossover_table(args):
    """Section 3 crossover: per scale factor and shape, k distinct sources x the three kernels (median, the kernel's
    working set, the process peak RSS), and the k where the single-source traversal stops being the fastest"""
    rows = [r for r in read_result_files_plain(args.files) if r["config"] in dict(CROSSOVER_KERNELS)]
    if not rows:
        return
    for sf in sorted({r["benchmark_notes"] for r in rows}):
        sf_rows = [r for r in rows if r["benchmark_notes"] == sf]
        points = crossover_points(sf_rows)
        for shape, title in (("random_pairs", "k random pairs (one destination per source)"),
                             ("all_pairs", "k sources x 200 destinations each")):
            ks = sorted(k for (point_shape, k) in points if point_shape == shape)
            if not ks:
                continue
            cross = crossover_k(points, shape)
            print(f"\n## crossover, {sf}: {title}, index route, {sf_rows[0]['threads']} threads; median s / working set MB / "
                  f"peak RSS MiB; single-source traversal stops winning at k = {cross if cross else 'never in this range'}")
            print("| k | " + " | ".join(name for _, name in CROSSOVER_KERNELS) + " |")
            print("|---|" + "---|" * len(CROSSOVER_KERNELS))
            for k in ks:
                cells = []
                for config, _ in CROSSOVER_KERNELS:
                    entry = points[(shape, k)].get(config)
                    if not entry:
                        cells.append("")
                        continue
                    median_s, working_set, peak = entry
                    time_text = f"{median_s * 1000:.0f} ms" if median_s < 1 else f"{median_s:.2f} s"
                    cells.append(f"{time_text} / {working_set if working_set is not None else '?'} MB / "
                                 f"{peak:.0f} MiB" if peak is not None else f"{time_text} / {working_set} MB")
                print(f"| {k} | " + " | ".join(cells) + " |")


def directory_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def refresh_indexes(args):
    """Brings the stored CSR indexes of one benchmark database to the format of the extension this run uses.

    A stored index is only usable by a build with the same storage format and index options. Otherwise it starts empty
    and its first reader rebuilds it from the table, in every process while the database is attached read-only (19 Nov
    2026: none of the 41 indexes stored by rc13-era builds in the six databases loaded under storage format 3, and
    CREATE INDEX IF NOT EXISTS keeps such an index). So before a matrix runs on a new build: every CSR index of the
    database is dropped, the benchmark index is created with this build, the database is checkpointed, and a new
    process with the database attached read-only must find the index loadable. The variants (undirected, partition
    geometry, row buckets) are created again by the steps that use them."""
    scale_factor = resolve_target(args)
    database = db_path(scale_factor)
    if not database.exists():
        raise SystemExit(f"Missing database {database}: run prepare first")
    load = f"LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()} "
    listed = run_duckdb(BENCH_DUCKDB, None,
                        load + f"ATTACH {sql_string(database)} AS ldbc (READ_ONLY); "
                        "SELECT 'csr_index', schema_name, index_name FROM duckdb_indexes() WHERE database_name = 'ldbc' "
                        "AND sql ILIKE '%USING CSR%' ORDER BY ALL;", quiet=True)[0]
    indexes = [line.split(",")[1:] for line in listed.splitlines() if line.startswith("csr_index,")]
    size_before = database.stat().st_size
    drops = "".join(f"DROP INDEX ldbc.{schema}.{name}; " for schema, name in indexes)
    _, seconds = run_duckdb(BENCH_DUCKDB, None,
                            load + f"SET threads={args.threads}; ATTACH {sql_string(database)} AS ldbc; {drops}"
                            f"CHECKPOINT ldbc; {create_csr_index_sql(if_not_exists=False).strip()} CHECKPOINT ldbc;",
                            quiet=True)
    stats = run_duckdb(BENCH_DUCKDB, None,
                       load + f"ATTACH {sql_string(database)} AS ldbc (READ_ONLY); SELECT 'stats', "
                       f"duckpgq_csr_index_stats('ldbc.main.person_knows_person', {sql_string(CSR_INDEX_NAME)});",
                       quiet=True)[0]
    stats_line = next((line for line in stats.splitlines() if line.startswith("stats,")), "stats,")
    print(f"{target_description(scale_factor)}: dropped {len(indexes)} CSR indexes "
          f"({', '.join(name for _, name in indexes) or 'none'}), created {CSR_INDEX_NAME} WITH ({CSR_INDEX_OPTIONS}) "
          f"in {seconds:.1f} s; file {size_before / 2**20:.0f} MiB -> {database.stat().st_size / 2**20:.0f} MiB; "
          f"stored state in a new read-only process: {stats_line.split(',', 1)[1]}")
    if not stats_line.split(",", 1)[1].strip('"').startswith("epochs=1;"):
        raise SystemExit(f"The stored index of {database} does not load with {DUCKPGQ_EXTENSION}")


def fixed_costs(args):
    """The fixed costs of every system at one scale factor: DuckDB database size, CSR index creation time and bytes
    per edge, and each baseline's fresh load time and store size (the paper's fixed-costs table)."""
    sys.stdout.reconfigure(line_buffering=True)
    scale_factor = resolve_target(args)
    configure_depth_bound(scale_factor)
    ensure_update_log(scale_factor)
    export_dir = ensure_graphdb_export(scale_factor, [pair_table_name(1024, "random")])
    results_dir = DATA_ROOT / "results" / sf_name(scale_factor)
    results_dir.mkdir(parents=True, exist_ok=True)
    path = results_dir / f"fixed_costs_{sf_name(scale_factor)}_threads{args.threads}_{time.time_ns()}.csv"
    writer = ResultWriter(path, ["system", "scale_factor", "measure", "seconds", "bytes", "edges", "bytes_per_edge",
                                 "threads", "benchmark_notes", "repo_commit"])
    commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True, capture_output=True).stdout.strip()

    def record(system, measure, seconds=None, nbytes=None, edges=None):
        row = {"system": system, "scale_factor": scale_factor, "measure": measure,
               "seconds": f"{seconds:.3f}" if seconds is not None else "",
               "bytes": nbytes if nbytes is not None else "", "edges": edges if edges is not None else "",
               "bytes_per_edge": f"{nbytes / edges:.2f}" if nbytes and edges else "", "threads": args.threads,
               "benchmark_notes": args.notes, "repo_commit": commit}
        writer.add(row)
        print(f"   {system:16s} {measure:22s} {row['seconds']:>10s} s {str(row['bytes']):>14s} B {row['bytes_per_edge']:>8s} B/edge")

    database = db_path(scale_factor)
    edges = int(run_duckdb(BENCH_DUCKDB, database, "SELECT count(*) FROM person_knows_person;", quiet=True)[0].strip().splitlines()[-1])
    record("duckdb", "database_file", nbytes=os.path.getsize(database), edges=edges)
    # CSR index: creation time (fresh) and bytes in memory, repeated
    for repeat in range(1, args.repeats + 1):
        run_duckdb(BENCH_DUCKDB, None, f"LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()} ATTACH {sql_string(database)} AS ldbc; "
                                      f"DROP INDEX IF EXISTS ldbc.{CSR_INDEX_NAME};", quiet=True)
        # Dot commands need the CLI's stdin, as the timed queries of the sweep do
        script = f"""LOAD {sql_string(DUCKPGQ_EXTENSION)};{foreign_key_setting_sql()}
SET threads={args.threads};
ATTACH {sql_string(database)} AS ldbc;
USE ldbc;
.timer on
CREATE INDEX {CSR_INDEX_NAME} ON person_knows_person USING CSR (person1id, person2id) WITH ({CSR_INDEX_OPTIONS});
.timer off
SELECT duckpgq_csr_index_size('person_knows_person', '{CSR_INDEX_NAME}');
"""
        completed = subprocess.run([str(BENCH_DUCKDB), "-unsigned", "-csv"], cwd=REPO_ROOT, text=True, input=script,
                                   capture_output=True, timeout=args.timeout_s)
        out = completed.stdout + completed.stderr
        timers = re.findall(r"Run Time \(s\): real ([0-9.]+)", out)
        size = re.search(r"edges=(\d+);bytes=(\d+)", out)
        record("duckpgq_index", f"index_build_repeat{repeat}", seconds=float(timers[-1]) if timers else None,
               nbytes=int(size.group(2)) if size else None, edges=int(size.group(1)) if size else None)
    # Baselines: fresh load (every load() rebuilds the server-side graph; the Kuzu snapshot is removed first) and size
    systems = make_systems(args, scale_factor)
    for system in systems:
        if isinstance(system, DuckPGQSystem):
            continue
        if isinstance(system, KuzuSystem):
            snapshot = kuzu_snapshot_db(scale_factor)
            shutil.rmtree(snapshot, ignore_errors=True) if snapshot.is_dir() else snapshot.unlink(missing_ok=True)
            for extra in snapshot.parent.glob(snapshot.name + ".*"):
                extra.unlink(missing_ok=True)
        started = time.perf_counter()
        system.fresh_load = True
        system.load(export_dir, scale_factor)
        load_s = time.perf_counter() - started
        store = None
        try:
            if isinstance(system, KuzuSystem):
                snapshot = kuzu_snapshot_db(scale_factor)
                store = directory_bytes(snapshot) if snapshot.is_dir() else sum(
                    f.stat().st_size for f in [snapshot] + list(snapshot.parent.glob(snapshot.name + ".*")) if f.exists())
            elif isinstance(system, MemgraphSystem):
                rows = system.run("SHOW STORAGE INFO")
                info = {r["storage info"]: str(r["value"]) for r in rows}
                text = info.get("memory_res", info.get("memory_usage", "0"))
                units = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4}
                match = re.match(r"([0-9.]+)\s*([KMGT]?i?B)?", text)
                store = int(float(match.group(1)) * units.get(match.group(2) or "B", 1)) if match else None
            elif isinstance(system, FalkorDBSystem):
                usage = system.db.connection.execute_command("GRAPH.MEMORY", "USAGE", system.graph_name)
                values = {usage[i]: usage[i + 1] for i in range(0, len(usage) - 1, 2)}
                store = int(values.get("total_graph_sz_mb", 0)) * 1024 * 1024
            elif isinstance(system, Neo4jSystem):
                system.run("CALL db.checkpoint()")  # flush the page cache so the store files hold the graph
                du = subprocess.run(["docker", "exec", "pf-neo4j", "du", "-sb", f"/data/databases/{system.database}"],
                                    text=True, capture_output=True).stdout.split()
                store = int(du[0]) if du else None
        except Exception as ex:  # noqa: BLE001
            print(f"   {system.name}: store size unavailable ({str(ex)[:80]})")
        if isinstance(system, UmbraSystem):
            # Umbra (in-memory database): the load of the edge and vertex tables, and for the system with the
            # navigational index its creation, each repeat in a new process, as the CSR index is created on a database
            # without it; no store size (the client reports none)
            load_s = system.table_load_s
        record(system.name, "load", seconds=load_s, nbytes=store, edges=system.edge_count())
        if isinstance(system, UmbraSystem) and system.with_index:
            for repeat in range(1, args.repeats + 1):
                if repeat > 1:
                    system.close()
                    system.load(export_dir, scale_factor)
                record(system.name, f"index_build_repeat{repeat}", seconds=system.index_build_s, edges=system.edge_count())
        system.close()
    print(f"Wrote {path}")


LDBC_QUERIES = ["ic13", "bi19", "bi20"]
LDBC_PARAM_SETS = 5


def ensure_ldbc_attributes(scale_factor):
    """Adds to the benchmark database what the LDBC queries need beyond person and knows: the symmetric closure of
    knows (LDBC knows is undirected and the generator stores one direction), person -> city, person -> company,
    and deterministic parameter sets: IC13 pairs from the random pair table, BI19 pairs among the most populous
    cities, BI20 the largest companies with a random person."""
    ensure_pair_table(scale_factor, 1024, "random")
    src_dir = source_dir(scale_factor)
    person_path = find_relation_path(src_dir, "Person")
    work_path = find_relation_path(src_dir, "Person_workAt_Company")
    pairs = pair_table_name(1024, "random")
    sql = f"""
CREATE TABLE IF NOT EXISTS person_knows_person_sym AS
SELECT person1id, person2id FROM person_knows_person UNION ALL SELECT person2id, person1id FROM person_knows_person;
CREATE TABLE IF NOT EXISTS person_city AS
SELECT s.id::BIGINT AS personid, s.LocationCityId::BIGINT AS cityid
FROM read_parquet({sql_string(person_path)}) s JOIN person p ON p.id = s.id ORDER BY personid;
CREATE TABLE IF NOT EXISTS person_work_at AS
SELECT DISTINCT w.PersonId::BIGINT AS personid, w.CompanyId::BIGINT AS companyid
FROM read_parquet({sql_string(work_path)}) w JOIN person p ON p.id = w.PersonId ORDER BY personid, companyid;
CREATE TABLE IF NOT EXISTS ldbc_params_ic13 AS
SELECT row_number() OVER () AS idx, a.id AS person1, b.id AS person2
FROM (SELECT * FROM {pairs} ORDER BY rowid LIMIT {LDBC_PARAM_SETS * 2}) p
JOIN person a ON a.rowid = p.src JOIN person b ON b.rowid = p.dst WHERE a.id <> b.id LIMIT {LDBC_PARAM_SETS};
CREATE TABLE IF NOT EXISTS ldbc_params_bi19 AS
WITH top AS (SELECT cityid, row_number() OVER (ORDER BY count(*) DESC, cityid) AS rank FROM person_city GROUP BY cityid)
SELECT a.rank AS idx, a.cityid AS city1, b.cityid AS city2
FROM top a JOIN top b ON b.rank = {LDBC_PARAM_SETS} + a.rank WHERE a.rank <= {LDBC_PARAM_SETS};
CREATE TABLE IF NOT EXISTS ldbc_params_bi20 AS
WITH top AS (SELECT companyid, row_number() OVER (ORDER BY count(*) DESC, companyid) AS rank FROM person_work_at GROUP BY companyid),
     persons AS (SELECT row_number() OVER () AS idx, b.id AS personid FROM (SELECT * FROM {pairs} ORDER BY rowid LIMIT {LDBC_PARAM_SETS}) p JOIN person b ON b.rowid = p.dst)
SELECT top.rank AS idx, top.companyid, persons.personid FROM top JOIN persons ON persons.idx = top.rank;
"""
    run_duckdb(BENCH_DUCKDB, db_path(scale_factor), sql, quiet=True)


def ensure_ldbc_export(scale_factor):
    """CSV exports of the attribute tables and the parameter sets next to the graph database exports"""
    ensure_ldbc_attributes(scale_factor)
    export_dir = ensure_graphdb_export(scale_factor, [])
    exports = {
        "person_city": "SELECT personid, cityid FROM person_city ORDER BY personid",
        "company": "SELECT DISTINCT companyid AS id FROM person_work_at ORDER BY id",
        "work_at": "SELECT personid, companyid FROM person_work_at ORDER BY personid, companyid",
        "params_ic13": "SELECT idx, person1, person2 FROM ldbc_params_ic13 ORDER BY idx",
        "params_bi19": "SELECT idx, city1, city2 FROM ldbc_params_bi19 ORDER BY idx",
        "params_bi20": "SELECT idx, companyid, personid FROM ldbc_params_bi20 ORDER BY idx",
    }
    sql = ""
    for name, query in exports.items():
        path = export_dir / f"{name}.csv"
        if not path.exists():
            sql += f"COPY ({query}) TO {sql_string(path)} (FORMAT CSV, HEADER);\n"
    if sql:
        print(f"Exporting {sf_name(scale_factor)} LDBC attribute tables")
        run_duckdb(BENCH_DUCKDB, db_path(scale_factor), sql, quiet=True)
    return export_dir


def read_ldbc_params(export_dir, query):
    with (export_dir / f"params_{query}.csv").open() as handle:
        return [[int(v) for v in row.values()] for row in csv.DictReader(handle)]


def system_label(system, args):
    """Result-row name: the system, with @N when N client threads split its work"""
    client_threads = getattr(args, "client_threads", 1)
    return f"{system.name}@{client_threads}" if client_threads > 1 and system.partitionable else system.name


def make_systems(args, scale_factor, symmetric=False):
    systems = []
    for name in args.systems:
        if name == "none":
            continue  # --systems none: no baseline (a DuckPGQ-only rerun of a step reuses the baselines' earlier rows)
        if name == "duckpgq_build":
            systems.append(DuckPGQSystem("build", scale_factor, args.threads, args.timeout_s, symmetric))
        elif name == "duckpgq_index":
            systems.append(DuckPGQSystem("index", scale_factor, args.threads, args.timeout_s, symmetric))
        elif name in ("duckpgq_recursive", "duckpgq_scalar"):
            systems.append(DuckPGQNativeSystem(name.split("_", 1)[1], scale_factor, args.threads, args.timeout_s))
        elif name == "kuzu":
            systems.append(KuzuSystem(args.threads))
        elif name == "memgraph":
            systems.append(MemgraphSystem(args.memgraph_uri))
        elif name == "falkordb":
            system = FalkorDBSystem(args.falkordb_host, args.falkordb_port, f"pf_{sf_name(scale_factor)}")
            system.set_timeout(args.timeout_s)
            systems.append(system)
        elif name == "neo4j":
            systems.append(Neo4jSystem(args.neo4j_uri, args.neo4j_database, args.neo4j_runtime))
        elif name == "neo4j_gds":
            systems.append(Neo4jGDSSystem(args.neo4j_uri, args.neo4j_database, args.neo4j_runtime))
        elif name in ("umbra", "umbra_navindex"):
            systems.append(UmbraSystem(name == "umbra_navindex", args.threads))
        else:
            raise SystemExit(f"unknown system {name}")
    return systems


class ResultWriter:
    """Appends rows to a CSV as they arrive (a killed run keeps what it measured)"""

    def __init__(self, path, fieldnames):
        self.path = path
        self.fieldnames = fieldnames
        self.rows = []

    def add(self, row):
        self.rows.append(row)
        with self.path.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=self.fieldnames)
            writer.writeheader()
            writer.writerows(self.rows)


def ldbc_queries(args):
    """IC13, BI19 and BI20 (hop-count variants over the undirected knows graph) on every system with a timeout"""
    sys.stdout.reconfigure(line_buffering=True)
    scale_factor = args.scale_factor
    ensure_update_log(scale_factor)
    export_dir = ensure_ldbc_export(scale_factor)
    params = {query: read_ldbc_params(export_dir, query) for query in args.queries}
    systems = make_systems(args, scale_factor, symmetric=True)
    results_dir = DATA_ROOT / "results" / sf_name(scale_factor)
    results_dir.mkdir(parents=True, exist_ok=True)
    path = results_dir / f"ldbc_queries_{sf_name(scale_factor)}_threads{args.threads}_{time.time_ns()}.csv"
    writer = ResultWriter(path, ["system", "scale_factor", "query", "param_index", "params", "repeat", "status", "query_s",
                                 "reachable_count", "total_len", "threads", "client_threads", "timeout_s", "benchmark_notes",
                                 "repo_commit"])
    commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True, capture_output=True).stdout.strip()
    for system in systems:
        print(f"== {system.name}: loading {sf_name(scale_factor)}")
        started = time.perf_counter()
        system.load(export_dir, scale_factor)
        system.load_ldbc(export_dir, scale_factor)
        print(f"   loaded in {time.perf_counter() - started:.1f}s")
        for query in args.queries:
            exceeded = False
            for param_row in params[query]:
                idx, values = param_row[0], param_row[1:]
                for repeat in range(1, args.repeats + 1):
                    if exceeded:
                        value, elapsed, status = None, 0.0, "timed_out_inferred"
                    elif isinstance(system, DuckPGQSystem):
                        try:
                            elapsed, reachable, total = getattr(system, query)(*values)
                            value, status = (reachable, total), "ok"
                        except subprocess.TimeoutExpired:
                            value, elapsed, status = None, args.timeout_s, "timed_out"
                        except RuntimeError as ex:
                            value, elapsed, status = None, 0.0, f"error: {str(ex)[:200]}"
                    else:
                        if args.client_threads > 1 and system.partitionable and query in ("bi19", "bi20"):
                            def split_query(system=system, query=query, values=values):
                                sources = getattr(system, f"{query}_sources")(values[0])
                                return run_partitioned(system, sources,
                                                       lambda w, part: getattr(w, f"{query}_from")(part, values[1]),
                                                       args.client_threads)
                            value, elapsed, status = run_with_timeout(system, split_query, args.timeout_s)
                        else:
                            value, elapsed, status = run_with_timeout(system, lambda: getattr(system, query)(*values), args.timeout_s)
                    writer.add({"system": system_label(system, args), "scale_factor": scale_factor, "query": query,
                                "param_index": idx, "params": " ".join(str(v) for v in values), "repeat": repeat,
                                "status": status, "query_s": f"{elapsed:.6f}", "reachable_count": value[0] if value else "",
                                "total_len": value[1] if value else "", "threads": args.threads,
                                "client_threads": args.client_threads, "timeout_s": args.timeout_s,
                                "benchmark_notes": args.notes, "repo_commit": commit})
                    shown = f"{value[0]}/{value[1]}" if value else status
                    print(f"   {system_label(system, args):14s} {query} params {' '.join(str(v) for v in values):28s} repeat {repeat}: {elapsed:8.3f}s {shown}")
                    if status == "timed_out":
                        exceeded = True
                        break
        system.close()
    by_point = {}
    for row in writer.rows:
        if row["status"] == "ok":
            by_point.setdefault((row["query"], row["param_index"]), set()).add((row["reachable_count"], row["total_len"]))
    disagreements = {k: v for k, v in by_point.items() if len(v) > 1}
    print(f"Wrote {path}")
    if disagreements:
        print("DISAGREEMENTS:", disagreements)
    else:
        print(f"All {len(by_point)} points agree across the systems that completed them")
    finish_measured_run(writer.rows, disagreements, args)


def ldbc_queries_table(args):
    """systems x queries: mean over the parameter sets of the median of each set's repeats, or the timeout status.
    Exit status 4 when the systems of a parameter set disagree on the answer."""
    ldbc_queries_table_body(args)
    fail_on_merged_disagreements(read_result_files(args.files), ("scale_factor", "query", "param_index"))


def ldbc_queries_table_body(args):
    rows = read_result_files(args.files)
    queries = [q for q in LDBC_QUERIES if any(r["query"] == q for r in rows)]
    systems = []
    for r in rows:
        if r["system"] not in systems:
            systems.append(r["system"])
    print(f"\n## LDBC queries (hop-count variants, undirected knows): seconds per query (median of the repeats per parameter set, mean over the sets), SF{rows[0]['scale_factor']}, "
          f"{rows[0]['threads']} threads, timeout {rows[0].get('timeout_s') or rows[0].get('budget_s')} s\n")
    print("| system | " + " | ".join(queries) + " |")
    print("|---|" + "---|" * len(queries))
    for system in systems:
        cells = []
        for query in queries:
            point = [r for r in rows if r["system"] == system and r["query"] == query]
            per_param = {}
            for r in point:
                if r["status"] == "ok":
                    per_param.setdefault(r["param_index"], []).append(float(r["query_s"]))
            if per_param and len(per_param) == len({r["param_index"] for r in point}):
                mean = statistics.mean(statistics.median(v) for v in per_param.values())
                cells.append(f"{mean*1000:.0f} ms" if mean < 1 else f"{mean:.1f} s")
            elif any(r["status"].startswith(("timed_out", "budget_exceeded")) for r in point):
                cells.append(f"> {point[0].get('timeout_s') or point[0].get('budget_s')} s")
            elif point:
                cells.append("error")
            else:
                cells.append("")
        print(f"| {system} | " + " | ".join(cells) + " |")


def main():
    parser = argparse.ArgumentParser(description="Prepare and smoke-run pathfinding benchmarks on LDBC Person knows Person data.")
    subcommands = parser.add_subparsers(dest="command", required=True)

    prepare_parser = subcommands.add_parser("prepare")
    prepare_parser.add_argument("--system", choices=SYSTEMS, default=DEFAULT_SYSTEM_NAME)
    prepare_parser.add_argument("--scale-factors", nargs="+", default=["1", "3", "10"])
    prepare_parser.add_argument(
        "--graphalytics-datasets",
        nargs="+",
        default=None,
        help=(
            "Download and materialize Graphalytics datasets instead of LDBC scale factors. "
            "Groups: core/all, small, small-extra, medium, medium-extra, large, large-extra, "
            "small-medium, medium-large, small-medium-large, all-known. "
            f"'all' remains scoped to the core set: {', '.join(GRAPHALYTICS_DEFAULT_DATASETS)}."
        ),
    )
    prepare_parser.add_argument("--threads", type=int, default=8)
    prepare_parser.add_argument(
        "--neo4j-image",
        default=NEO4J_DEFAULT_IMAGE,
        help="Official Neo4j Docker image used for --system neo4j.",
    )
    prepare_parser.add_argument("--pairs", type=int, default=1024)
    prepare_parser.add_argument("--force", action="store_true")
    prepare_parser.add_argument(
        "--force-materialize",
        action="store_true",
        help="For Graphalytics, rebuild the selected system database from existing downloads.",
    )
    prepare_parser.set_defaults(func=prepare)

    run_parser = subcommands.add_parser("run")
    run_parser.add_argument("--system", choices=SYSTEMS, default=DEFAULT_SYSTEM_NAME)
    run_parser.add_argument("--scale-factor", default=None)
    run_parser.add_argument(
        "--dataset",
        default=None,
        help="Run against a prepared Graphalytics dataset, e.g. wiki-Talk, kgs, graph500-22, cit-Patents.",
    )
    run_parser.add_argument("--threads", type=int, default=4)
    run_parser.add_argument("--neo4j-image", default=NEO4J_DEFAULT_IMAGE)
    run_parser.add_argument(
        "--neo4j-heap",
        default=NEO4J_DEFAULT_HEAP,
        help="Neo4j JVM initial and maximum heap size, for example 8G.",
    )
    run_parser.add_argument(
        "--neo4j-pagecache",
        default=NEO4J_DEFAULT_PAGECACHE,
        help="Neo4j native page cache size, for example 2G.",
    )
    run_parser.add_argument(
        "--neo4j-gds-max-concurrency",
        type=int,
        default=NEO4J_GDS_COMMUNITY_MAX_CONCURRENCY,
        help="Configured GDS concurrency limit. Community Edition is limited to 4.",
    )
    run_parser.add_argument("--pairs", type=int, default=1024)
    run_parser.add_argument(
        "--query-pattern",
        choices=QUERY_PATTERNS,
        default="point_to_point",
        help=(
            "Benchmark pattern. point_to_point uses --pair-shape; sssp generates one source "
            "with --pairs target vertices; all_pairs generates a source_count x target_count "
            "block, defaulting both counts to --pairs; graphalytics_bfs uses the official "
            "Graphalytics BFS source vertex and all target vertices."
        ),
    )
    run_parser.add_argument(
        "--source-count",
        type=int,
        default=None,
        help="For all_pairs, number of generated source vertices. Defaults to --pairs.",
    )
    run_parser.add_argument(
        "--target-count",
        type=int,
        default=None,
        help="For all_pairs, number of generated target vertices. Defaults to --pairs.",
    )
    run_parser.add_argument(
        "--pair-table",
        default=None,
        help="Override the benchmark pair table name. Defaults to benchmark_pairs_<pairs>.",
    )
    run_parser.add_argument(
        "--pair-shape",
        choices=PAIR_SHAPES,
        default="random",
        help="Generated pair table shape when --pair-table is not set.",
    )
    run_parser.add_argument("--repeats", type=int, default=1)
    run_parser.add_argument(
        "--trials",
        type=int,
        default=1,
        help="Independent SQL MATCH cache sequences. Each trial starts a new DuckDB process.",
    )
    run_parser.add_argument(
        "--system-name",
        default=None,
        help="Logical system under test recorded in result metadata. Defaults to --system.",
    )
    run_parser.add_argument(
        "--benchmark-profile",
        default="exploratory",
        help="Free-form profile recorded in result metadata, e.g. exploratory, paper, smoke.",
    )
    run_parser.add_argument("--run-label", default="", help="Optional human-readable run label recorded in metadata.")
    run_parser.add_argument("--run-id", default=None, help="Optional stable run id. Defaults to a generated id.")
    run_parser.add_argument("--notes", default="", help="Optional notes recorded in result metadata.")
    run_parser.add_argument(
        "--mode",
        choices=[
            "operator",
            "precounted_operator",
            "index_build",
            "index_operator",
            "index_operator_warm",
            "cached_operator",
            "sql_match_cache",
            "legacy_operator",
            "pushpull_operator",
            "bidirectional_operator",
            "csr",
            "scalar",
            "recursive",
            "both",
            "operators",
            "all",
            "operator_comparison",
            "index",
            "index_comparison",
        ],
        default="both",
    )
    run_parser.add_argument(
        "--amortization-points",
        type=int,
        nargs="+",
        default=[1, 2, 5, 10],
        help=(
            "Total query counts recorded by --mode sql_match_cache. The runner executes enough "
            "warm queries to reach the largest point."
        ),
    )
    run_parser.add_argument("--build-reverse-csr", action="store_true")
    run_parser.add_argument(
        "--push-pull-frontier-gate",
        type=int,
        default=2,
        help="Use pull when frontier_vertices * gate is at least the vertex count.",
    )
    run_parser.add_argument(
        "--metrics",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Enable internal operator benchmark CSV metrics. Disabled by default for clean wall-clock timing.",
    )
    run_parser.add_argument(
        "--deduplicate-pairs",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Enable exact source/destination pair deduplication inside path-finding operator batches.",
    )
    run_parser.add_argument(
        "--grouped-batches",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Grouped regular MS-BFS scheduling with bounded worker groups (the engine default; --no-grouped-batches switches it off).",
    )
    run_parser.add_argument(
        "--threads-per-batch",
        type=int,
        default=0,
        help="Maximum workers per grouped regular MS-BFS batch; <= 0 uses all query threads.",
    )
    run_parser.add_argument(
        "--max-concurrent-batches",
        type=int,
        default=0,
        help="Maximum grouped regular MS-BFS batches admitted concurrently; <= 0 derives from thread timeout.",
    )
    run_parser.add_argument(
        "--reverse-orientation-ratio",
        type=int,
        default=4,
        help="Use reverse MS-BFS for operator mode when estimated distinct_src >= ratio * estimated distinct_dst; <= 0 disables it.",
    )
    run_parser.add_argument(
        "--source-group-ratio",
        type=int,
        default=4,
        help="Use source-grouped regular MS-BFS when pair_count >= ratio * oriented distinct source count; <= 0 disables it.",
    )
    run_parser.add_argument("--recursive-max-depth", type=int, default=8)
    run_parser.add_argument("--verify", action=argparse.BooleanOptionalAction, default=True)
    run_parser.add_argument("--timeout", type=int, default=300)
    run_parser.set_defaults(func=run_benchmark)

    sweep_parser = subcommands.add_parser("sweep-graphalytics-bfs")
    sweep_parser.add_argument("--system", choices=SYSTEMS, default=DEFAULT_SYSTEM_NAME)
    sweep_parser.add_argument(
        "--datasets",
        nargs="+",
        default=["core"],
        help=(
            "Graphalytics datasets or groups to sweep. Groups: core/all, small, small-extra, medium, "
            "medium-extra, large, large-extra, small-medium, medium-large, small-medium-large, all-known. "
            "Missing prepared DBs are skipped by default."
        ),
    )
    sweep_parser.add_argument(
        "--threads",
        type=int,
        nargs="+",
        default=None,
        help="Defaults to 1 2 4 for Neo4j and 8 16 24 32 for other systems.",
    )
    sweep_parser.add_argument("--neo4j-image", default=NEO4J_DEFAULT_IMAGE)
    sweep_parser.add_argument("--neo4j-heap", default=NEO4J_DEFAULT_HEAP)
    sweep_parser.add_argument("--neo4j-pagecache", default=NEO4J_DEFAULT_PAGECACHE)
    sweep_parser.add_argument(
        "--neo4j-gds-max-concurrency",
        type=int,
        default=NEO4J_GDS_COMMUNITY_MAX_CONCURRENCY,
        help="Configured GDS concurrency limit. Community Edition is limited to 4.",
    )
    sweep_parser.add_argument("--repeats", type=int, default=3)
    sweep_parser.add_argument(
        "--trials",
        type=int,
        default=1,
        help="Independent SQL MATCH cache sequences per dataset and thread count.",
    )
    sweep_parser.add_argument(
        "--mode",
        choices=("operator", "precounted_operator", "cached_operator", "sql_match_cache"),
        default="operator",
        help=(
            "Run internal operator queries, internal cached queries, or end-to-end SQL MATCH "
            "cold/warm queries."
        ),
    )
    sweep_parser.add_argument(
        "--amortization-points",
        type=int,
        nargs="+",
        default=[1, 2, 5, 10],
        help="Total query counts recorded by --mode sql_match_cache.",
    )
    sweep_parser.add_argument(
        "--skip-missing",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Skip datasets whose selected system database has not been prepared.",
    )
    sweep_parser.add_argument(
        "--metrics",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Enable internal operator benchmark CSV metrics. Disabled by default for clean wall-clock timing.",
    )
    sweep_parser.add_argument(
        "--deduplicate-pairs",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Enable exact source/destination pair deduplication inside path-finding operator batches.",
    )
    sweep_parser.add_argument(
        "--grouped-batches",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Enable grouped regular MS-BFS scheduling with bounded worker groups.",
    )
    sweep_parser.add_argument("--threads-per-batch", type=int, default=0)
    sweep_parser.add_argument("--max-concurrent-batches", type=int, default=0)
    sweep_parser.add_argument("--reverse-orientation-ratio", type=int, default=4)
    sweep_parser.add_argument("--source-group-ratio", type=int, default=4)
    sweep_parser.add_argument("--push-pull-frontier-gate", type=int, default=2)
    sweep_parser.add_argument("--recursive-max-depth", type=int, default=64)
    sweep_parser.add_argument("--verify", action=argparse.BooleanOptionalAction, default=True)
    sweep_parser.add_argument("--timeout", type=int, default=1200)
    sweep_parser.add_argument("--system-name", default=None)
    sweep_parser.add_argument("--benchmark-profile", default="exploratory")
    sweep_parser.add_argument("--run-label", default="graphalytics-bfs-sweep")
    sweep_parser.add_argument("--run-id", default=None)
    sweep_parser.add_argument("--notes", default="")
    sweep_parser.set_defaults(func=sweep_graphalytics_bfs)

    update_parser = subcommands.add_parser("update-run", help="Query stream interleaved with committed knows updates")
    update_parser.add_argument("--scale-factor", required=True, help="as in prepare, e.g. 1, 3, 10, 0.1")
    update_parser.add_argument("--threads", type=int, default=os.cpu_count())
    update_parser.add_argument("--query-pattern", choices=["point_to_point", "sssp"], default="sssp")
    update_parser.add_argument("--pairs", type=int, default=1024)
    update_parser.add_argument("--batch-size", type=int, default=1000, help="log operations per commit")
    update_parser.add_argument("--batches", type=int, default=50)
    update_parser.add_argument("--queries-per-batch", type=int, default=1)
    update_parser.add_argument("--fold-ratio", type=float, default=CSR_INDEX_DEFAULT_FOLD_RATIO,
                               help="duckpgq_csr_index_fold_ratio for index_auto (default: the extension's default)")
    update_parser.add_argument("--configs", nargs="+", choices=UPDATE_CONFIGS, default=list(UPDATE_CONFIGS))
    update_parser.add_argument("--notes", default="")
    update_parser.add_argument("--knows-schema", choices=KNOWS_SCHEMAS, default="stored",
                               help="fk: person(id) PRIMARY KEY and both knows keys FOREIGN KEY REFERENCES person(id) "
                                    "in the working copy; plain: the table re-created the same way without them")
    update_parser.add_argument("--verify", action=argparse.BooleanOptionalAction, default=True)
    update_parser.add_argument("--timeout", type=int, default=3600)
    update_parser.set_defaults(func=run_update_benchmark)

    concurrent_parser = subcommands.add_parser("update-concurrent", help="One writer and R readers in one process")
    concurrent_parser.add_argument("--scale-factor", required=True)
    concurrent_parser.add_argument("--threads", type=int, default=os.cpu_count())
    concurrent_parser.add_argument("--readers", type=int, default=4)
    concurrent_parser.add_argument("--query-pattern", choices=["point_to_point", "sssp"], default="sssp")
    concurrent_parser.add_argument("--pairs", type=int, default=1024)
    concurrent_parser.add_argument("--batch-size", type=int, default=1000)
    concurrent_parser.add_argument("--batches", type=int, default=50)
    concurrent_parser.add_argument("--writer-pause-ms", type=int, default=0)
    concurrent_parser.add_argument("--fold-ratio", type=float, default=CSR_INDEX_DEFAULT_FOLD_RATIO,
                                   help="duckpgq_csr_index_fold_ratio of the run (default: the extension's default)")
    concurrent_parser.add_argument("--threads-per-batch", type=int, default=0, help="optional cap on workers per query")
    concurrent_parser.add_argument("--routes", choices=["both", "index", "build"], default="both",
                                   help="both runs the index query and the build-per-query in the same read transaction")
    concurrent_parser.add_argument("--notes", default="")
    concurrent_parser.add_argument("--timeout", type=int, default=7200)
    concurrent_parser.add_argument("--set", action="append", default=[], dest="settings",
                                   help="a setting name=value for every connection of the driver (repeatable)")
    concurrent_parser.add_argument("--knows-schema", choices=KNOWS_SCHEMAS, default="stored",
                                   help="as for update-run; the driver then creates the CSR index before the clock")
    concurrent_parser.add_argument("--recreate-index", action="store_true",
                                   help="drop and create the CSR index before the clock starts")
    concurrent_parser.add_argument("--tag", default="", help="a word for the output file name")
    concurrent_parser.add_argument("--no-prepare", action="store_true",
                                   help="do not touch the scale factor's database: the update log and the pair "
                                        "table must exist")
    concurrent_parser.set_defaults(func=run_update_concurrent)

    throughput_parser = subcommands.add_parser("throughput", help="Single-pair queries per second from C clients, index vs build route")
    throughput_parser.add_argument("--scale-factor", default=None)
    throughput_parser.add_argument("--dataset", default=None)
    throughput_parser.add_argument("--threads", type=int, default=os.cpu_count())
    throughput_parser.add_argument("--clients", nargs="+", type=int, default=[1, 2, 4, 8, 16, 32])
    throughput_parser.add_argument("--routes", nargs="+", choices=["index", "build"], default=["index", "build"])
    throughput_parser.add_argument("--duration-s", type=float, default=20.0, help="seconds per (route, clients) point")
    throughput_parser.add_argument("--pairs", type=int, default=1024, help="random pair table the clients draw from")
    throughput_parser.add_argument("--notes", default="")
    throughput_parser.add_argument("--timeout", type=int, default=3600)
    throughput_parser.set_defaults(func=throughput)

    throughput_table_parser = subcommands.add_parser("throughput-table", help="Print throughput CSVs as a table")
    throughput_table_parser.add_argument("files", nargs="+")
    throughput_table_parser.set_defaults(func=throughput_table)

    concurrent_table_parser = subcommands.add_parser("concurrent-table", help="Print update-concurrent CSVs as a table")
    concurrent_table_parser.add_argument("files", nargs="+")
    concurrent_table_parser.set_defaults(func=concurrent_table)

    kuzu_parser = subcommands.add_parser("update-kuzu", help="The update workload on Kuzu (sequential)")
    kuzu_parser.add_argument("--scale-factor", required=True)
    kuzu_parser.add_argument("--threads", type=int, default=os.cpu_count())
    kuzu_parser.add_argument("--query-pattern", choices=["point_to_point", "sssp"], default="sssp")
    kuzu_parser.add_argument("--pairs", type=int, default=1024)
    kuzu_parser.add_argument("--batch-size", type=int, default=1000)
    kuzu_parser.add_argument("--batches", type=int, default=50)
    kuzu_parser.add_argument("--queries-per-batch", type=int, default=1)
    kuzu_parser.add_argument("--force-load", action="store_true")
    kuzu_parser.add_argument("--notes", default="")
    kuzu_parser.set_defaults(func=run_update_kuzu)

    for name, func in (("update-memgraph", run_update_memgraph), ("update-falkordb", run_update_falkordb),
                       ("update-neo4j", run_update_neo4j)):
        gp = subcommands.add_parser(name, help=f"The update workload on {name.split('-')[1]} (sequential, Docker server)")
        gp.add_argument("--scale-factor", required=True)
        gp.add_argument("--threads", type=int, default=os.cpu_count(), help="recorded only; the server's own setting applies")
        gp.add_argument("--query-pattern", choices=["point_to_point", "sssp"], default="sssp")
        gp.add_argument("--pairs", type=int, default=1024)
        gp.add_argument("--batch-size", type=int, default=1000)
        gp.add_argument("--batches", type=int, default=50)
        gp.add_argument("--queries-per-batch", type=int, default=1)
        gp.add_argument("--check-counts", action="store_true", help="verify the edge count after every batch")
        gp.add_argument("--notes", default="")
        if name == "update-memgraph":
            gp.add_argument("--uri", default="bolt://localhost:7687")
        elif name == "update-neo4j":
            gp.add_argument("--uri", default="bolt://localhost:7688")
            gp.add_argument("--database", default="pathfinding")
            gp.add_argument("--runtime", default="parallel", help="Cypher runtime: parallel (Enterprise), pipelined, or ''")
        else:
            gp.add_argument("--host", default="localhost")
            gp.add_argument("--port", type=int, default=6379)
        gp.set_defaults(func=func)

    sweep_pairs_parser = subcommands.add_parser("sweep-pairs", help="Pair-count and source-count sweep across systems")
    sweep_pairs_parser.add_argument("--scale-factor", default=None, help="LDBC scale factor")
    sweep_pairs_parser.add_argument("--dataset", default=None, help="Graphalytics dataset instead of an LDBC scale factor (prepare --graphalytics-datasets first)")
    sweep_pairs_parser.add_argument("--threads", type=int, default=os.cpu_count())
    sweep_pairs_parser.add_argument("--systems", nargs="+",
                                    default=["duckpgq_build", "duckpgq_index", "kuzu", "memgraph", "falkordb", "neo4j",
                                             "neo4j_gds"])
    sweep_pairs_parser.add_argument("--pair-counts", nargs="*", type=int, default=SWEEP_PAIR_COUNTS)
    sweep_pairs_parser.add_argument("--source-counts", nargs="*", type=int, default=SWEEP_SOURCE_COUNTS)
    sweep_pairs_parser.add_argument("--repeats", type=int, default=3)
    sweep_pairs_parser.add_argument("--timeout-s", "--timeout-s", type=float, default=600, help="per-query timeout; a timed-out point is recorded")
    sweep_pairs_parser.add_argument("--client-threads", type=int, default=1,
                                    help="split pair and source lists over this many connections for Memgraph, FalkorDB, Kuzu")
    sweep_pairs_parser.add_argument("--max-pairs", type=int, default=500_000_000,
                                    help="sources x all points above this many pairs are recorded as not run for the DuckPGQ pair-list formulation (pair_mode); per-source systems and the reach mode run every point")
    sweep_pairs_parser.add_argument("--memgraph-uri", default="bolt://localhost:7687")
    sweep_pairs_parser.add_argument("--neo4j-uri", default="bolt://localhost:7688")
    sweep_pairs_parser.add_argument("--neo4j-database", default="pathfinding")
    sweep_pairs_parser.add_argument("--neo4j-runtime", default="parallel")
    sweep_pairs_parser.add_argument("--falkordb-host", default="localhost")
    sweep_pairs_parser.add_argument("--falkordb-port", type=int, default=6379)
    sweep_pairs_parser.add_argument("--expected-errors", nargs="*", default=[],
                                    help="systems or configurations whose error rows are known and do not fail the run (they are still "
                                          "listed); every other error row ends the run with exit status 3")
    sweep_pairs_parser.add_argument("--notes", default="")
    sweep_pairs_parser.set_defaults(func=sweep_pairs)

    microbench_parser = subcommands.add_parser("microbench", aliases=["ablation"], help="Microbenchmarks: DuckPGQ routes with one mechanism switched off at a time")
    microbench_parser.add_argument("--scale-factor", default=None, help="LDBC scale factor")
    microbench_parser.add_argument("--dataset", default=None, help="Graphalytics dataset instead of an LDBC scale factor (prepare --graphalytics-datasets first)")
    microbench_parser.add_argument("--threads", type=int, default=os.cpu_count())
    microbench_parser.add_argument("--routes", nargs="+", choices=["build", "index"], default=["build", "index"])
    microbench_parser.add_argument("--configs", nargs="+", default=["all"],
                                 help=f"config names or groups {', '.join(MICROBENCH_GROUPS)}; configs: {', '.join(MICROBENCH_CONFIGS)}")
    microbench_parser.add_argument("--group-destinations", nargs="+", type=int, default=[4],
                                   help="grouped shape: destinations per source (several values give one point each)")
    microbench_parser.add_argument("--shapes", nargs="+", choices=["random", "same_dst", "multi_source", "all_pairs", "grouped"],
                                 default=["random", "same_dst", "multi_source"])
    microbench_parser.add_argument("--source-count", nargs="+", type=int, default=[20],
                                   help="all_pairs shape: sources (several values give one point each)")
    microbench_parser.add_argument("--target-count", type=int, default=200, help="all_pairs shape: destinations per source")
    microbench_parser.add_argument("--pair-counts", nargs="*", type=int, default=[1, 128, 1024, 65536])
    microbench_parser.add_argument("--source-counts", nargs="*", type=int, default=[1, 128, 1024])
    microbench_parser.add_argument("--repeats", type=int, default=3)
    microbench_parser.add_argument("--timeout-s", type=float, default=600)
    microbench_parser.add_argument("--set", action="append", default=[], dest="settings",
                                   help="a setting name=value under every configuration of the run (repeatable); a "
                                        "name without a prefix is an experimental_path_finding_operator_ setting")
    microbench_parser.add_argument("--expected-errors", nargs="*", default=[],
                                   help="systems or configurations whose error rows are known and do not fail the run (they are still "
                                          "listed); every other error row ends the run with exit status 3")
    microbench_parser.add_argument("--notes", default="")
    microbench_parser.set_defaults(func=microbenchmarks)

    microbench_table_parser = subcommands.add_parser("microbench-table", aliases=["ablation-table"], help="Print microbenchmark CSVs as tables")

    refresh_parser = subcommands.add_parser("refresh-indexes", help="Drop every stored CSR index of a database and create the benchmark index with this build")
    refresh_parser.add_argument("--scale-factor", default=None, help="LDBC scale factor")
    refresh_parser.add_argument("--dataset", default=None, help="Graphalytics dataset instead of an LDBC scale factor")
    refresh_parser.add_argument("--threads", type=int, default=os.cpu_count())
    refresh_parser.set_defaults(func=refresh_indexes)

    fixed_parser = subcommands.add_parser("fixed-costs", help="Database size, index build time and bytes per edge, baseline load times and store sizes")
    fixed_parser.add_argument("--scale-factor", default=None, help="LDBC scale factor")
    fixed_parser.add_argument("--dataset", default=None, help="Graphalytics dataset instead of an LDBC scale factor (prepare --graphalytics-datasets first)")
    fixed_parser.add_argument("--threads", type=int, default=os.cpu_count())
    fixed_parser.add_argument("--repeats", type=int, default=3, help="index build repeats")
    fixed_parser.add_argument("--systems", nargs="+", default=["kuzu", "memgraph", "falkordb", "neo4j"])
    fixed_parser.add_argument("--timeout-s", type=float, default=600)
    fixed_parser.add_argument("--client-threads", type=int, default=1)
    fixed_parser.add_argument("--memgraph-uri", default="bolt://localhost:7687")
    fixed_parser.add_argument("--neo4j-uri", default="bolt://localhost:7688")
    fixed_parser.add_argument("--neo4j-database", default="pathfinding")
    fixed_parser.add_argument("--neo4j-runtime", default="parallel")
    fixed_parser.add_argument("--falkordb-host", default="localhost")
    fixed_parser.add_argument("--falkordb-port", type=int, default=6379)
    fixed_parser.add_argument("--notes", default="")
    fixed_parser.set_defaults(func=fixed_costs)
    microbench_table_parser.add_argument("files", nargs="+")
    microbench_table_parser.set_defaults(func=microbenchmarks_table)
    crossover_table_parser = subcommands.add_parser("crossover-table", help="Print the Section 3 crossover microbenchmark as tables")
    crossover_table_parser.add_argument("files", nargs="+")
    crossover_table_parser.set_defaults(func=crossover_table)
    explore_table_parser = subcommands.add_parser("explore-scaling-table", help="Print the explore-variant ablation (variants x thread counts) as tables")
    explore_table_parser.add_argument("files", nargs="+")
    explore_table_parser.add_argument("--notes-prefix", default=None, help="only runs whose notes start with this (the matrix steps: 'CSR ablation')")
    explore_table_parser.set_defaults(func=explore_scaling_table)

    table_parser = subcommands.add_parser("sweep-pairs-table", help="Print sweep-pairs CSVs as tables")
    table_parser.add_argument("files", nargs="+")
    table_parser.set_defaults(func=sweep_pairs_table)

    ldbc_parser = subcommands.add_parser("ldbc-queries", help="LDBC IC13, BI19, BI20 (hop-count variants) across systems")
    ldbc_parser.add_argument("--scale-factor", required=True)
    ldbc_parser.add_argument("--threads", type=int, default=os.cpu_count())
    ldbc_parser.add_argument("--systems", nargs="+",
                             default=["duckpgq_build", "duckpgq_index", "kuzu", "memgraph", "falkordb", "neo4j", "neo4j_gds"])
    ldbc_parser.add_argument("--queries", nargs="+", default=LDBC_QUERIES)
    ldbc_parser.add_argument("--repeats", type=int, default=3)
    ldbc_parser.add_argument("--timeout-s", "--timeout-s", type=float, default=600)
    ldbc_parser.add_argument("--client-threads", type=int, default=1,
                             help="split BI19/BI20 sources over this many connections for Memgraph, FalkorDB, Kuzu")
    ldbc_parser.add_argument("--memgraph-uri", default="bolt://localhost:7687")
    ldbc_parser.add_argument("--neo4j-uri", default="bolt://localhost:7688")
    ldbc_parser.add_argument("--neo4j-database", default="pathfinding")
    ldbc_parser.add_argument("--neo4j-runtime", default="parallel")
    ldbc_parser.add_argument("--falkordb-host", default="localhost")
    ldbc_parser.add_argument("--falkordb-port", type=int, default=6379)
    ldbc_parser.add_argument("--expected-errors", nargs="*", default=[],
                             help="systems or configurations whose error rows are known and do not fail the run (they are still "
                                          "listed); every other error row ends the run with exit status 3")
    ldbc_parser.add_argument("--notes", default="")
    ldbc_parser.set_defaults(func=ldbc_queries)

    ldbc_table_parser = subcommands.add_parser("ldbc-queries-table", help="Print ldbc-queries CSVs as a table")
    ldbc_table_parser.add_argument("files", nargs="+")
    ldbc_table_parser.set_defaults(func=ldbc_queries_table)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
