#!/usr/bin/env python3
"""Figures and LaTeX tables of the paper from the sweep's result files.

File selection is by STEP (rule of 16 Dec 2026): "one value per point: figures and tables that compare systems take
the sweep step's file; an ablation compares configurations inside one step's file". Every step of repro/run_all.sh
writes a log <step>.out that ends in "Wrote <path>.csv"; the script reads those lines (matched by file name, the path
prefix is the sweep machine's) and each output names the steps it takes its numbers from. A results folder holds
files of earlier runs and of later steps with the same name patterns (the LadybugDB steps write fixed_costs_*.csv,
the foreign_key subset writes update_sssp_*.csv and concurrent_sssp_*_fk_*.csv), so "the newest file per pattern" is
used only when no step log is found; the mode is printed, and so are the step and the file behind every output.

Environment:
  DUCKPGQ_RESULTS_DIR   results folder (default data/ldbc-pathfinding/results; repro/results for an archive)
  DUCKPGQ_LOGS_DIR      step logs (default: logs/ beside the results folder, then repro/logs of the checkout)
  DUCKPGQ_TOPUP_DIRS    top-up folders, separated by ':' (steps.log, <step>.out, results/<step>__<file>.csv); a
                        top-up step replaces the step of the same name in the logs and may add new steps
  DUCKPGQ_FIGURES_DIR, DUCKPGQ_TABLES_DIR   outputs (default paper/figures, paper/tables)
  DUCKPGQ_PREVIEW_DIR   PNG previews; DUCKPGQ_EXTRA_DIR   the diagnostic figures and earlier table layouts
  DUCKPGQ_FOLD_RATIO    fold ratio in the concurrent file names when falling back to patterns (default 0.001)

A cell whose input is not there is written as "--" and reported on stdout under "MISSING"; nothing is taken from
another step or an earlier run to fill it. Colours follow the entity (one colour per system across every figure),
six categorical slots in the validated order of the data-viz palette; the three slots with low contrast on the
light surface get direct labels at the line ends (relief rule).
"""
import csv
import os
import re
import statistics
import sys
import textwrap
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
RESULTS = Path(os.environ.get("DUCKPGQ_RESULTS_DIR", str(REPO / "data" / "ldbc-pathfinding" / "results")))
FIGURES = Path(os.environ.get("DUCKPGQ_FIGURES_DIR", str(REPO / "paper" / "figures")))
SCALE_FACTORS = ["10", "100", "300"]
# The fold ratio of the main concurrent runs as it appears in their file names (_fold0.001_): the extension's default
# since 18 Nov 2026. Archives of earlier freezes (rc13 and before) ran at a tenth: DUCKPGQ_FOLD_RATIO=0.1 plots those
DEFAULT_FOLD_RATIO = os.environ.get("DUCKPGQ_FOLD_RATIO", "0.001")
TIMEOUT_S = 600.0

# Entity colours (validated categorical slots 1..6, light mode) and display names
SYSTEMS = [
    ("duckpgq_index", "DuckPGQ index", "#2a78d6"),
    ("duckpgq_build", "DuckPGQ build", "#eb6834"),
    ("neo4j", "Neo4j", "#1baf7a"),
    ("kuzu", "Kuzu", "#eda100"),
    ("falkordb", "FalkorDB", "#e87ba4"),
    ("memgraph", "Memgraph", "#008300"),
]
COLOR = {key: color for key, _, color in SYSTEMS}
SURFACE, INK, INK2, MUTED, GRID, AXIS = "#fcfcfb", "#0b0b0b", "#52514e", "#898781", "#e1e0d9", "#c3c2b7"

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.size": 8,
    "axes.edgecolor": AXIS,
    "axes.labelcolor": INK2,
    "xtick.color": MUTED,
    "ytick.color": MUTED,
    "axes.titlecolor": INK,
    "axes.titlesize": 9,
    "axes.facecolor": SURFACE,
    "figure.facecolor": SURFACE,
    "savefig.facecolor": SURFACE,
    "grid.color": GRID,
    "grid.linewidth": 0.5,
    "axes.grid": True,
    "axes.axisbelow": True,
    "legend.frameon": False,
    "legend.fontsize": 7.5,
})


# ---------------------------------------------------------------------------------------------------------------
# Selection of result files by step

def results_dir(sf):
    """sf is an LDBC scale factor ("10") or a results directory ("graphalytics_cit_Patents")"""
    return RESULTS / (f"sf{sf}" if sf.replace(".", "").isdigit() else sf)


def logs_dir():
    if os.environ.get("DUCKPGQ_LOGS_DIR"):
        return Path(os.environ["DUCKPGQ_LOGS_DIR"]).expanduser()
    for candidate in (RESULTS.parent / "logs", REPO / "repro" / "logs"):
        if candidate.is_dir():
            return candidate
    return None


def wrote_line(log):
    """(results directory name, file name) of the last "Wrote <path>.csv" line of a step log, or None"""
    found = None
    with open(log, errors="replace") as handle:
        for line in handle:
            match = re.match(r"^Wrote (\S+\.csv)\s*$", line)
            if match:
                found = match.group(1)
    if not found:
        return None
    parts = found.replace("\\", "/").split("/")
    return (parts[-2] if len(parts) > 1 else ""), parts[-1]


def build_step_index():
    """{step: {"path", "directory", "origin"}} from the step logs and the top-up folders, and the notes to print"""
    steps, notes = {}, []
    logs = logs_dir()
    if logs is not None:
        unfinished, unresolved = [], []
        for log in sorted(logs.glob("*.out")):
            step = log.stem
            wrote = wrote_line(log)
            if wrote is None:
                continue
            if not (logs / f"{step}.done").is_file():
                unfinished.append(step)
                continue
            directory, name = wrote
            path = RESULTS / directory / name
            if not path.is_file():
                others = sorted(RESULTS.glob(f"*/{name}"))
                if not others:
                    unresolved.append(f"{step} ({directory}/{name})")
                    continue
                path, directory = others[0], others[0].parent.name
            steps[step] = {"path": path, "directory": directory, "origin": f"logs {logs}"}
        if unfinished:
            notes.append(f"steps with a result line and no .done marker, not used: {', '.join(unfinished)}")
        if unresolved:
            notes.append(f"steps whose result file is not under {RESULTS}, not used: {', '.join(unresolved)}")
    for entry in filter(None, os.environ.get("DUCKPGQ_TOPUP_DIRS", "").split(":")):
        topup = Path(entry).expanduser()
        if not topup.is_dir():
            notes.append(f"top-up folder {topup} does not exist")
            continue
        exits = {}
        if (topup / "steps.log").is_file():
            for line in (topup / "steps.log").read_text().splitlines():
                match = re.match(r"^(\S+) exit=(-?\d+)", line)
                if match:
                    exits[match.group(1)] = int(match.group(2))
        for log in sorted(topup.glob("*.out")):
            step = log.stem
            if exits.get(step, 0) != 0:
                notes.append(f"top-up step {step} exited with {exits[step]}"
                             f"{' (stopped at its time limit)' if exits[step] == 124 else ''}, not used")
                continue
            wrote = wrote_line(log)
            if wrote is None:
                continue
            directory, name = wrote
            path = topup / "results" / f"{step}__{name}"
            if not path.is_file():
                notes.append(f"top-up step {step}: {path} is not there, not used")
                continue
            if step in steps:
                notes.append(f"top-up replaces step {step}: {path.name} instead of {steps[step]['path'].name}")
            steps[step] = {"path": path, "directory": directory, "origin": f"top-up {topup}"}
    return steps, notes


STEPS, STEP_NOTES = build_step_index()
STEP_MODE = bool(STEPS)
CURRENT_OUTPUT = [None]
USED = defaultdict(list)       # output -> ["step: file", ...] in the order of use
MISSING = defaultdict(list)    # output -> [what is not in the inputs, ...]
FAILED = []


def note_use(step, path):
    """Record (and print once per output) the step and the file a number of the current output comes from"""
    try:
        shown = Path(path).resolve().relative_to(RESULTS.resolve().parent)
    except ValueError:
        shown = path
    line = f"{step or 'newest file of its pattern'}: {shown}"
    if line not in USED[CURRENT_OUTPUT[0]]:
        USED[CURRENT_OUTPUT[0]].append(line)
        print(f"   uses {line}")


def note_missing(text):
    if text not in MISSING[CURRENT_OUTPUT[0]]:
        MISSING[CURRENT_OUTPUT[0]].append(text)
        print(f"   MISSING {text}")


def note(text):
    print(f"   note: {text}")


def steps_in(directory, regex):
    """[(step, path)] of the steps that wrote into a results directory and whose name matches, by name"""
    return sorted((step, entry["path"]) for step, entry in STEPS.items()
                  if entry["directory"] == directory and re.search(regex, step))


def first_row_notes(path):
    with open(path) as handle:
        row = next(csv.DictReader(handle), None)
    return (row or {}).get("benchmark_notes") or ""


def pick(sf, step_regex, pattern, notes=None, what=None, quiet=False):
    """One result file of a results directory: (step, path), or (None, None) and a MISSING line.
    Step mode: the one step that wrote into the directory and whose name matches step_regex.
    Pattern mode: the newest file of the pattern, among those whose benchmark notes start with `notes` when given."""
    directory = results_dir(sf)
    if STEP_MODE:
        found = steps_in(directory.name, step_regex)
        if len(found) > 1:
            note(f"{len(found)} steps match {step_regex} in {directory.name}: {', '.join(s for s, _ in found)}; "
                 f"taking {found[0][0]}")
        if found:
            note_use(*found[0])
            return found[0]
    else:
        files = newest_files(directory, pattern)
        if notes is not None:
            files = [f for f in files if first_row_notes(f).startswith(notes)]
        if files:
            note_use(None, files[-1])
            return None, files[-1]
    if not quiet:
        note_missing(what or f"no step {step_regex} in {directory.name}")
    return None, None


def family(sf, step_regex, pattern, exclude=None):
    """Several result files of a results directory, [(step, path)].
    Step mode: every step that wrote into the directory and whose name matches, by step name.
    Pattern mode: every file of the pattern, oldest first (step is None); `exclude` drops file names."""
    directory = results_dir(sf)
    if STEP_MODE:
        return steps_in(directory.name, step_regex)
    return [(None, path) for path in newest_files(directory, pattern) if not (exclude and re.search(exclude, path.name))]


def read_rows(path):
    with open(path) as handle:
        return list(csv.DictReader(handle))


# Points that ran out of memory and that the harness wrote as timed_out / timed_out_inferred (NOTES.txt of the run of
# 8 to 16 Dec 2026): (results directory, row label) -> the (shape, count) at which the server was killed. Every
# point of that label without a completed repeat from there on, in the order of the file, is "oom".
OUT_OF_MEMORY_FROM = {("graphalytics_datagen_7_7_zf", "memgraph@32"): ("random_pairs", 128)}

# Which step of a family is read first; a point that an earlier step has is not taken from a later one
# one_pair_<graph>[_ladybug]: the one-pair point measured again with the first pair of the sample that has a path
# (16 Dec); those steps hold only that point and are read first, so every system's one-pair value is of that run
SWEEP_STEP_ORDER = [r"^one_pair_", r"^sweep_pairs_(?!.*(_client32|_ladybug|_umbra)).*$", r"^sweep_pairs_.*_client32$",
                    r"^sweep_pairs_(?!.*_client32).*_ladybug$", r"^sweep_pairs_.*_client32_ladybug$",
                    r"^sweep_pairs_.*_umbra(_navindex)?$", r"^native_baselines_"]
LDBC_STEP_ORDER = [r"^ldbc_queries_(?!.*(_client32|_ladybug)).*$", r"^ldbc_queries_.*_client32$",
                   r"^ldbc_queries_(?!.*_client32).*_ladybug$", r"^ldbc_queries_.*_client32_ladybug$"]
FAMILIES = {"sweep_pairs": (r"^(sweep_pairs|native_baselines|one_pair)_", SWEEP_STEP_ORDER),
            "ldbc_queries": (r"^ldbc_queries_", LDBC_STEP_ORDER)}
LOAD_CACHE = {}
LOAD_REPORTED = set()


def summarise(rows):
    """One point from the repeats of a (system, shape or query, count or parameter) group"""
    ok = [float(r["query_s"]) for r in rows if r["status"] == "ok"]
    if ok:
        reached = [float(r["reachable_count"]) for r in rows if r["status"] == "ok" and r.get("reachable_count")]
        # "mean" is the summary every figure and table plots: the median of the repeats (decided 29 Oct, a
        # baseline's first repeat is often cold); the arithmetic mean stays available as "arith_mean"
        return {"mean": statistics.median(ok), "median": statistics.median(ok), "arith_mean": statistics.mean(ok),
                "status": "ok", "reachable": statistics.mean(reached) if reached else None}
    if any(r["status"].startswith(("timed_out", "budget_exceeded")) for r in rows):
        return {"mean": None, "status": "exceeded"}
    if any(r["status"].startswith("exceeds_pair_limit") for r in rows):
        return {"mean": None, "status": "not_run"}
    return {"mean": None, "status": "error"}


def file_points(prefix, path, directory):
    """The points of one sweep or LDBC file, in the order of the file, with the out-of-memory rows marked"""
    groups = {}
    for row in read_rows(path):
        if prefix == "sweep_pairs":
            count = row["pairs"] if row["shape"] == "random_pairs" else row["sources"]
            key = (row["system"], row["shape"], int(count))
        else:
            key = (row["system"], row["query"], int(row["param_index"]))
        groups.setdefault(key, []).append(row)
    points = {key: summarise(rows) for key, rows in groups.items()}
    for (oom_directory, label), start in OUT_OF_MEMORY_FROM.items():
        if oom_directory != directory or prefix != "sweep_pairs":
            continue
        reached = False
        for key in groups:
            if key[0] != label:
                continue
            reached = reached or (key[1], key[2]) == start
            if reached and points[key]["status"] != "ok":
                points[key] = {"mean": None, "status": "oom"}
    if prefix == "sweep_pairs":
        # The one-pair point of a sample whose first pair has no path timed a search that ends empty (SF100 and
        # wiki-Talk in the sweep of 8 Dec); it is not a point of the one-pair series until the rerun is in
        for key, point in points.items():
            if key[1] == "random_pairs" and key[2] == 1 and point["status"] == "ok" and point["reachable"] == 0:
                points[key] = {"mean": None, "status": "no_path"}
    return points


def load(prefix, sf, one_pair=True):
    """{(system, shape_or_query, count_or_param): {"mean": s, "status": ok|exceeded|not_run|oom|no_path|error}}

    Step mode: the files of the sweep (or LDBC) steps of the graph, the sweep step first, then the 32-connection
    step, the LadybugDB steps and the native baselines; a point is taken from the first step that has it, so that
    DuckPGQ's rows are the sweep step's and not those a later step measured again beside its own systems.
    Pattern mode (no step logs): every file of the pattern, the newest file wins per point.
    one_pair=False: the caller does not read the one-pair point, so its absence is not reported as missing."""
    directory = results_dir(sf)
    if (prefix, directory.name) in LOAD_CACHE:
        points, uses, empty = LOAD_CACHE[(prefix, directory.name)]
        for use in uses:
            note_use(*use)
        if empty and one_pair:
            note_missing(empty)
        return points
    step_regex, order = FAMILIES[prefix]
    # The run's start time is the last field of the file name; modification times change with every copy or checkout
    files = family(sf, step_regex, f"{prefix}_*.csv")
    if STEP_MODE:
        rank = lambda step: next((i for i, regex in enumerate(order) if re.search(regex, step)), len(order))
        files.sort(key=lambda item: (rank(item[0]), item[0]))
    points, source, uses, messages = {}, {}, [], []
    for step, path in files:
        uses.append((step, path))
        skipped = defaultdict(int)
        for key, point in file_points(prefix, path, directory.name).items():
            if STEP_MODE and key in points and not (points[key]["status"] == "no_path" and point["status"] == "ok"):
                skipped[(key[0], source[key])] += 1
                continue
            points[key], source[key] = point, step
        for (label, owner), count in sorted(skipped.items()):
            messages.append(f"{directory.name}: {count} points of {label} in {step} not used, {owner} has them")
    for label in sorted({key[0] for key, point in points.items() if point["status"] == "oom"}):
        counts = sorted({(key[1], key[2]) for key, point in points.items() if key[0] == label and point["status"] == "oom"})
        messages.append(f"{directory.name}: {label} out of memory (written as timed out by the harness) at "
                        + ", ".join(f"{shape} {count}" for shape, count in counts))
    empty = sorted({key[0] for key, point in points.items() if point["status"] == "no_path"})
    if empty:
        empty = (f"{directory.name}: the one-pair point has no path (reachable_count 0) in the rows of all "
                 f"{len(empty)} systems that have it; left out until the one-pair rerun is in" if
                 len(empty) == len({key[0] for key in points if key[1] == "random_pairs" and key[2] == 1}) else
                 f"{directory.name}: the one-pair point has no path (reachable_count 0) for {', '.join(empty)}; "
                 f"left out until the one-pair rerun is in")
    LOAD_CACHE[(prefix, directory.name)] = (points, uses, empty)
    for use in uses:
        note_use(*use)
    for message in messages:
        if message not in LOAD_REPORTED:
            LOAD_REPORTED.add(message)
            note(message)
    if empty and one_pair:
        note_missing(empty)
    return points


def best_path(points, system, shape, count):
    """The system's row with 32 client connections when it exists for this point, else the single-query row"""
    for label in (f"{system}@32", system):
        if (label, shape, count) in points:
            return points[(label, shape, count)]
    return None


def style_axes(ax):
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.tick_params(length=0)


def count_label(count):
    return f"{count // 1024}k" if count >= 1024 else str(count)


def direct_labels(ax, positions, x_right, factor=2.6):
    """Series names beside the right edge of the panel at the height of each line's last point, pushed apart on the
    log axis when they would collide and kept below the top of the axis"""
    positions.sort()
    placed = []
    for y, x, name, color in positions:
        placed.append(y if not placed or y / placed[-1] >= factor else placed[-1] * factor)
    top = ax.get_ylim()[1] / 1.6
    if placed and placed[-1] > top:
        shift = placed[-1] / top
        placed = [yy / shift for yy in placed]
    for (y, x, name, color), yy in zip(positions, placed):
        ax.annotate(name, (x_right, yy), xytext=(4, 0), textcoords="offset points", color=color, fontsize=6.5,
                    va="center", ha="left", annotation_clip=False)


def series_legend(fig, systems, ncol, y=-0.04, marker="o", linewidth=1.6, timed_out=True):
    handles = [Line2D([], [], color=c, linewidth=linewidth, marker=marker, markersize=3.6, markeredgecolor=SURFACE)
               for _, _, c in systems]
    labels = [n for _, n, _ in systems]
    if timed_out:
        handles.append(Line2D([], [], linestyle="none", marker="^", markersize=5, markerfacecolor=SURFACE, markeredgecolor=INK2))
        labels.append("timed out")
    fig.legend(handles, labels, loc="lower center", ncol=ncol, bbox_to_anchor=(0.5, y), handlelength=2.4, columnspacing=1.2)


OURS = ("duckpgq_index", "duckpgq_build")


def emphasis(system):
    """(linewidth, alpha, zorder): our two routes at full weight, the baselines muted behind them"""
    return (2.0, 1.0, 5) if system in OURS else (1.2, 0.6, 3)


def plot_series(ax, xs, ys, exceeded_x, color, linestyle="-", linewidth=1.6, alpha=1.0, hollow=True, zorder=3):
    if xs:
        ax.plot(xs, ys, color=color, linewidth=linewidth, linestyle=linestyle, marker="o", markersize=3.6,
                markeredgecolor=SURFACE, markeredgewidth=0.8, zorder=zorder, alpha=alpha)
    if exceeded_x:
        ax.plot(exceeded_x, [TIMEOUT_S] * len(exceeded_x), linestyle="none", marker="^", markersize=5,
                markerfacecolor=SURFACE if hollow else color, markeredgecolor=color, markeredgewidth=1.2,
                zorder=zorder + 1, alpha=alpha)


# The line charts show our two routes and the two strongest baselines of each shape; every system is in the tables
SPARSE = {
    "random_pairs": ("duckpgq_index", "duckpgq_build", "neo4j", "kuzu"),
    "multi_source": ("duckpgq_index", "duckpgq_build", "kuzu", "memgraph"),
}


def without_build(entries):
    """The throughput and scaling figures show one DuckPGQ line; the build route is in the tables."""
    return [entry for entry in entries if entry[0] != "duckpgq_build"]


def sparse_systems(*shapes):
    keys = [key for shape in shapes for key in SPARSE[shape]]
    return [entry for entry in SYSTEMS if entry[0] in keys]


def sweep_figure(shape, xlabel, filename, title):
    systems = sparse_systems(shape)
    fig, axes = plt.subplots(1, 3, figsize=(7.2, 2.6), sharey=True)
    for ax, sf in zip(axes, SCALE_FACTORS):
        points = load("sweep_pairs", sf)
        counts = sorted({k[2] for k in points if k[1] == shape})
        ax.set_xscale("log", base=2)
        ax.set_yscale("log")
        ax.axhline(TIMEOUT_S, color=AXIS, linewidth=0.6)
        ax.text(counts[0], TIMEOUT_S * 1.25, "600 s timeout", color=MUTED, fontsize=6.5, va="bottom")
        label_positions = []
        for system, name, color in systems:
            xs, ys, exceeded_x = [], [], []
            for count in counts:
                point = best_path(points, system, shape, count)
                if point is None:
                    continue
                if point["status"] == "ok":
                    xs.append(count)
                    ys.append(point["mean"])
                elif point["status"] == "exceeded":
                    exceeded_x.append(count)
            linewidth, alpha, zorder = emphasis(system)
            plot_series(ax, xs, ys, exceeded_x, color, linewidth=linewidth, alpha=alpha, zorder=zorder)
            if xs:
                label_positions.append((ys[-1], xs[-1], name, color))
        ax.set_ylim(0.001, 3000)
        if sf == SCALE_FACTORS[-1]:
            direct_labels(ax, label_positions, max(counts) * 1.3)
        ax.set_title(f"LDBC SF{sf}", loc="left")
        ax.set_xticks(counts)
        ax.set_xticklabels([count_label(c) for c in counts], fontsize=6)
        style_axes(ax)
    axes[1].set_xlabel(xlabel)
    axes[0].set_ylabel("seconds per query (median of 3)")
    series_legend(fig, systems, ncol=5)
    fig.suptitle(title, x=0.01, ha="left", fontsize=9.5, color=INK)
    fig.tight_layout(rect=(0, 0.06, 0.9, 0.95))
    save(fig, filename)


# W30: the Graphalytics graphs next to LDBC knows (results directory, display name, what differs from LDBC)
GRAPHALYTICS = [
    ("graphalytics_cit_Patents", "cit-Patents", "3.8M V, 16.5M E, directed, deep levels"),
    ("graphalytics_graph500_24", "graph500-24", "8.9M V, 521M E, hubs"),
    ("graphalytics_datagen_8_4_fb", "datagen-8_4-fb", "3.8M V, 539M E, dense"),
]


def graphalytics_figure(filename):
    """Both sweep shapes on the three Graphalytics graphs: one column per graph, random pairs above sources x all;
    every system that has a result on the graph (cit-Patents runs every baseline, the two large graphs Kuzu only)"""
    datasets = [entry for entry in GRAPHALYTICS if load("sweep_pairs", entry[0])]
    if not datasets:
        print("no Graphalytics sweep results yet, skipping", filename)
        return
    shapes = [("random_pairs", "pairs per query"), ("multi_source", "sources per query (each to every vertex)")]
    fig, axes = plt.subplots(2, len(datasets), figsize=(2.4 * len(datasets) + 0.6, 4.4), sharey="row", squeeze=False)
    used = []
    for col, (directory, name, note) in enumerate(datasets):
        points = load("sweep_pairs", directory)
        for row, (shape, xlabel) in enumerate(shapes):
            ax = axes[row][col]
            counts = sorted({k[2] for k in points if k[1] == shape})
            if not counts:
                ax.set_axis_off()
                continue
            ax.set_xscale("log", base=2)
            ax.set_yscale("log")
            ax.axhline(TIMEOUT_S, color=AXIS, linewidth=0.6)
            if col == 0:
                ax.text(counts[0], TIMEOUT_S * 1.25, "600 s timeout", color=MUTED, fontsize=6.5, va="bottom")
            label_positions = []
            for system, sysname, color in SYSTEMS:
                xs, ys, exceeded_x = [], [], []
                for count in counts:
                    point = best_path(points, system, shape, count)
                    if point is None:
                        continue
                    if point["status"] == "ok":
                        xs.append(count)
                        ys.append(point["mean"])
                    elif point["status"] == "exceeded":
                        exceeded_x.append(count)
                if not xs and not exceeded_x:
                    continue
                if (system, sysname, color) not in used:
                    used.append((system, sysname, color))
                linewidth, alpha, zorder = emphasis(system)
                plot_series(ax, xs, ys, exceeded_x, color, linewidth=linewidth, alpha=alpha, zorder=zorder)
                if xs:
                    label_positions.append((ys[-1], xs[-1], sysname, color))
            ax.set_ylim(0.001, 3000)
            if col == len(datasets) - 1:
                direct_labels(ax, label_positions, max(counts) * 1.3)
            if row == 0:
                ax.set_title(f"{name}\n{note}", loc="left", fontsize=8)
            ax.set_xticks(counts)
            ax.set_xticklabels([count_label(c) for c in counts], fontsize=6)
            ax.set_xlabel(xlabel, fontsize=7.5)
            style_axes(ax)
    axes[0][0].set_ylabel("seconds per query (median of 3)")
    axes[1][0].set_ylabel("seconds per query (median of 3)")
    series_legend(fig, [entry for entry in SYSTEMS if entry in used], ncol=4)
    fig.suptitle("Graph structure: the sweep shapes on three Graphalytics graphs", x=0.01, ha="left", fontsize=9.5, color=INK)
    fig.tight_layout(rect=(0, 0.05, 0.9, 0.96))
    save(fig, filename)


def ldbc_figure(filename):
    queries = [("ic13", "IC13\n1 × 1"), ("bi19", "BI19\ncity × city"), ("bi20", "BI20\ncompany × 1")]
    fig, axes = plt.subplots(1, 3, figsize=(7.2, 2.7), sharey=True)
    offsets = {system: (i - (len(SYSTEMS) - 1) / 2) * 0.12 for i, (system, _, _) in enumerate(SYSTEMS)}
    for ax, sf in zip(axes, SCALE_FACTORS):
        points = load("ldbc_queries", sf)
        ax.set_yscale("log")
        # One band per query so the groups read as separate columns
        for column in range(len(queries)):
            if column % 2 == 1:
                ax.axvspan(column - 0.5, column + 0.5, color="#f1f1ee", zorder=0, linewidth=0)
        ax.axhline(TIMEOUT_S, color=AXIS, linewidth=0.6, zorder=1)
        ax.text(-0.45, TIMEOUT_S * 1.3, "600 s timeout", color=MUTED, fontsize=6.5, va="bottom", ha="left")
        for column, (query, _) in enumerate(queries):
            for system, name, color in SYSTEMS:
                params = sorted({k[2] for k in points if k[1] == query and k[0] in (system, f"{system}@32")})
                values, exceeded = [], False
                for param in params:
                    point = best_path(points, system, query, param)
                    if point is None:
                        continue
                    if point["status"] == "ok":
                        values.append(point["median"])
                    elif point["status"] == "exceeded":
                        exceeded = True
                x = column + offsets[system]
                _, alpha, zorder = emphasis(system)
                size = 5.2 if system in OURS else 4.2
                if values and not exceeded:
                    ax.plot([x], [statistics.mean(values)], marker="o", markersize=size, color=color, linestyle="none",
                            markeredgecolor=SURFACE, markeredgewidth=0.8, zorder=zorder, alpha=alpha)
                elif exceeded:
                    ax.plot([x], [TIMEOUT_S], marker="^", markersize=5.5, linestyle="none", markerfacecolor=SURFACE,
                            markeredgecolor=color, markeredgewidth=1.2, zorder=zorder, alpha=alpha)
        ax.set_xticks(range(len(queries)))
        ax.set_xticklabels([label for _, label in queries], fontsize=7, color=INK2)
        ax.set_xlim(-0.5, len(queries) - 0.5)
        ax.set_ylim(0.002, 3000)
        ax.set_title(f"LDBC SF{sf}", loc="left")
        ax.grid(axis="x", visible=False)
        style_axes(ax)
    axes[0].set_ylabel("seconds per query")
    handles = [Line2D([], [], linestyle="none", marker="o", markersize=4.4, color=c, markeredgecolor=SURFACE) for _, _, c in SYSTEMS]
    handles.append(Line2D([], [], linestyle="none", marker="^", markersize=5.5, markerfacecolor=SURFACE, markeredgecolor=INK2))
    labels = [n for _, n, _ in SYSTEMS] + ["timed out"]
    fig.legend(handles, labels, loc="lower center", ncol=7, bbox_to_anchor=(0.5, -0.02), handlelength=1.2, columnspacing=1.2)
    fig.suptitle("LDBC queries as hop-count shortest paths on undirected knows, median of 3 runs per parameter set, mean over 5 sets; baselines on their best path",
                 x=0.01, ha="left", fontsize=9.5, color=INK)
    fig.tight_layout(rect=(0, 0.07, 1, 0.94))
    save(fig, filename)


def client_threads_figure(filename):
    systems = [("kuzu", "Kuzu", COLOR["kuzu"]), ("falkordb", "FalkorDB", COLOR["falkordb"]), ("memgraph", "Memgraph", COLOR["memgraph"])]
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.6), sharey=True)
    for ax, sf in zip(axes, ["10", "100"]):
        points = load("sweep_pairs", sf)
        counts = sorted({k[2] for k in points if k[1] == "random_pairs"})
        ax.set_xscale("log", base=2)
        ax.set_yscale("log")
        ax.axhline(TIMEOUT_S, color=AXIS, linewidth=0.6)
        ax.text(counts[0], TIMEOUT_S * 1.25, "600 s timeout", color=MUTED, fontsize=6.5, va="bottom")
        ref = [(c, points[("duckpgq_index", "random_pairs", c)]["mean"]) for c in counts
               if points.get(("duckpgq_index", "random_pairs", c), {}).get("status") == "ok"]
        plot_series(ax, [c for c, _ in ref], [v for _, v in ref], [], COLOR["duckpgq_index"])
        ax.annotate("DuckPGQ index", ref[-1], xytext=(5, 0), textcoords="offset points", color=COLOR["duckpgq_index"],
                    fontsize=6.5, va="center", annotation_clip=False)
        for system, name, color in systems:
            for label, dashed in ((system, True), (f"{system}@32", False)):
                xs, ys, exceeded_x = [], [], []
                for count in counts:
                    point = points.get((label, "random_pairs", count))
                    if not point:
                        continue
                    if point["status"] == "ok":
                        xs.append(count)
                        ys.append(point["mean"])
                    elif point["status"] == "exceeded":
                        exceeded_x.append(count)
                plot_series(ax, xs, ys, exceeded_x, color, linestyle=(0, (3, 2)) if dashed else "-",
                            linewidth=1.2 if dashed else 1.8, alpha=0.7 if dashed else 1.0, hollow=not dashed)
        ax.set_title(f"LDBC SF{sf}, random pairs", loc="left")
        ax.set_xlabel("pairs per query")
        ax.set_xticks(counts)
        ax.set_xticklabels([count_label(c) for c in counts], fontsize=6)
        ax.set_ylim(0.001, 3000)
        style_axes(ax)
    axes[0].set_ylabel("seconds per query (median of 3)")
    handles = [Line2D([], [], color=c, linewidth=1.8) for _, _, c in systems]
    handles += [Line2D([], [], color=COLOR["duckpgq_index"], linewidth=1.6),
                Line2D([], [], color=INK2, linewidth=1.8), Line2D([], [], color=INK2, linewidth=1.2, linestyle=(0, (3, 2)))]
    labels = [n for _, n, _ in systems] + ["DuckPGQ index", "32 client connections", "one query"]
    fig.legend(handles, labels, loc="lower center", ncol=6, bbox_to_anchor=(0.5, -0.04), handlelength=2.4, columnspacing=1.4)
    fig.suptitle("Client-side concurrency: the pair list split over 32 connections against one query", x=0.01, ha="left",
                 fontsize=9.5, color=INK)
    fig.tight_layout(rect=(0, 0.06, 0.93, 0.95))
    save(fig, filename)


BASELINES = [entry for entry in SYSTEMS if entry[0] not in OURS]


def speedup_figure(filename):
    """Baseline time divided by the DuckPGQ index time, per point; a timed-out baseline is at least 600 s / ours"""
    shapes = [("random_pairs", "random pairs per query"), ("multi_source", "sources per query, each to every person")]
    fig, axes = plt.subplots(2, 3, figsize=(7.2, 4.4), sharey="row")
    width = 0.17
    for row, (shape, xlabel) in enumerate(shapes):
        top = 1
        for col, sf in enumerate(SCALE_FACTORS):
            ax = axes[row][col]
            points = load("sweep_pairs", sf)
            counts = sorted({k[2] for k in points if k[1] == shape and k[0] == "duckpgq_index"})
            ax.set_yscale("log", base=2)
            ax.axhline(1, color=INK2, linewidth=0.8, zorder=2)
            for i, (system, name, color) in enumerate(BASELINES):
                xs, heights, open_ended = [], [], []
                for j, count in enumerate(counts):
                    ours = points.get(("duckpgq_index", shape, count))
                    theirs = best_path(points, system, shape, count)
                    if not ours or ours["status"] != "ok" or theirs is None:
                        continue
                    if theirs["status"] == "ok":
                        ratio, lower_bound = theirs["mean"] / ours["mean"], False
                    elif theirs["status"] == "exceeded":
                        ratio, lower_bound = TIMEOUT_S / ours["mean"], True
                    else:
                        continue
                    xs.append(j + (i - (len(BASELINES) - 1) / 2) * width)
                    heights.append(ratio)
                    open_ended.append(lower_bound)
                    top = max(top, ratio)
                for x, h, lower_bound in zip(xs, heights, open_ended):
                    ax.bar(x, h, width=width * 0.9, bottom=None, color=SURFACE if lower_bound else color,
                           edgecolor=color, linewidth=1.0 if lower_bound else 0, zorder=3,
                           hatch="////" if lower_bound else None)
                    if lower_bound:
                        ax.text(x, h * 1.15, "≥", color=color, fontsize=6, ha="center", va="bottom")
            ax.set_xticks(range(len(counts)))
            ax.set_xticklabels([count_label(c) for c in counts], fontsize=6.5)
            ax.set_xlim(-0.6, len(counts) - 0.4)
            ax.set_title(f"SF{sf}: {'sources × all' if shape == 'multi_source' else 'random pairs'}", loc="left")
            ax.grid(axis="x", visible=False)
            style_axes(ax)
        axes[row][1].set_xlabel(xlabel)
        ymax = 2 ** (int(top).bit_length() + 1)
        for ax in axes[row]:
            ax.set_ylim(0.25, ymax)
            ticks = [2 ** k for k in range(-2, ymax.bit_length(), 2)]
            ax.set_yticks(ticks)
            ax.set_yticklabels([f"{t}×" if t >= 1 else f"1/{int(1 / t)}×" for t in ticks], fontsize=6.5)
            ax.set_yticks([], minor=True)
        axes[row][0].set_ylabel("× slower than DuckPGQ index")
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for _, _, c in BASELINES]
    handles.append(plt.Rectangle((0, 0), 1, 1, facecolor=SURFACE, edgecolor=INK2, hatch="////"))
    labels = [n for _, n, _ in BASELINES] + ["baseline timed out: at least this"]
    fig.legend(handles, labels, loc="lower center", ncol=5, bbox_to_anchor=(0.5, -0.01), handlelength=1.4, columnspacing=1.2)
    fig.suptitle("Baseline time relative to the DuckPGQ index route (best path per baseline; below 1× the baseline is faster)",
                 x=0.01, ha="left", fontsize=9.5, color=INK)
    fig.tight_layout(rect=(0, 0.05, 1, 0.95))
    save(fig, filename)


def scaling_figure(filename):
    """Time against scale factor at the largest point of each shape"""
    panels = [("random_pairs", 65536, "65 536 random pairs per query"), ("multi_source", 1024, "1024 sources, each to every person")]
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.6), sharey=True)
    edges = {"10": 1.84, "100": 18.7, "300": 55.7}
    for ax, (shape, count, title) in zip(axes, panels):
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.axhline(TIMEOUT_S, color=AXIS, linewidth=0.6)
        ax.text(edges["10"], TIMEOUT_S * 1.3, "600 s timeout", color=MUTED, fontsize=6.5, va="bottom")
        label_positions = []
        for system, name, color in without_build(sparse_systems(shape)):
            xs, ys, exceeded_x = [], [], []
            for sf in SCALE_FACTORS:
                points = load("sweep_pairs", sf)
                point = best_path(points, system, shape, count)
                if point is None:
                    continue
                if point["status"] == "ok":
                    xs.append(edges[sf])
                    ys.append(point["mean"])
                elif point["status"] == "exceeded":
                    exceeded_x.append(edges[sf])
            linewidth, alpha, zorder = emphasis(system)
            plot_series(ax, xs, ys, exceeded_x, color, linewidth=linewidth, alpha=alpha, zorder=zorder)
            if xs:
                label_positions.append((ys[-1], xs[-1], name, color))
        ax.set_ylim(0.01, 3000)
        direct_labels(ax, label_positions, edges["300"] * 1.15, factor=1.9)
        ax.set_xticks([edges[sf] for sf in SCALE_FACTORS])
        ax.set_xticklabels([f"SF{sf}\n{edges[sf]}M" for sf in SCALE_FACTORS], fontsize=6.5)
        ax.set_xticks([], minor=True)  # no minor tick labels on the three-point log axis
        ax.set_xlim(1.2, 90)
        ax.set_xlabel("scale factor, edges")
        ax.set_title(title, loc="left")
        style_axes(ax)
    axes[0].set_ylabel("seconds per query (median of 3)")
    series_legend(fig, without_build(sparse_systems("random_pairs", "multi_source")), ncol=6)
    fig.suptitle("Growth with the graph: the heaviest query of each sweep from SF10 to SF300", x=0.01, ha="left",
                 fontsize=9.5, color=INK)
    fig.tight_layout(rect=(0, 0.06, 0.9, 0.95))
    save(fig, filename)


def throughput_figure(filename):
    """Answers per second: pairs per second for random pairs, (source, vertex, distance) results per second for
    sources x all. A timed-out point is an upper bound: its work divided by 600 s, drawn as a hollow triangle."""
    fig, axes = plt.subplots(2, 3, figsize=(7.2, 4.6), sharey="row")
    rows_spec = [("random_pairs", "pairs per query", "pairs answered per second", lambda point, count: count),
                 ("multi_source", "sources per query, each to every person", "distances produced per second",
                  lambda point, count: point["reachable"])]
    for row, (shape, xlabel, ylabel, work) in enumerate(rows_spec):
        for col, sf in enumerate(SCALE_FACTORS):
            ax = axes[row][col]
            points = load("sweep_pairs", sf)
            counts = sorted({k[2] for k in points if k[1] == shape})
            ax.set_xscale("log", base=2)
            ax.set_yscale("log")
            label_positions = []
            for system, name, color in without_build(sparse_systems(shape)):
                xs, ys, bound_x, bound_y = [], [], [], []
                for count in counts:
                    point = best_path(points, system, shape, count)
                    if point is None:
                        continue
                    if point["status"] == "ok":
                        amount = work(point, count)
                        if amount:
                            xs.append(count)
                            ys.append(amount / point["mean"])
                    elif point["status"] == "exceeded" and shape == "random_pairs":
                        bound_x.append(count)
                        bound_y.append(count / TIMEOUT_S)
                linewidth, alpha, zorder = emphasis(system)
                if xs:
                    ax.plot(xs, ys, color=color, linewidth=linewidth, marker="o", markersize=3.6, markeredgecolor=SURFACE,
                            markeredgewidth=0.8, zorder=zorder, alpha=alpha)
                    label_positions.append((ys[-1], xs[-1], name, color))
                if bound_x:
                    ax.plot(bound_x, bound_y, linestyle="none", marker="v", markersize=5, markerfacecolor=SURFACE,
                            markeredgecolor=color, markeredgewidth=1.2, zorder=zorder + 1, alpha=alpha)
            ax.set_xticks(counts)
            ax.set_xticklabels([count_label(c) for c in counts], fontsize=6)
            ax.set_title(f"SF{sf}: {'sources × all' if shape == 'multi_source' else 'random pairs'}", loc="left")
            style_axes(ax)
            if col == 2:
                ax.set_ylim(*ax.get_ylim())
                direct_labels(ax, label_positions, max(counts) * 1.3, factor=2.2)
        axes[row][1].set_xlabel(xlabel)
        axes[row][0].set_ylabel(ylabel)
    shown = without_build(sparse_systems("random_pairs", "multi_source"))
    handles = [Line2D([], [], color=c, linewidth=1.6, marker="o", markersize=3.6, markeredgecolor=SURFACE) for _, _, c in shown]
    handles.append(Line2D([], [], linestyle="none", marker="v", markersize=5, markerfacecolor=SURFACE, markeredgecolor=INK2))
    labels = [n for _, n, _ in shown] + ["timed out (upper bound)"]
    fig.legend(handles, labels, loc="lower center", ncol=7, bbox_to_anchor=(0.5, -0.01), handlelength=1.8, columnspacing=1.0)
    fig.suptitle("Throughput: a set-oriented operator amortises the traversal, a per-pair system is a flat line",
                 x=0.01, ha="left", fontsize=9.5, color=INK)
    fig.tight_layout(rect=(0, 0.05, 0.9, 0.95))
    save(fig, filename)


def fixed_cost_rows(sf):
    """(rows of the graph's fixed-costs step, rows of its LadybugDB step); either is [] when the step is not there.
    Step mode: fixed_costs_<graph> and fixed_costs_<graph>_ladybug. Pattern mode: the newest fixed_costs file that
    has rows of other systems than LadybugDB, and the newest that has LadybugDB's."""
    directory = results_dir(sf)
    if STEP_MODE:
        main_step = [item for item in steps_in(directory.name, r"^fixed_costs_") if not item[0].endswith("_ladybug")]
        ladybug_step = steps_in(directory.name, r"^fixed_costs_.*_ladybug$")
        if len(main_step) > 1:
            note(f"{directory.name}: several fixed-costs steps ({', '.join(s for s, _ in main_step)}), taking {main_step[0][0]}")
        chosen = [main_step[0] if main_step else None, ladybug_step[0] if ladybug_step else None]
    else:
        chosen = [None, None]
        for path in newest_files(directory, "fixed_costs_*.csv"):
            has_ladybug = any(r["system"] == "ladybug" for r in read_rows(path))
            chosen[1 if has_ladybug else 0] = (None, path)
    out = []
    for item in chosen:
        if item is None:
            out.append([])
            continue
        note_use(*item)
        out.append(read_rows(item[1]))
    return out


def index_build_s(rows):
    """Median of the index-creation repeats of a fixed-costs file"""
    values = [float(r["seconds"]) for r in rows if r["system"] == "duckpgq_index" and r["measure"].startswith("index_build") and r["seconds"]]
    return statistics.median(values) if values else None


def first_query_figure(filename):
    """Time from the data being on disk to the first answer: import or load plus the first single-pair query. DuckPGQ
    queries the tables as they are; the index route adds the index build (or a 90 ms load when it is persisted)."""
    fig, axes = plt.subplots(1, 3, figsize=(7.2, 2.5), sharex=True, sharey=True)
    for ax, sf in zip(axes, SCALE_FACTORS):
        points = load("sweep_pairs", sf)
        costs, _ = fixed_cost_rows(sf)
        imports = {r["system"]: float(r["seconds"]) for r in costs if r["measure"] == "load" and r["seconds"]}
        entries = []
        for system, name, color in SYSTEMS:
            first = best_path(points, system, "random_pairs", 1)
            first_s = first["mean"] if first and first["status"] == "ok" else None
            if first_s is None:
                continue
            if system == "duckpgq_build":
                total = first_s
            elif system == "duckpgq_index":
                build = index_build_s(costs)
                if build is None:
                    continue
                total = build + first_s
                name = "DuckPGQ index (build + query)"
            elif system in imports:
                total = imports[system] + first_s
            else:
                note_missing(f"SF{sf}: no import time of {system} in the fixed-costs step")
                continue
            entries.append((name, total, color))
        ys = range(len(entries))
        ax.barh(list(ys), [t for _, t, _ in entries], color=[c for _, _, c in entries], height=0.62, zorder=3)
        for y, (name, total, color) in zip(ys, entries):
            text = f"{total * 1000:.0f} ms" if total < 1 else (f"{total:.1f} s" if total < 100 else f"{total / 60:.0f} min")
            ax.text(total * 1.25, y, text, va="center", ha="left", fontsize=6.5, color=INK2)
        ax.set_yticks(list(ys))
        ax.set_yticklabels([n for n, _, _ in entries], fontsize=7, color=INK2)
        ax.invert_yaxis()
        ax.set_xscale("log")
        ax.set_xlim(0.003, 30000)
        ax.set_xticks([0.01, 1, 100, 10000])
        ax.set_xticklabels(["10 ms", "1 s", "100 s", "3 h"], fontsize=6.5)
        ax.set_xticks([], minor=True)
        ax.set_title(f"LDBC SF{sf}", loc="left")
        ax.grid(axis="y", visible=False)
        style_axes(ax)
    axes[1].set_xlabel("from data on disk to the first answer")
    fig.suptitle("Time to first query: import or load plus one single-pair shortest path", x=0.01, ha="left",
                 fontsize=9.5, color=INK)
    fig.tight_layout(rect=(0, 0.02, 1, 0.94))
    save(fig, filename)


def update_rows(system, query="sssp"):
    """Rows of the one-query-per-batch update run of a system at SF10: the matrix step update_sf10_<query> for
    DuckPGQ (system None), update_<system>_sf10_<query> for another system"""
    short = {"sssp": "sssp", "point_to_point": "p2p"}[query]
    if system is None:
        _, path = pick("10", rf"^update_sf10_{short}$", f"update_{query}_pairs1024_threads32_batch2000x190_*.csv",
                       notes="W16 repro", what=f"no step update_sf10_{short}")
    else:
        _, path = pick("10", rf"^update_{system}_sf10_{short}$", f"update_{system}_{query}_pairs1024_threads32_batch2000x*.csv",
                       what=f"no step update_{system}_sf10_{short}")
    if path is None:
        return []
    rows = read_rows(path)
    return rows if rows and rows[0].get("queries_per_batch", "1") == "1" else []


def updates_figure(filename):
    """The LDBC insert/delete stream at SF10: 190 commits of 2000 operations, one single-source query (1024
    destinations) after each commit. Left: query latency during the stream; right: cost of applying a commit."""
    series = [("duckpgq_index", "DuckPGQ index", COLOR["duckpgq_index"], (None, "index_auto")),
              ("duckpgq_build", "DuckPGQ build", COLOR["duckpgq_build"], (None, "build")),
              ("neo4j", "Neo4j", COLOR["neo4j"], ("neo4j", None)),
              ("kuzu", "Kuzu", COLOR["kuzu"], ("kuzu", None)),
              ("falkordb", "FalkorDB", COLOR["falkordb"], ("falkordb", None)),
              ("memgraph", "Memgraph", COLOR["memgraph"], ("memgraph", None))]
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.5), sharey=True)
    names, queries, updates, colors = [], [], [], []
    for system, name, color, (source, config) in series:
        rows = update_rows(source)
        if config:
            rows = [r for r in rows if r["config"] == config]
        if not rows:
            continue
        names.append(name)
        colors.append(color)
        queries.append(statistics.mean(float(r["query_s"]) for r in rows))
        updates.append(statistics.mean(float(r["update_s"]) for r in rows if r["update_s"]))
    ys = list(range(len(names)))
    for ax, values, title in ((axes[0], queries, "query latency during the stream"),
                              (axes[1], updates, "applying one commit of 2000 operations")):
        ax.barh(ys, values, color=colors, height=0.62, zorder=3)
        for y, v in zip(ys, values):
            ax.text(v * 1.2, y, f"{v * 1000:.0f} ms" if v < 1 else f"{v:.1f} s", va="center", ha="left", fontsize=6.5, color=INK2)
        ax.set_xscale("log")
        ax.set_xlim(0.002, 60)
        ax.set_title(title, loc="left")
        ax.grid(axis="y", visible=False)
        ax.set_xlabel("seconds (log), mean over the stream")
        style_axes(ax)
    axes[0].set_yticks(ys)
    axes[0].set_yticklabels(names, fontsize=7, color=INK2)
    axes[0].invert_yaxis()
    fig.suptitle("Under updates, LDBC SF10: single source to 1024 destinations after each of 190 commits", x=0.01, ha="left",
                 fontsize=9.5, color=INK)
    fig.tight_layout(rect=(0, 0.02, 1, 0.94))
    save(fig, filename)


def updates_timeline_figure(filename):
    """The update stream commit by commit: the cost of applying each commit on the build route and on the index with
    automatic folds, over the steps of the sequential update run, one panel per scale factor with data. Commits in
    which DuckDB ran an automatic checkpoint (the WAL shrank; checkpoint_threshold at its default) are marked, and so
    are the index's folds: the two kinds of spike the medians hide and the text explains. The defaults are kept; the
    figure shows where their costs fall."""
    panels = []
    for sf in SCALE_FACTORS:
        _, path = pick(sf, rf"^update_sf{sf}_sssp$", "update_sssp_pairs1024_threads32_batch*.csv", notes="W16 repro", quiet=True)
        if path is None:
            continue
        rows = [r for r in read_rows(path) if r.get("step") and int(r["step"]) > 0 and r.get("update_s")]
        if not rows or "checkpoint" not in rows[0]:
            continue
        panels.append((sf, rows))
    if not panels:
        print("no update runs with checkpoint markers yet, skipping", filename)
        return
    fig, axes = plt.subplots(1, len(panels), figsize=(3.4 * len(panels) + 0.4, 2.6), sharey=False, squeeze=False)
    configs = [("build", "DuckPGQ build", COLOR["duckpgq_build"]), ("index_auto", "DuckPGQ index", COLOR["duckpgq_index"])]
    for ax, (sf, rows) in zip(axes[0], panels):
        ax.set_yscale("log")
        style_axes(ax)
        for config, name, color in configs:
            series = sorted((int(r["step"]), 1000 * float(r["update_s"]), r.get("checkpoint") == "1",
                             int(r["folds"] or 0) if r.get("folds") else 0) for r in rows if r["config"] == config)
            if not series:
                continue
            xs = [s_ for s_, *_ in series]
            ys = [y for _, y, *_ in series]
            ax.plot(xs, ys, color=color, linewidth=1.0, alpha=0.9, zorder=3)
            checkpoints = [(s_, y) for s_, y, ck, _ in series if ck]
            if checkpoints:
                ax.plot([c[0] for c in checkpoints], [c[1] for c in checkpoints], linestyle="none", marker="s",
                        markersize=5, markerfacecolor=SURFACE, markeredgecolor=color, markeredgewidth=1.2, zorder=5)
            folds = [(s_, y) for (s_, y, _, f), (_, _, _, f_prev) in zip(series[1:], series[:-1]) if f > f_prev]
            if folds:
                ax.plot([f[0] for f in folds], [f[1] for f in folds], linestyle="none", marker="D", markersize=4.5,
                        color=color, markeredgecolor=SURFACE, zorder=6)
        ax.set_title(f"LDBC SF{sf}", loc="left")
        ax.set_xlabel("commit")
        ax.set_ylabel("commit latency (ms)")
    handles = [Line2D([], [], color=c, linewidth=1.2) for _, _, c in configs]
    handles.append(Line2D([], [], linestyle="none", marker="s", markersize=5, markerfacecolor=SURFACE, markeredgecolor=INK2, markeredgewidth=1.2))
    handles.append(Line2D([], [], linestyle="none", marker="D", markersize=4.5, color=INK2))
    fig.legend(handles, [n for _, n, _ in configs] + ["DuckDB checkpoint in this commit", "index fold after this commit"],
               loc="lower center", ncol=4, bbox_to_anchor=(0.5, -0.02), handlelength=1.8, columnspacing=1.2, fontsize=7)
    top = wrapped_title(fig, "Applying the LDBC knows update stream commit by commit: checkpoints and folds are the spikes")
    fig.tight_layout(rect=(0, 0.1, 1, top))
    save(fig, filename)


def newest_files(directory, pattern):
    """Result files matching pattern in a results directory, oldest first by the run time in the name"""
    if not directory.is_dir():
        return []
    return sorted(directory.glob(pattern), key=lambda p: int(p.stem.rsplit("_", 1)[1]))


def p99(values):
    """The 99th percentile by rank over a non-empty list (the rule the harness's throughput rows use)"""
    ordered = sorted(values)
    return ordered[int(0.99 * (len(ordered) - 1))]


def ms_label(ms):
    """Milliseconds with one decimal under 100 and none above"""
    return f"{ms:.1f}" if ms < 100 else f"{ms:.0f}"


def stats_value(row, key):
    """A number from the driver's semicolon stats string (epochs=1;delta=0;folds=2;last_fold_ms=3051.0;...), or None"""
    match = re.search(rf"(?:^|;){key}=([-\d.]+)", row.get("stats") or "")
    return float(match.group(1)) if match else None


def latency_band(ax, xs, medians, p99s, color, linewidth=1.6, alpha=1.0, zorder=3):
    """Median as the line and a translucent band from the median up to the p99 in the same colour; a thin whisker at
    every point so a series with a single point still shows its tail"""
    plot_series(ax, xs, medians, [], color, linewidth=linewidth, alpha=alpha, zorder=zorder)
    if len(xs) > 1:
        ax.fill_between(xs, medians, p99s, color=color, alpha=0.18 * alpha, linewidth=0, zorder=zorder - 1)
    ax.vlines(xs, medians, p99s, color=color, alpha=0.55 * alpha, linewidth=0.9, zorder=zorder - 1)


ROUTES = [("duckpgq_index", "DuckPGQ index", COLOR["duckpgq_index"]), ("duckpgq_build", "DuckPGQ build", COLOR["duckpgq_build"])]


def wrapped_title(fig, text):
    """Workload title above a figure whose width follows its panel count, wrapped to that width so a one-panel
    figure does not clip it at the edge (about 14 characters per inch at 9.5 pt). Returns the top of the
    tight_layout rect."""
    width_in = fig.get_size_inches()[0]
    lines = textwrap.wrap(text, width=max(30, int(width_in * 14)))
    fig.suptitle("\n".join(lines), x=0.01, ha="left", fontsize=9.5, color=INK)
    # tight_layout reserves the suptitle's own height (matplotlib 3.3+); the rect only keeps a hairline above it
    return 0.99


def concurrent_figure(filename):
    """Readers against query latency under a writer committing every 200 ms (W16 concurrent pass): index route
    against build-per-query route, one panel per scale factor. The median is the line; the p99 of the same queries
    is a hollow marker above each point, joined to it by a hairline (no band: a band spanning an order of magnitude
    hides the line). The writer's commit latency under each route's readers is written into the panel at the
    largest reader count both routes ran; the full numbers are in the concurrent table. One route per file since
    2 Nov, the newest file per (route, readers) wins; the fold-latency step (fold ratio 0.0005) is excluded, its
    readers pay for the folds it forces (see fold_timeline_figure). At SF10 building the graph inside the query
    costs 22 ms and the saving disappears into CPU contention; at SF100 and SF300 (128 and 264 ms per build) the
    index's saving shows."""
    panels = []
    for sf in SCALE_FACTORS:
        full = concurrent_series(sf)
        # route -> readers -> (query median, query p99, commit median), all ms
        series = {kind: {readers: values[:3] for readers, values in by_readers.items()} for kind, by_readers in full.items()}
        if series["query_index"] or series["query_build"]:
            panels.append((sf, series))
    if not panels:
        print("no concurrent results yet, skipping", filename)
        return
    fig, axes = plt.subplots(1, len(panels), figsize=(2.4 * len(panels) + 0.9, 2.7), sharey=True, squeeze=False)
    for ax, (sf, series) in zip(axes[0], panels):
        readers = sorted(set(series["query_index"]) | set(series["query_build"]))
        ax.set_xscale("log", base=2)
        ax.set_yscale("log")
        style_axes(ax)
        for (system, name, color), kind in zip(ROUTES, ("query_index", "query_build")):
            xs = [r for r in readers if r in series[kind]]
            if not xs:
                continue
            medians = [series[kind][r][0] for r in xs]
            tails = [series[kind][r][1] for r in xs]
            linewidth, alpha, zorder = emphasis(system)
            plot_series(ax, xs, medians, [], color, linewidth=linewidth, alpha=alpha, zorder=zorder)
            ax.vlines(xs, medians, tails, color=color, alpha=0.5 * alpha, linewidth=0.7, zorder=zorder - 1)
            ax.plot(xs, tails, linestyle="none", marker="o", markersize=3.6, markerfacecolor=SURFACE,
                    markeredgecolor=color, markeredgewidth=1.0, alpha=alpha, zorder=zorder)
            ax.annotate(f"p99 {ms_label(tails[-1])}", (xs[-1], tails[-1]), xytext=(4, 0), textcoords="offset points",
                        fontsize=6, color=color, va="center", annotation_clip=False)
        both = [r for r in readers if r in series["query_index"] and r in series["query_build"]
                and series["query_index"][r][2] is not None and series["query_build"][r][2] is not None]
        if both:
            r = both[-1]
            ax.text(0.03, 0.03, f"writer commits at {r} readers\n{keyed_commit_label(sf, r)} ms, "
                                f"build {ms_label(series['query_build'][r][2])} ms",
                    transform=ax.transAxes, fontsize=6, color=INK2, va="bottom", ha="left", linespacing=1.3)
        ax.set_title(f"LDBC SF{sf}", loc="left")
        ax.set_xticks(readers)
        ax.set_xticklabels([str(r) for r in readers], fontsize=6.5)
        ax.set_xlabel("concurrent readers")
    axes[0][0].set_ylabel("query latency (ms)")
    handles = [Line2D([], [], color=c, linewidth=1.6, marker="o", markersize=3.6, markeredgecolor=SURFACE)
               for _, _, c in ROUTES]
    handles.append(Line2D([], [], linestyle="none", marker="o", markersize=3.6, markerfacecolor=SURFACE,
                          markeredgecolor=INK2, markeredgewidth=1.0))
    fig.legend(handles, [n for _, n, _ in ROUTES] + ["p99 of the same queries"], loc="lower center", ncol=3,
               bbox_to_anchor=(0.5, -0.02), handlelength=2.4, columnspacing=1.2)
    top = wrapped_title(fig, "Readers under a writer committing 2000 operations every 200 ms, one source to 1024 "
                             "destinations: median latency per reader count, p99 above it")
    fig.tight_layout(rect=(0, 0.08, 0.92, top))
    save(fig, filename)


def client_throughput_figure(filename):
    """Single-pair queries from 1 to 32 clients, index route against build-per-query route, one column per scale
    factor (W35, 29 Oct; median and p99 since 2 Nov): the index's natural workload is many short queries from many
    clients. Top: queries per second. Bottom: the latency each client sees, the median as the line and a band up to
    the p99, so the throughput gain is read next to the wait it costs or saves."""
    panels = []
    workload = None
    for sf in SCALE_FACTORS:
        points = {}
        for r in throughput_rows(sf):
            points[(r["route"], int(r["clients"]))] = (float(r["queries_per_s"]), float(r["median_ms"]), float(r["p99_ms"]))
            workload = (r["threads"], float(r["duration_s"]))
        if points:
            panels.append((sf, points))
    if not panels:
        print("no throughput results yet, skipping", filename)
        return
    fig, axes = plt.subplots(2, len(panels), figsize=(2.4 * len(panels) + 1.1, 4.4), sharex="col", sharey="row", squeeze=False)
    for col, (sf, points) in enumerate(panels):
        top, bottom = axes[0][col], axes[1][col]
        clients = sorted({c for _, c in points})
        for ax in (top, bottom):
            ax.set_xscale("log", base=2)
            ax.set_yscale("log")
            style_axes(ax)
        for (system, name, color), route in zip(ROUTES, ("index", "build")):
            xs = [c for c in clients if (route, c) in points]
            if not xs:
                continue
            rates = [points[(route, c)][0] for c in xs]
            medians = [points[(route, c)][1] for c in xs]
            tails = [points[(route, c)][2] for c in xs]
            linewidth, alpha, zorder = emphasis(system)
            plot_series(top, xs, rates, [], color, linewidth=linewidth, alpha=alpha, zorder=zorder)
            top.annotate(f"{rates[-1]:.0f}/s", (xs[-1], rates[-1]), xytext=(5, 0), textcoords="offset points",
                         fontsize=6.5, color=color, va="center", annotation_clip=False)
            latency_band(bottom, xs, medians, tails, color, linewidth=linewidth, alpha=alpha, zorder=zorder)
            bottom.annotate(f"{ms_label(medians[-1])} / {ms_label(tails[-1])} ms", (xs[-1], medians[-1]), xytext=(5, 0),
                            textcoords="offset points", fontsize=6.5, color=color, va="center", annotation_clip=False)
        top.set_title(f"LDBC SF{sf}", loc="left")
        bottom.set_xticks(clients)
        bottom.set_xticklabels([str(c) for c in clients], fontsize=6.5)
        bottom.set_xlabel("clients")
    axes[0][0].set_ylabel("queries per second")
    axes[1][0].set_ylabel("latency (ms)")
    series_legend(fig, ROUTES, ncol=2, y=-0.02, timed_out=False)
    threads, duration = workload
    top = wrapped_title(fig, f"Single random pairs, one pair per query, {threads} threads shared, {duration:g} s per "
                             f"point: median as the line, band to the p99")
    fig.tight_layout(rect=(0, 0.06, 0.88, top))
    save(fig, filename)


def fold_timeline_figure(filename):
    """The fold-latency step at SF300 (16 readers, a writer committing every 200 ms, fold ratio 0.0005 so the
    pending log crosses the trigger a few times in one run) on a wall-clock axis. Top: the median and the p99 of the
    index queries started in each half-second window; the query that ran a fold (the reader that crossed the
    trigger folds inside its own query) is taken out of the windows and drawn as one marker at its start, so the
    lines show what the other 15 readers see. Each fold is a shaded span: it ends at the first query that saw the
    fold counted in the stats it reads before running and reaches back the fold's last_fold_ms. Bottom strip: the
    writer's commits. The reading: the p99 line stays near its usual level through a fold, one point sits at the
    fold's duration, and the commits do not move (before 2 Nov the fold held the index entry's read handle and
    every reader and the writer waited for it)."""
    _, path = pick("300", r"^concurrent_sf300_r16_fold$", "concurrent_sssp_pairs1024_threads32_readers16_*_pause200_fold0.0005_*.csv",
                   what="no fold-latency step (concurrent_sf300_r16_fold)")
    if path is None:
        print("no fold-latency step results yet, skipping", filename)
        return
    rows = read_rows(path)
    t0 = min(float(r["start_s"]) for r in rows)
    queries = sorted((float(r["start_s"]) - t0, 1000 * float(r["elapsed_s"]), stats_value(r, "folds") or 0,
                      stats_value(r, "last_fold_ms") or 0) for r in rows if r["kind"] == "query_index")
    commits = [(float(r["start_s"]) - t0, 1000 * float(r["elapsed_s"])) for r in rows if r["kind"] == "commit"]
    if not queries:
        print("no index queries in", path.name, "skipping", filename)
        return
    # Fold spans and the queries that ran them (a query longer than a second here is a fold: the others take ~60 ms)
    fold_count = int(max(q[2] for q in queries))
    spans = []
    for k in range(1, fold_count + 1):
        first = next(q for q in queries if q[2] >= k)
        spans.append((max(0.0, first[0] - first[3] / 1000), first[0]))
    # The load ends with the writer's last commit: the readers then stop one by one and the windows after it would
    # show the thinning reader count, not the steady state, so the axis stops there (a fold still running at that
    # point shows as a clipped span)
    end_of_run = max(c[0] + c[1] / 1000 for c in commits) if commits else max(q[0] + q[1] / 1000 for q in queries)
    folding = [q for q in queries if q[1] > 1000 and q[0] <= end_of_run]
    regular = [q for q in queries if q[1] <= 1000 and q[0] <= end_of_run]
    window = 0.5
    windows = defaultdict(list)
    for start, latency, _, _ in regular:
        windows[int(start / window)].append(latency)
    centers = sorted(windows)
    xs = [(w + 0.5) * window for w in centers]
    medians = [statistics.median(windows[w]) for w in centers]
    tails = [p99(windows[w]) for w in centers]

    fig, (ax, strip) = plt.subplots(2, 1, figsize=(7.2, 3.2), sharex=True, gridspec_kw={"height_ratios": [4, 1]})
    index_color = COLOR["duckpgq_index"]
    for a, b in spans:
        if a >= end_of_run:
            continue
        for axis in (ax, strip):
            axis.axvspan(a, min(b, end_of_run), color=index_color, alpha=0.12, linewidth=0, zorder=1)
        label = f"{b - a:.1f} s fold" if b <= end_of_run else f"{b - a:.1f} s fold (runs past the writer's last commit)"
        ax.annotate(label, ((a + min(b, end_of_run)) / 2, 0.97), xycoords=("data", "axes fraction"), ha="center",
                    va="top", fontsize=6.5, color=INK2, annotation_clip=False)
    ax.set_yscale("log")
    ax.plot(xs, tails, color=index_color, linewidth=1.0, linestyle=(0, (2, 1.5)), zorder=3)
    ax.plot(xs, medians, color=index_color, linewidth=1.8, zorder=4)
    if folding:
        ax.plot([q[0] for q in folding], [q[1] for q in folding], linestyle="none", marker="D", markersize=5,
                markerfacecolor=index_color, markeredgecolor=SURFACE, markeredgewidth=0.8, zorder=5)
        for q in folding:
            ax.annotate(f"{q[1] / 1000:.1f} s", (q[0], q[1]), xytext=(5, -2), textcoords="offset points", fontsize=6,
                        color=index_color, va="top")
    ax.set_ylim(min(medians) / 2, max(q[1] for q in queries) * 2.5)
    ax.set_ylabel("query latency (ms)")
    strip.set_yscale("log")
    strip.plot([c[0] for c in commits], [c[1] for c in commits], linestyle="none", marker="D", markersize=3,
               color=INK2, zorder=3)
    commit_values = [c[1] for c in commits]
    strip.set_ylim(min(commit_values) / 2, max(commit_values) * 2.5)
    strip.set_ylabel("commit (ms)", fontsize=7)
    strip.set_xlabel("wall time (s)")
    strip.set_xlim(0, end_of_run)
    for axis in (ax, strip):
        style_axes(axis)
    handles = [Line2D([], [], color=index_color, linewidth=1.8),
               Line2D([], [], color=index_color, linewidth=1.0, linestyle=(0, (2, 1.5))),
               Line2D([], [], linestyle="none", marker="D", markersize=4.5, color=index_color),
               plt.Rectangle((0, 0), 1, 1, color=index_color, alpha=0.18, linewidth=0),
               Line2D([], [], linestyle="none", marker="D", markersize=3, color=INK2)]
    fig.legend(handles, ["median per 0.5 s window", "p99 per window", "the query that ran the fold", "fold",
                         "writer commits"], loc="lower center", ncol=5, bbox_to_anchor=(0.5, -0.02), handlelength=1.6,
               columnspacing=1.4, fontsize=7)
    top = wrapped_title(fig, "Folds under load at SF300: 16 readers, a writer every 200 ms, fold ratio 0.0005")
    fig.tight_layout(rect=(0, 0.08, 1, top))
    save(fig, filename)


def strategy_working_set_mb(strategy):
    """The kernel's working memory from the strategy string: the MS-BFS waves' or batches' working sets, or the
    per-source search's bytes (whichever the run recorded), in MB"""
    for key in ("wave_grouped_working_sets_mb", "grouped_working_sets_mb", "source_search_mb"):
        match = re.search(rf"(?:^|;){key}=(\d+)", strategy or "")
        if match:
            return int(match.group(1))
    return None


TABLES = Path(os.environ.get("DUCKPGQ_TABLES_DIR", str(REPO / "paper" / "tables")))
NAME_OF = {key: name for key, name, _ in SYSTEMS}
NAME_OF["neo4j_gds"] = "Neo4j GDS (4 thr.)"
NAME_OF["ladybug"] = "LadybugDB"   # in the matrix since 8 Dec (the *_ladybug steps); rows ladybug and ladybug@32
NAME_OF["umbra"] = "Umbra"
NAME_OF["umbra_navindex"] = "Umbra NavIndex"
EXCLUDED = set()
NAME_OF["duckpgq_recursive"] = "DuckDB recursive CTE"
NAME_OF["duckpgq_scalar"] = "DuckPGQ 2023 UDFs"
ORDER = ([key for key, _, _ in SYSTEMS[:4]] + ["ladybug"] + [key for key, _, _ in SYSTEMS[4:]]
         + ["umbra", "umbra_navindex", "duckpgq_scalar", "duckpgq_recursive", "neo4j_gds"])


def cell(point, bold=False):
    if point is None:
        return "--"
    if point["status"] == "ok":
        v = point["mean"]
        text = f"{v * 1000:.0f}\,ms" if v < 1 else (f"{v:.1f}\,s" if v < 100 else f"{v:.0f}\,s")
        return f"\\textbf{{{text}}}" if bold else text
    if point["status"] == "exceeded":
        return "timeout"
    if point["status"] == "oom":
        return "OOM"
    if point["status"] == "not_run":
        return "n/r"
    if point["status"] == "no_path":
        return "--"
    return "err"


def seconds_cell(point, bold=False):
    """Seconds with three significant digits at most, no unit, for the one-column LDBC table"""
    if point is None:
        return "--"
    if point["status"] != "ok":
        return {"exceeded": "$>$600", "oom": "OOM", "no_path": "--"}.get(point["status"], "err")
    v = point["mean"]
    text = f"{v:.3f}" if v < 1 else (f"{v:.1f}" if v < 100 else f"{v:.0f}")
    return f"\\textbf{{{text}}}" if bold else text


def column_minima(rows):
    """Per column, the smallest completed mean among the rows of one scale-factor block; None when no row completed."""
    minima = []
    for col in range(len(rows[0][1]) if rows else 0):
        oks = [r[1][col]["mean"] for r in rows if r[1][col] is not None and r[1][col]["status"] == "ok"]
        minima.append(min(oks) if oks else None)
    return minima


def format_rows(rows, formatter=None):
    """Rows of (label, points); the fastest completed cell of every column is bold."""
    formatter = formatter or cell
    minima = column_minima(rows)
    lines = []
    for lab, points_of_row in rows:
        cells = [formatter(pt, bold=pt is not None and pt["status"] == "ok" and pt["mean"] == minima[i])
                 for i, pt in enumerate(points_of_row)]
        lines.append(f"\\quad {row_label(lab)} & " + " & ".join(cells) + r" \\")
    return lines


def row_label(label):
    base, _, suffix = label.partition("@")
    return NAME_OF.get(base, base) + (f" ({suffix} conn.)" if suffix else "")


def sorted_labels(labels):
    labels = [l for l in labels if l.split("@")[0] not in EXCLUDED]
    return sorted(labels, key=lambda l: (ORDER.index(l.split("@")[0]) if l.split("@")[0] in ORDER else 99, "@" in l))


def write_table(filename, lines):
    TABLES.mkdir(parents=True, exist_ok=True)
    (TABLES / f"{filename}.tex").write_text("\n".join(lines) + "\n")
    print(f"wrote {TABLES / filename}.tex")


def sweep_table(shape, filename, caption, label, head):
    lines = []
    for sf in SCALE_FACTORS:
        points = load("sweep_pairs", sf)
        counts = [c for c in sorted({k[2] for k in points if k[1] == shape}) if c != 2048]
        if not lines:
            lines += [r"\begin{table}[t]\centering\scriptsize\setlength{\tabcolsep}{2.6pt}",
                      f"\\caption{{{caption}}}\\label{{{label}}}",
                      r"\begin{tabular}{l" + "r" * len(counts) + r"}\toprule",
                      f"{head} & " + " & ".join(count_label(c) for c in counts) + r" \\ \midrule"]
        lines.append(f"\\multicolumn{{{len(counts) + 1}}}{{l}}{{\\textit{{LDBC SF{sf}}}}} \\\\")
        rows = [(lab, [points.get((lab, shape, c)) for c in counts])
                for lab in sorted_labels({k[0] for k in points if k[1] == shape})]
        lines += format_rows(rows)
        if sf != SCALE_FACTORS[-1]:
            lines.append(r"\addlinespace")
    lines.append(r"\bottomrule\end{tabular}\end{table}")
    write_table(filename, lines)


SHORT_NAME = dict(NAME_OF)
SHORT_NAME["neo4j_gds"] = "Neo4j GDS"


def ldbc_table(filename):
    """One row per system in its fastest formulation; columns IC13, BI19, BI20 per scale factor; one text column,
    cells in seconds without units."""
    queries = ["ic13", "bi19", "bi20"]
    rows = {}
    for sf in SCALE_FACTORS:
        points = load("ldbc_queries", sf)
        for lab in sorted_labels({k[0].split("@")[0] for k in points}):
            cells = rows.setdefault(lab, {})
            for query in queries:
                params = sorted({k[2] for k in points if k[0].split("@")[0] == lab and k[1] == query})
                values = [v for v in (fastest_path(points, lab, query, pr) for pr in params) if v is not None]
                if not values:
                    cells[(sf, query)] = None
                elif all(v["status"] == "ok" for v in values):
                    cells[(sf, query)] = {"status": "ok", "mean": statistics.mean(v["median"] for v in values)}
                elif any(v["status"] == "oom" for v in values):
                    cells[(sf, query)] = {"status": "oom"}
                elif any(v["status"] == "exceeded" for v in values):
                    cells[(sf, query)] = {"status": "exceeded"}
                else:
                    cells[(sf, query)] = {"status": "err"}
        for name in ("umbra",):
            if not any(k[0].split("@")[0] == name for k in points):
                note_missing(f"SF{sf}: no rows of {NAME_OF[name]} in the LDBC steps")
    columns = [(sf, q) for sf in SCALE_FACTORS for q in queries]
    table_rows = [(lab, [rows[lab].get(c) for c in columns]) for lab in sorted_labels(rows)]
    lines = [r"\begin{table}[t]\centering\scriptsize\setlength{\tabcolsep}{1.4pt}",
             r"\caption{LDBC IC13 (one pair), BI19 (city $\times$ city) and BI20 (company $\to$ one person) as hop-count "
             r"shortest paths on the undirected knows graph: seconds per query, the median of three runs per parameter set "
             r"averaged over five sets, 32 threads, each system in its fastest formulation (one query, or the work split over "
             r"32 client connections); GDS at its four-thread limit.}"
             r"\label{tab:ldbc}",
             r"\begin{tabular}{l" + "rrr" * len(SCALE_FACTORS) + r"}\toprule",
             r" & \multicolumn{9}{c}{seconds per query} \\",
             " & " + " & ".join(f"\\multicolumn{{3}}{{c}}{{SF{sf}}}" for sf in SCALE_FACTORS) + r" \\",
             "system & " + " & ".join("IC13 & BI19 & BI20" for _ in SCALE_FACTORS) + r" \\ \midrule"]
    minima = []
    for i in range(len(columns)):
        oks = [r[1][i]["mean"] for r in table_rows if r[1][i] is not None and r[1][i]["status"] == "ok"]
        minima.append(min(oks) if oks else None)
    for lab, cells_ in table_rows:
        out = [seconds_cell(pt, bold=pt is not None and pt["status"] == "ok" and pt["mean"] == minima[i]) for i, pt in enumerate(cells_)]
        lines.append(f"{SHORT_NAME.get(lab, lab)} & " + " & ".join(out) + r" \\")
    lines.append(r"\bottomrule\end{tabular}\end{table}")
    write_table(filename, lines)


def teaser_figure(filename, sf="100"):
    """Page-one figure: seconds against random pairs per query on linear axes, each system on its fastest path"""
    points = load("sweep_pairs", sf)
    shape = "random_pairs"
    # DuckDB's own recursive CTE (WITH RECURSIVE ... USING KEY) is the in-engine reference: drawn in ink, not in a
    # system colour, since it is the same engine without the operator
    order = ["duckpgq_recursive", "memgraph", "falkordb", "kuzu", "neo4j", "duckpgq_index"]
    names = {"duckpgq_index": "DuckPGQ", "neo4j": "Neo4j", "kuzu": "Kuzu", "falkordb": "FalkorDB",
             "memgraph": "Memgraph", "duckpgq_recursive": "DuckDB recursive CTE"}
    colors = dict(COLOR)
    colors["duckpgq_recursive"] = INK2
    fig, ax = plt.subplots(figsize=(3.33, 2.05))
    ax.axhline(TIMEOUT_S, color=MUTED, linewidth=0.8, linestyle=(0, (4, 3)), zorder=1)
    ax.text(40000, TIMEOUT_S + 8, "600 s limit", color=MUTED, fontsize=6.5, va="bottom", ha="left")
    ends = []
    for system in order:
        counts = sorted({k[2] for k in points if k[1] == shape and k[0] in (system, f"{system}@32")})
        xs, ys, exceeded_at = [], [], None
        for count in counts:
            candidates = [points.get((label, shape, count)) for label in (system, f"{system}@32")]
            ok = [c["mean"] for c in candidates if c and c["status"] == "ok"]
            if ok:
                xs.append(count)
                ys.append(min(ok))
            elif any(c and c["status"] == "exceeded" for c in candidates):
                exceeded_at = count
                break
        if not xs and exceeded_at is None:
            continue  # not measured at this scale factor (yet)
        color = colors[system]
        ours = system == "duckpgq_index"
        lw, z = (2.4, 5) if ours else (1.5, 3)
        if system == "duckpgq_recursive" and exceeded_at is not None and not xs:
            xs, ys = [exceeded_at], [TIMEOUT_S]
        ax.plot(xs, ys, color=color, linewidth=lw, marker="o", markersize=2.8 if ours else 2.4,
                markeredgecolor=SURFACE, markeredgewidth=0.5, zorder=z, clip_on=False)
        if exceeded_at is not None:
            ax.plot([xs[-1], exceeded_at], [ys[-1], TIMEOUT_S], color=color, linewidth=1.2, linestyle=(0, (1.5, 1.5)),
                    zorder=z)
            ax.plot([exceeded_at], [TIMEOUT_S], linestyle="none", marker="^", markersize=5, markerfacecolor=SURFACE,
                    markeredgecolor=color, markeredgewidth=1.1, zorder=z + 1, clip_on=False)
            if system == "duckpgq_recursive":
                # Dies within the first percent of the axis: label it at its triangle, not at the right edge
                k = f"{exceeded_at // 1024}k" if exceeded_at >= 1024 else str(exceeded_at)
                ax.annotate(f"{names[system]}: > 600 s at {k} pairs", (exceeded_at, TIMEOUT_S), xytext=(7, -9),
                            textcoords="offset points", color=color, fontsize=6.5, va="top", ha="left")
            else:
                ends.append((TIMEOUT_S, exceeded_at, f"{names[system]} > 600 s", color))
        else:
            value = ys[-1]
            text = f"{value:.1f} s" if value < 10 else f"{value:.0f} s"
            ends.append((value, xs[-1], f"{names[system]} {text}", color))
    ax.set_xlim(0, 65536)
    ax.set_ylim(0, 640)
    ax.set_xticks([0, 16384, 32768, 49152, 65536])
    ax.set_xticklabels(["0", "16k", "32k", "48k", "64k"])
    ax.set_yticks([0, 150, 300, 450, 600])
    ax.set_xlabel("shortest-path pairs in one query", labelpad=2)
    ax.set_ylabel("seconds", labelpad=2)
    ax.grid(axis="x", visible=False)
    style_axes(ax)
    # Line-end labels right of the panel, pushed apart on the linear axis
    ends.sort()
    placed = []
    for y, x, name, color in ends:
        placed.append(y if not placed or y - placed[-1] >= 48 else placed[-1] + 48)
    for (y, x, name, color), yy in zip(ends, placed):
        bold = name.startswith("DuckPGQ")
        ax.annotate(name, (65536, yy), xytext=(6, 0), textcoords="offset points", color=color, va="center",
                    ha="left", fontsize=7 if bold else 6.5, fontweight="bold" if bold else "normal",
                    annotation_clip=False)
    fig.subplots_adjust(left=0.13, right=0.70, bottom=0.19, top=0.95)
    save(fig, filename)


# BI19 over the index with lanes per distinct source, measured after rc1 (29 Oct); remove once the rerun has it
BI19_OVERRIDE_S = {}  # rc13 measured BI19 on the frozen build; no override (the pre-rc13 values were 0.015, 0.252, 1.6 s)


def ldbc_query_seconds(points, system, query):
    """Median of the runs per parameter set, averaged over the sets, on the system's faster configuration; None for
    no result, "exceeded" when any set timed out"""
    best = None
    for label in (system, f"{system}@32"):
        params = sorted({k[2] for k in points if k[0] == label and k[1] == query})
        if not params:
            continue
        values = [points[(label, query, pr)] for pr in params]
        if any(v["status"] == "exceeded" for v in values):
            value = "exceeded"
        elif all(v["status"] == "ok" for v in values):
            value = statistics.mean(v["median"] for v in values)
        else:
            continue
        if best is None or best == "exceeded" or (value != "exceeded" and value < best):
            best = value
    return best


def teaser_bi19_figure(filename, sf="300"):
    """Page-one figure: LDBC BI19 at one scale factor, seconds on a linear axis, one bar per system"""
    points = load("ldbc_queries", sf)
    systems = [("duckpgq_index", "DuckPGQ"), ("neo4j", "Neo4j"), ("kuzu", "Kuzu"), ("memgraph", "Memgraph"),
               ("falkordb", "FalkorDB"), ("neo4j_gds", "Neo4j GDS")]
    colors = dict(COLOR)
    colors["neo4j_gds"] = "#7fcfae"
    rows = []
    for system, name in systems:
        value = ldbc_query_seconds(points, system, "bi19")
        if system == "duckpgq_index" and sf in BI19_OVERRIDE_S:
            value = BI19_OVERRIDE_S[sf]
        if value is not None:
            rows.append((name, value, colors[system], system == "duckpgq_index"))
    fig, ax = plt.subplots(figsize=(3.33, 1.75))
    ys = list(range(len(rows)))[::-1]
    for y, (name, value, color, ours) in zip(ys, rows):
        if value == "exceeded":
            ax.barh(y, TIMEOUT_S, height=0.62, color=SURFACE, edgecolor=color, hatch="////", linewidth=0.6,
                    alpha=0.55, zorder=3)
            ax.text(TIMEOUT_S - 10, y, "timed out, > 600 s", va="center", ha="right", fontsize=6.3, color=INK2,
                    zorder=4, bbox=dict(boxstyle="square,pad=0.15", facecolor=SURFACE, edgecolor="none"))
        else:
            ax.barh(y, value, height=0.62, color=color, zorder=3)
            text = f"{value:.1f} s" if value < 10 else f"{value:.0f} s"
            ax.text(value + 8, y, text, va="center", ha="left", fontsize=7.5 if ours else 6.5,
                    fontweight="bold" if ours else "normal", color=color if ours else INK2, zorder=4)
    ax.set_yticks(ys)
    ax.set_yticklabels([r[0] for r in rows], fontsize=7)
    for label, row in zip(ax.get_yticklabels(), rows):
        if row[3]:
            label.set_fontweight("bold")
            label.set_color(colors["duckpgq_index"])
    ax.set_xlim(0, 640)
    ax.set_xticks([0, 150, 300, 450, 600])
    ax.set_xlabel(f"seconds per query, LDBC BI19 at SF{sf}", labelpad=2)
    ax.axvline(TIMEOUT_S, color=MUTED, linewidth=0.8, linestyle=(0, (4, 3)), zorder=2)
    ax.grid(axis="y", visible=False)
    style_axes(ax)
    fig.subplots_adjust(left=0.22, right=0.97, bottom=0.22, top=0.97)
    save(fig, filename)


def teaser_bi19_scales_figure(filename):
    """Page-one figure: LDBC BI19 at SF10, SF100 and SF300, one linear panel each, scaled to Neo4j's time so that the
    DuckPGQ bar is read against the strongest baseline; slower systems run off the panel with their value"""
    systems = [("duckpgq_index", "DuckPGQ"), ("neo4j", "Neo4j"), ("kuzu", "Kuzu"), ("memgraph", "Memgraph"),
               ("falkordb", "FalkorDB"), ("neo4j_gds", "Neo4j GDS")]
    colors = dict(COLOR)
    colors["neo4j_gds"] = "#7fcfae"
    fig, axes = plt.subplots(1, 3, figsize=(3.33, 1.85), sharey=True)
    for ax, sf in zip(axes, SCALE_FACTORS):
        points = load("ldbc_queries", sf)
        rows = []
        for system, name in systems:
            value = ldbc_query_seconds(points, system, "bi19")
            if system == "duckpgq_index" and sf in BI19_OVERRIDE_S:
                value = BI19_OVERRIDE_S[sf]
            rows.append((name, value, colors[system], system == "duckpgq_index"))
        ours = rows[0][1]
        edge = rows[1][1] * 2.1
        ys = list(range(len(rows)))[::-1]
        for y, (name, value, color, is_ours) in zip(ys, rows):
            timed_out = not isinstance(value, float)
            if timed_out or value > edge:
                ax.barh(y, edge, height=0.64, color=SURFACE if timed_out else color, edgecolor=color,
                        hatch="////" if timed_out else None, linewidth=0.5, alpha=0.5 if timed_out else 0.55, zorder=3)
                # Break marks: the bar continues beyond the panel
                for dx in (0.10, 0.13):
                    ax.plot([edge * (1 - dx) - edge * 0.012, edge * (1 - dx) + edge * 0.012], [y - 0.38, y + 0.38],
                            color=SURFACE, linewidth=1.4, zorder=3.5, solid_capstyle="butt")
                if timed_out:
                    text = "> 600 s"
                else:
                    text = f"{value * 1000:.0f} ms" if value < 1 else (f"{value:.1f} s" if value < 10 else f"{value:.0f} s")
                    text += f" {value / ours:.0f}×"
                ax.text(edge * 0.84, y, text, va="center", ha="right", fontsize=5.4, color=INK2, zorder=4,
                        bbox=dict(boxstyle="square,pad=0.1", facecolor=SURFACE, edgecolor="none"))
                continue
            ax.barh(y, value, height=0.64, color=color, zorder=3)
            text = f"{value * 1000:.0f} ms" if value < 1 else (f"{value:.1f} s" if value < 10 else f"{value:.0f} s")
            if not is_ours:
                text += f" {value / ours:.0f}×" if value / ours >= 10 else f" {value / ours:.1f}×"
            ax.text(value + edge * 0.03, y, text, va="center", ha="left", fontsize=6 if is_ours else 5.4,
                    fontweight="bold" if is_ours else "normal", color=color if is_ours else INK2, zorder=4)
        ax.set_xlim(0, edge)
        ax.set_xticks([])
        ax.set_title(f"SF{sf}", loc="left", fontsize=7, pad=2)
        ax.grid(False)
        style_axes(ax)
        ax.spines["bottom"].set_visible(False)
    axes[0].set_yticks(list(range(len(systems)))[::-1])
    axes[0].set_yticklabels([n for _, n in systems], fontsize=6.3)
    for label in axes[0].get_yticklabels():
        if label.get_text() == "DuckPGQ":
            label.set_fontweight("bold")
            label.set_color(colors["duckpgq_index"])
    fig.subplots_adjust(left=0.20, right=0.99, bottom=0.03, top=0.90, wspace=0.12)
    save(fig, filename)


# ---------------------------------------------------------------------------------------------------------------
# Paper figures and tables from the rc13 archive (9 Nov): one scaling grid, the Graphalytics table, fixed costs,
# the update stream against the baselines, the concurrency figure and the Section 3 crossover at SF100.

EXTRA_SYSTEMS = [
    ("neo4j_gds", "Neo4j GDS", "#1baf7a", (0, (3, 1.5))),
    ("duckpgq_scalar", "DuckPGQ 2023 UDFs", INK2, (0, (3, 1.5))),
    ("duckpgq_recursive", "DuckDB recursive CTE", MUTED, (0, (1, 1.5))),
    ("umbra", "Umbra", "#7b5cd6", "-"),
    ("umbra_navindex", "Umbra NavIndex", "#7b5cd6", (0, (3, 1.5))),
]
# Umbra answers sources x all with one shortest_path call per destination, which is not a single-source search:
# its rows of that shape are in the result files and in the extra table, and in no figure (decided 16 Dec)
PAIRS_ONLY = {"umbra", "umbra_navindex"}
LINESTYLE = {key: style for key, _, _, style in EXTRA_SYSTEMS}
ALL_SYSTEMS = SYSTEMS + [(key, name, color) for key, name, color, _ in EXTRA_SYSTEMS]


def fastest_path(points, system, shape, count):
    """The faster of the system's single-connection and 32-connection rows at this point; a completed row beats a
    timed-out one (the paper's "fastest formulation")"""
    candidates = [points[(label, shape, count)] for label in (system, f"{system}@32") if (label, shape, count) in points]
    if not candidates:
        return None
    ok = [c for c in candidates if c["status"] == "ok"]
    return min(ok, key=lambda c: c["mean"]) if ok else candidates[0]


def scaling_grid_figure(filename):
    """Figure 6.1: random pairs (top) and sources x all (bottom) at the three scale factors, every system in its
    fastest formulation, the two DuckDB-native routes dashed in ink."""
    shapes = [("random_pairs", "pairs per query", "random pairs"),
              ("multi_source", "sources per query, each to every reachable person", "sources × all")]
    fig, axes = plt.subplots(2, 3, figsize=(7.2, 3.6), sharey="row", squeeze=False)
    used = []
    for row, (shape, xlabel, rowtitle) in enumerate(shapes):
        for col, sf in enumerate(SCALE_FACTORS):
            ax = axes[row][col]
            points = load("sweep_pairs", sf)
            counts = sorted({k[2] for k in points if k[1] == shape})
            ax.set_xscale("log", base=2)
            ax.set_yscale("log")
            ax.axhline(TIMEOUT_S, color=AXIS, linewidth=0.6)
            if col == 0:
                ax.text(counts[0], TIMEOUT_S * 1.25, "600 s timeout", color=MUTED, fontsize=6.5, va="bottom")
            label_positions = []
            for system, name, color in ALL_SYSTEMS:
                if system in PAIRS_ONLY and shape == "multi_source":
                    continue
                xs, ys, exceeded_x = [], [], []
                for count in counts:
                    point = fastest_path(points, system, shape, count)
                    if point is None:
                        continue
                    if point["status"] == "ok":
                        xs.append(count)
                        ys.append(point["mean"])
                    elif point["status"] == "exceeded":
                        exceeded_x.append(count)
                if not xs and not exceeded_x:
                    continue
                if (system, name, color) not in used:
                    used.append((system, name, color))
                linewidth, alpha, zorder = emphasis(system)
                plot_series(ax, xs, ys, exceeded_x, color, linestyle=LINESTYLE.get(system, "-"),
                            linewidth=linewidth, alpha=alpha, zorder=zorder)
                if xs:
                    label_positions.append((ys[-1], xs[-1], name, color))
            ax.set_ylim(0.001, 3000)
            if row == 0:
                ax.set_title(f"LDBC SF{sf}", loc="right")
            ax.set_xticks(counts)
            ax.set_xticklabels([count_label(c) if c != 2048 else "" for c in counts], fontsize=6)
            if col == 1:
                ax.set_xlabel(xlabel, fontsize=7.5)
            style_axes(ax)
        axes[row][0].set_ylabel("seconds per query")
        axes[row][0].annotate(rowtitle, (0.0, 1.0), xycoords="axes fraction", xytext=(0, 3), textcoords="offset points",
                              fontsize=7.5, color=INK2, va="bottom", ha="left")
    handles = [Line2D([], [], color=c, linewidth=1.6, linestyle=LINESTYLE.get(k, "-"), marker="o", markersize=3.6,
                      markeredgecolor=SURFACE) for k, _, c in used]
    labels = [n for _, n, _ in used]
    handles.append(Line2D([], [], linestyle="none", marker="^", markersize=5, markerfacecolor=SURFACE, markeredgecolor=INK2))
    labels.append("timed out")
    fig.legend(handles, labels, loc="lower center", ncol=5, bbox_to_anchor=(0.5, -0.01), handlelength=2.4, columnspacing=1.1)
    fig.tight_layout(rect=(0, 0.1, 1.0, 1.0))
    save(fig, filename)


GRAPH_TABLE = [("graphalytics_cit_Patents", "cit-Patents"), ("graphalytics_datagen_8_4_fb", "datagen-8_4-fb"),
               ("graphalytics_graph500_24", "graph500-24"), ("graphalytics_osm_oberbayern", "osm-oberbayern"),
               ("graphalytics_wiki_Talk", "wiki-Talk"), ("graphalytics_kgs", "kgs"),
               ("graphalytics_dota_league", "dota-league"), ("graphalytics_datagen_7_7_zf", "datagen-7_7-zf")]


def tex(text):
    return text.replace("_", r"\_")


def plain_seconds(v):
    return f"{v:.3f}" if v < 1 else (f"{v:.1f}" if v < 100 else f"{v:.0f}")


def fastest_other(points, shape, count):
    """(seconds, row label) of the fastest completed row of a system other than DuckPGQ at a point; (None, state)
    when none completed: state is "none" (no other system has the point), "oom", or "exceeded" """
    candidates = [(key[0], point) for key, point in points.items()
                  if key[1] == shape and key[2] == count and not key[0].startswith("duckpgq")]
    done = [(point["mean"], label) for label, point in candidates if point["status"] == "ok"]
    if done:
        return min(done)
    if not candidates:
        return None, "none"
    return None, "exceeded" if any(point["status"] == "exceeded" for _, point in candidates) else candidates[0][1]["status"]


def graphalytics_table(filename):
    """Table: the eight graphs beside LDBC knows, one row each: 1,024 sources to every reachable vertex on the
    index route and the fastest other system; 65,536 random pairs on the index route, the same pairs with the pairs
    cost rule switched off, and the fastest other system. The graphs' edges are in the fixed-costs table.
    DuckPGQ and the other systems: the graph's sweep steps (sweep_pairs_<graph>,
    its 32-connection step and its LadybugDB steps). Rule off: config no_pairs_cost_rule of microbench_pairs_rule_<graph>,
    the one cell of the table from another step than the sweep; that step's own default (config baseline) at the same
    point is printed beside the sweep's value so that the two runs can be compared."""
    lines = [r"\begin{table}[t]\centering\scriptsize\setlength{\tabcolsep}{2.6pt}",
             r"\caption{The graphs beside LDBC knows: seconds per query over the CSR index for 1024 sources to every "
             r"reachable vertex and for 65\,536 random pairs, the same pairs with the pairs cost rule switched off, and "
             r"the fastest other system at each point ($\dagger$: the work split over 32 client connections); median of three "
             r"runs, 32 threads, 600\,s limit; the faster of DuckPGQ and the other system in bold. cit-Patents is swept "
             r"for sources $\times$ all only.}\label{tab:graphalytics}",
             r"\begin{tabular}{lrlrrl}\toprule",
             r" & \multicolumn{2}{c}{1024 sources $\times$ all} & \multicolumn{3}{c}{65\,536 random pairs} \\",
             r"graph & DuckPGQ & fastest other & DuckPGQ & rule off & fastest other \\ \midrule"]

    def other_cell(points, shape, count, ours):
        seconds, label = fastest_other(points, shape, count)
        if seconds is None:
            return {"none": "--", "oom": "OOM", "exceeded": "all $>$600"}.get(label, "err"), None
        base, _, connections = label.partition("@")
        text = plain_seconds(seconds)
        if ours is not None and seconds < ours:
            text = f"\\textbf{{{text}}}"
        if connections and connections != "32":
            note(f"{SHORT_NAME.get(base, base)} with {connections} connections is marked with the dagger of 32")
        return f"{text} {SHORT_NAME.get(base, base)}" + (r"$^\dagger$" if connections else ""), seconds

    def ours_cell(point, other):
        if point is None:
            return "--"
        if point["status"] != "ok":
            return seconds_cell(point)
        text = plain_seconds(point["mean"])
        return f"\\textbf{{{text}}}" if other is None or point["mean"] <= other else text

    for directory, name in GRAPH_TABLE:
        points = load("sweep_pairs", directory, one_pair=False)
        if not points:
            note_missing(f"{name}: no sweep step")
        sources = points.get(("duckpgq_index", "multi_source", 1024))
        pairs = points.get(("duckpgq_index", "random_pairs", 65536))
        has_pairs = any(key[1] == "random_pairs" for key in points)
        sources_ok = sources["mean"] if sources and sources["status"] == "ok" else None
        pairs_ok = pairs["mean"] if pairs and pairs["status"] == "ok" else None
        other_sources, other_sources_s = other_cell(points, "multi_source", 1024, sources_ok)
        cells = [ours_cell(sources, other_sources_s), other_sources]
        if has_pairs:
            other_pairs, other_pairs_s = other_cell(points, "random_pairs", 65536, pairs_ok)
            rule_off = "--"
            _, path = pick(directory, r"^microbench_pairs_rule_", "microbench_*.csv", notes="pairs cost rule",
                           what=f"{name}: no step microbench_pairs_rule_<graph>, rule-off cell left empty")
            if path is not None:
                by = defaultdict(list)
                for r in read_rows(path):
                    if r["system"] == "duckpgq_index" and r["shape"] == "random_pairs" and r["pairs"] == "65536":
                        by[r["config"]].append(r)
                off = by.get("no_pairs_cost_rule", [])
                setting = "experimental_path_finding_operator_pairs_cost_rule=false"
                if off and not all(setting in r["settings"] for r in off):
                    note(f"{name}: config no_pairs_cost_rule does not carry {setting}; cell left empty")
                    off = []
                done = [float(r["query_s"]) for r in off if r["status"] == "ok"]
                if done:
                    rule_off = plain_seconds(statistics.median(done))
                elif off:
                    rule_off = seconds_cell(summarise(off))
                else:
                    note_missing(f"{name}: no rows of config no_pairs_cost_rule at 65,536 pairs")
                default = [float(r["query_s"]) for r in by.get("baseline", []) if r["status"] == "ok"]
                if default and done and pairs_ok is not None:
                    note(f"{name}, 65,536 pairs: sweep step {pairs_ok:.3f} s; rule step default {statistics.median(default):.3f} s, "
                         f"rule off {statistics.median(done):.3f} s")
            cells += [ours_cell(pairs, other_pairs_s), rule_off, other_pairs]
        else:
            note(f"{name}: the sweep has no random-pairs points; the three pairs columns are left empty")
            cells += ["--", "--", "--"]
        lines.append(f"{tex(name)} & " + " & ".join(cells) + r" \\")
    lines.append(r"\bottomrule\end{tabular}\end{table}")
    write_table(filename, lines)


FIXED_COST_GRAPHS = [("10", "SNB SF10"), ("100", "SNB SF100"), ("300", "SNB SF300")] + GRAPH_TABLE


def seconds_label(s):
    if s is None:
        return "--"
    if s < 10:
        return f"{s:.2f}\\,s" if s < 1 else f"{s:.1f}\\,s"
    if s < 120:
        return f"{s:.0f}\\,s"
    return f"{s / 60:.0f}\\,min"


# Bulk load of the edge table and the index's load after a restart are not measures of the fixed-costs step: two
# probes write them, one CSV each, into a top-up folder (DUCKPGQ_TOPUP_DIRS), for the LDBC scale factors only.
#   load_and_point.csv      scale_factor, schema (fk | plain), repeat, load_s: COPY into the edge table
#   load_after_restart.csv  scale_factor, schema, repeat, load_s: first query on a freshly attached database
#                           minus the second, with the index created and checkpointed before
# The table shows the median of the repeats; the load after a restart is the one of the default schema (fk).
PROBE_FILES = {"bulk": "load_and_point.csv", "restart": "load_after_restart.csv"}


def probe_seconds(kind, sf, schema):
    """Median load_s of one probe for a scale factor and schema, from the last top-up folder that has the file;
    None when no folder has it or it has no row for the scale factor."""
    found = None
    for entry in filter(None, os.environ.get("DUCKPGQ_TOPUP_DIRS", "").split(":")):
        path = Path(entry).expanduser() / PROBE_FILES[kind]
        if path.is_file():
            found = path
    if found is None:
        return None
    values = [float(r["load_s"]) for r in read_rows(found)
              if r["scale_factor"] == str(sf) and r["schema"] == schema and r["load_s"] not in ("", "None")]
    if not values:
        return None
    print(f"   uses probe {found.name}: SF{sf} {schema}, {len(values)} repeats")
    return statistics.median(values)


def fixed_costs_table(filename):
    """Table: per graph, the edges, the CSR index's creation and bytes per edge, and the other systems' imports.
    Index creation, bytes per edge and the imports of Kuzu, Neo4j, Memgraph and FalkorDB: the step fixed_costs_<graph>.
    LadybugDB's import: the step fixed_costs_<graph>_ladybug (that step measures the index again beside it; those
    rows are not used).
    The table fits one column of the paper with these nine columns. The measures that exist for the LDBC scale
    factors only (the index's load on the first query after a restart, the bulk load of the edge table with and
    without the keys) and Kuzu's bytes per edge are printed as notes, for the text."""
    lines = [r"\begin{table}[t]\centering\scriptsize\setlength{\tabcolsep}{2.4pt}",
             r"\caption{Fixed costs per graph, 32 threads: creating the CSR index over the loaded edge table, its bytes per "
             r"edge, and the other systems' import of the same data (Kuzu and LadybugDB from Parquet); a dash where a "
             r"system was not run on the graph.}\label{tab:fixed-costs}",
             r"\begin{tabular}{lrrrrrrrr}\toprule",
             r" & & \multicolumn{2}{c}{CSR index} & \multicolumn{5}{c}{import} \\",
             r"graph & edges & create & B/edge & Kuzu & LadybugDB & Neo4j & Memgraph & FalkorDB \\ \midrule"]
    absent = defaultdict(list)   # what is not there -> graphs
    for sf, name in FIXED_COST_GRAPHS:
        rows, ladybug_rows = fixed_cost_rows(sf)
        if not rows:
            note_missing(f"{name}: no fixed-costs step; row left out")
            continue
        edges = int(rows[0]["edges"])
        build = index_build_s(rows)
        bpe = next((float(r["bytes_per_edge"]) for r in rows if r["system"] == "duckpgq_index" and r["bytes_per_edge"]), None)
        # A load row without a store size (Umbra's in-memory database) has no bytes per edge
        loads = {r["system"]: (float(r["seconds"]), float(r["bytes_per_edge"] or "nan")) for r in rows if r["measure"] == "load"}
        loads.update({r["system"]: (float(r["seconds"]), float(r["bytes_per_edge"] or "nan"))
                      for r in ladybug_rows if r["measure"] == "load" and r["system"] == "ladybug"})
        for system in ("kuzu", "ladybug", "neo4j", "memgraph", "falkordb"):
            if system not in loads:
                absent[f"import of {NAME_OF[system]}: no load row in the fixed-costs step"].append(name)
        imp = lambda key: seconds_label(loads[key][0]) if key in loads else "--"
        kuzu_bpe = f"{loads['kuzu'][1]:.0f}" if "kuzu" in loads else "--"

        def measured(kind, schema, what):
            v = probe_seconds(kind, sf, schema)
            if v is None:
                absent[f"{what}: no row in {PROBE_FILES[kind]} of a top-up folder"].append(name)
                return "--"
            return f"{v * 1000:.0f}\\,ms" if v < 1 else seconds_label(v)

        if name.startswith("SNB"):
            restart = measured("restart", "fk", "load after a restart")
            with_keys = measured("bulk", "fk", "bulk load with the keys")
            without_keys = measured("bulk", "plain", "bulk load without the keys")
            note(f"{name}, for the text: index load after a restart {restart}, bulk load of the edge table with the "
                 f"keys {with_keys}, without {without_keys}".replace("\\,", " "))
        note(f"{name}, for the text: Kuzu's store {kuzu_bpe} bytes per edge")
        lines.append(f"{tex(name)} & {edges / 1e6:.1f}\\,M & {seconds_label(build)} & "
                     f"{'--' if bpe is None else f'{bpe:.1f}'} & "
                     f"{imp('kuzu')} & {imp('ladybug')} & {imp('neo4j')} & {imp('memgraph')} & {imp('falkordb')} \\\\")
    for what, graphs in absent.items():
        note_missing(f"{what}; \"--\" for {'every graph' if len(graphs) == len(FIXED_COST_GRAPHS) else ', '.join(graphs)}")
    lines.append(r"\bottomrule\end{tabular}\end{table}")
    write_table(filename, lines)


KEY_ROWS = [("fk", "index with the keys"), ("plain", "index without")]
BASELINE_UPDATE = [("kuzu", "Kuzu"), ("ladybug", "LadybugDB"), ("memgraph", "Memgraph"), ("neo4j", "Neo4j"), ("falkordb", "FalkorDB")]


def update_metrics(path, config=None):
    """(query median ms, query p99 ms, commit median ms, commits) over an update-stream file, optionally one DuckPGQ
    config"""
    if path is None:
        return None
    rows = [r for r in read_rows(path) if config is None or r["config"] == config]
    queries = [1000 * float(r["query_s"]) for r in rows if r.get("query_s")]
    commits = [1000 * float(r["update_s"]) for r in rows if r.get("update_s")]
    if not queries or not commits:
        return None
    return statistics.median(queries), p99(queries), statistics.median(commits), len(commits)


def update_stream_table(filename):
    """Table: the SF10 update stream (190 commits of 2000 edge changes, one query after each): query latency for one
    source to 1024 destinations and for 1024 random pairs, and the commit latency.
    DuckPGQ: config index_auto of the foreign-key steps update_sf10_<sssp|p2p>_fk (the edge table declares its keys)
    and _plain (it does not); a top-up step replaces the foreign_key subset's step of the same name (see the "top-up
    replaces" lines at the start). The other systems: their steps update_<system>_sf10_<sssp|p2p>. The commit column
    is the single-source run's; a system whose random-pairs run has fewer commits than 190 gets them in the caption."""
    def ms(value):
        return f"{value:,.0f}".replace(",", "\\,")

    rows, short_runs = [], {}  # (label, indent, [sssp median, sssp p99, p2p median, p2p p99, commit])
    for schema, label in KEY_ROWS:
        found = []
        for query, short in (("sssp", "sssp"), ("point_to_point", "p2p")):
            _, path = pick("10", rf"^update_sf10_{short}_{schema}$", f"update_{query}_pairs1024_threads32_batch2000x190_*.csv",
                           notes=f"W16 foreign key {schema}", what=f"no step update_sf10_{short}_{schema}")
            found.append(update_metrics(path, "index_auto"))
        a, b = found
        commit = a[2] if a else (b[2] if b else None)
        rows.append((label, True, [a[0] if a else None, a[1] if a else None, b[0] if b else None, b[1] if b else None, commit]))
    for sysname, label in BASELINE_UPDATE:
        found = []
        for query, short in (("sssp", "sssp"), ("point_to_point", "p2p")):
            _, path = pick("10", rf"^update_{sysname}_sf10_{short}$", f"update_{sysname}_{query}_pairs1024_threads32_batch2000x*.csv",
                           what=f"no step update_{sysname}_sf10_{short}")
            found.append(update_metrics(path))
        a, b = found
        if b and b[3] != 190:
            short_runs.setdefault(b[3], []).append(label)
        if a and a[3] != 190:
            note(f"{label}: the single-source run has {a[3]} commits, not 190")
        commit = a[2] if a else (b[2] if b else None)
        rows.append((label, False, [a[0] if a else None, a[1] if a else None, b[0] if b else None, b[1] if b else None, commit]))
    minima = [min((r[2][i] for r in rows if r[2][i] is not None), default=None) for i in range(5)]

    def fmt(value, i):
        if value is None:
            return "--"
        text = ms(value)
        return f"\\textbf{{{text}}}" if minima[i] is not None and round(value) == round(minima[i]) else text

    shorter = "".join(f" {', '.join(names)}: the random-pairs run has {count} commits." for count, names in sorted(short_runs.items()))
    for count, names in sorted(short_runs.items()):
        note(f"random-pairs run of {count} commits, not 190: {', '.join(names)}")
    lines = [r"\begin{table}[t]\centering\scriptsize\setlength{\tabcolsep}{3pt}",
             r"\caption{The update stream at SF10, 190 commits of 2000 edge changes with one query after each, 32 threads: "
             r"query latency for one source to 1024 destinations and for 1024 random pairs (median and p99 over the "
             r"queries) and the writer's median commit in the single-source run; DuckPGQ over the CSR index with automatic "
             r"folds, the edge table with and without its foreign keys; the fastest cell per column in bold."
             + shorter + r"}\label{tab:updates}",
             r"\begin{tabular}{lrrrrr}\toprule",
             r" & \multicolumn{4}{c}{query latency (ms)} & commit (ms) \\",
             r" & \multicolumn{2}{c}{1 source $\to$ 1024 dest.} & \multicolumn{2}{c}{1024 random pairs} & \\",
             r"system & median & p99 & median & p99 & median \\ \midrule",
             r"\multicolumn{6}{l}{\textit{DuckPGQ}} \\"]
    for label, indent, values in rows:
        if not indent and lines[-1].startswith("\\quad"):
            lines.append(r"\addlinespace")
        lines.append(("\\quad " if indent else "") + f"{label} & " + " & ".join(fmt(v, i) for i, v in enumerate(values)) + r" \\")
    lines.append(r"\bottomrule\end{tabular}\end{table}")
    write_table(filename, lines)


def concurrent_series(sf):
    """route -> readers -> (query median ms, query p99 ms, commit median ms, peak RSS MiB) for the readers-under-a-writer
    runs with the default fold ratio and the 200 ms writer pause.
    Step mode: the matrix steps concurrent_sf<sf>_r<readers>_index and _build, one route per step; the foreign-key
    steps (_index_fk, _index_plain), the correctness checks, the unpaced and the fold-latency steps are other
    populations and are not read here (the writer's commit with the keys is read by keyed_commit). Pattern mode: the
    files of the pattern without a tag, the newest per (route, readers) wins."""
    series = {"query_index": {}, "query_build": {}}
    files = family(sf, rf"^concurrent_sf{sf}_r\d+_(index|build)$",
                   f"concurrent_sssp_pairs1024_threads32_readers*_pause200_fold{DEFAULT_FOLD_RATIO}_*.csv",
                   exclude=rf"_fold{re.escape(DEFAULT_FOLD_RATIO)}_\D")
    for step, path in files:
        rows = read_rows(path)
        if not rows or not rows[0].get("readers"):
            continue
        note_use(step, path)
        readers = int(rows[0]["readers"])
        commits = [1000 * float(r["elapsed_s"]) for r in rows if r["kind"] == "commit"]
        peaks = [float(r["peak_rss_mib"]) for r in rows if r.get("peak_rss_mib")]
        for kind in series:
            if step is not None and not step.endswith(kind.split("_")[1]):
                continue  # a step measures its own route
            values = [1000 * float(r["elapsed_s"]) for r in rows if r["kind"] == kind]
            if values:
                series[kind][readers] = (statistics.median(values), p99(values),
                                         statistics.median(commits) if commits else None, max(peaks) if peaks else None)
    if not files:
        note_missing(f"SF{sf}: no readers-under-a-writer steps")
    return series


def keyed_commit(sf, readers):
    """Median commit (ms) of the writer under `readers` readers of the index route on an edge table WITH the foreign
    keys that a CSR index requires: the step concurrent_sf<sf>_r<readers>_index_fk. The matrix's index steps ran on
    a table without keys, so their commit is not the cost the requirement implies (decided 17 Dec 2026: the figures
    print the keyed commit for the index). The per-query build has no CSR index and needs no keys, so its commit
    stays that of the matrix's build step; the readers' latencies are the same with and without the keys and stay
    those of the matrix's steps. None, and a MISSING line, when the step is not there."""
    _, path = pick(sf, rf"^concurrent_sf{sf}_r{readers}_index_fk$",
                   f"concurrent_sssp_pairs1024_threads32_readers{readers}_*_pause200_fold{DEFAULT_FOLD_RATIO}_fk_fk_*.csv",
                   what=f"SF{sf}: no keyed readers-under-a-writer step at {readers} readers "
                        f"(concurrent_sf{sf}_r{readers}_index_fk)")
    if path is None:
        return None
    commits = [1000 * float(r["elapsed_s"]) for r in read_rows(path) if r["kind"] == "commit"]
    return statistics.median(commits) if commits else None


def keyed_commit_label(sf, readers):
    """The index route's commit as the figures print it: "index with keys <ms>", -- when the keyed step is missing"""
    value = keyed_commit(sf, readers)
    return f"index with keys {ms_label(value) if value is not None else '--'}"


def throughput_rows(sf):
    """Rows with a rate of the single-pair throughput step of a scale factor (throughput_sf<sf>)"""
    _, path = pick(sf, rf"^throughput_sf{sf}$", "throughput_sf*_threads32_*.csv", what=f"SF{sf}: no throughput step")
    return [r for r in read_rows(path) if r["queries_per_s"]] if path is not None else []


def concurrency_figure(filename):
    """Figure 6.5: top, single-pair throughput against clients (index route against build route), with the peak
    memory at 32 clients; bottom, query latency of readers under a writer committing 2000 changes every 200 ms,
    median as the line and the p99 as a hollow marker above it, with the writer's commit latency at the largest reader
    count. One column per scale factor."""
    columns = []
    for sf in SCALE_FACTORS:
        points = {}
        for r in throughput_rows(sf):
            points[(r["route"], int(r["clients"]))] = (float(r["queries_per_s"]), float(r["median_ms"]),
                                                       float(r["p99_ms"]), float(r.get("peak_rss_mib") or 0))
        series = concurrent_series(sf)
        if points or series["query_index"]:
            columns.append((sf, points, series))
    if not columns:
        print("no throughput or concurrent results yet, skipping", filename)
        return
    fig, axes = plt.subplots(2, len(columns), figsize=(7.2, 3.3), squeeze=False, sharey="row")
    for col, (sf, points, series) in enumerate(columns):
        top, bottom = axes[0][col], axes[1][col]
        for ax in (top, bottom):
            ax.set_xscale("log", base=2)
            ax.set_yscale("log")
            style_axes(ax)
        clients = sorted({c for _, c in points})
        peaks = {}
        for (system, name, color), route in zip(ROUTES, ("index", "build")):
            xs = [c for c in clients if (route, c) in points]
            if not xs:
                continue
            rates = [points[(route, c)][0] for c in xs]
            linewidth, alpha, zorder = emphasis(system)
            plot_series(top, xs, rates, [], color, linewidth=linewidth, alpha=alpha, zorder=zorder)
            top.annotate(f"{rates[-1]:.0f}/s", (xs[-1], rates[-1]), xytext=(4, 0), textcoords="offset points",
                         fontsize=6.5, color=color, va="center", annotation_clip=False)
            peaks[route] = points[(route, xs[-1])][3] / 1024
        if peaks:
            top.text(0.03, 0.96, "peak memory at 32 clients\n" + ", ".join(f"{r} {peaks[r]:.1f} GiB" for r in ("index", "build") if r in peaks),
                     transform=top.transAxes, fontsize=6, color=INK2, va="top", ha="left", linespacing=1.3)
        top.set_title(f"LDBC SF{sf}", loc="left")
        top.set_xticks(clients)
        top.set_xticklabels([str(c) for c in clients], fontsize=6.5)
        top.set_xlabel("clients, one random pair per query" if col == 1 else "clients", fontsize=7.5)
        readers = sorted(set(series["query_index"]) | set(series["query_build"]))
        for (system, name, color), kind in zip(ROUTES, ("query_index", "query_build")):
            xs = [r for r in readers if r in series[kind]]
            if not xs:
                continue
            medians = [series[kind][r][0] for r in xs]
            tails = [series[kind][r][1] for r in xs]
            linewidth, alpha, zorder = emphasis(system)
            plot_series(bottom, xs, medians, [], color, linewidth=linewidth, alpha=alpha, zorder=zorder)
            bottom.vlines(xs, medians, tails, color=color, alpha=0.5 * alpha, linewidth=0.7, zorder=zorder - 1)
            bottom.plot(xs, tails, linestyle="none", marker="o", markersize=3.6, markerfacecolor=SURFACE,
                        markeredgecolor=color, markeredgewidth=1.0, alpha=alpha, zorder=zorder)
            bottom.annotate(f"{ms_label(medians[-1])} ms", (xs[-1], medians[-1]), xytext=(4, 0), textcoords="offset points",
                            fontsize=6.5, color=color, va="center", annotation_clip=False)
        both = [r for r in readers if r in series["query_index"] and r in series["query_build"]
                and series["query_index"][r][2] is not None and series["query_build"][r][2] is not None]
        if both:
            r = both[-1]
            bottom.text(0.03, 0.96, f"writer's commit at {r} readers\n{keyed_commit_label(sf, r)} ms, "
                                    f"build {ms_label(series['query_build'][r][2])} ms",
                        transform=bottom.transAxes, fontsize=6, color=INK2, va="top", ha="left", linespacing=1.3)
        bottom.set_xticks(readers)
        bottom.set_xticklabels([str(r) for r in readers], fontsize=6.5)
        bottom.set_xlabel("readers under a writer, one source to 1024 destinations" if col == 1 else "readers", fontsize=7.5)
    axes[0][0].set_ylabel("queries per second")
    axes[1][0].set_ylabel("query latency (ms)")
    handles = [Line2D([], [], color=c, linewidth=1.6, marker="o", markersize=3.6, markeredgecolor=SURFACE) for _, _, c in ROUTES]
    handles.append(Line2D([], [], linestyle="none", marker="o", markersize=3.6, markerfacecolor=SURFACE,
                          markeredgecolor=INK2, markeredgewidth=1.0))
    fig.legend(handles, [n for _, n, _ in ROUTES] + ["p99 of the same queries"], loc="lower center", ncol=3,
               bbox_to_anchor=(0.5, -0.01), handlelength=2.4, columnspacing=1.2)
    fig.tight_layout(rect=(0, 0.06, 0.93, 1.0))
    save(fig, filename)


# The ablation table: one block per microbenchmark step, each with the default row ("baseline") of its own file.
# (step name with {sf}, notes prefix for the pattern mode, [(config, label)])
ABLATION_BLOCKS = [
    ("microbench_sf{sf}", "W19 microbenchmark", [
        ("baseline", "default, 32 threads"),
        ("single_source_kernel", "single-source traversal for every query"),
        ("multi_source_dedup", "multi-source traversal for every query"),
        ("no_grouped_batches", "batches not grouped by the scheduler"),
        ("reverse_index", "with reverse partitions"),
        ("pair_mode", "sources $\\times$ all in \\texttt{lengths} mode"),
        ("reach_per_source", "\\texttt{reach} as one search per source"),
        ("paths", "\\texttt{paths} instead of \\texttt{lengths}"),
        ("threads_1", "1 thread")]),
    ("microbench_scheduling_sf{sf}", "W31 scheduling", [
        ("baseline", "default of this step"),
        ("sched_g1_w32", "one batch at a time")]),
    ("microbench_memory_sf{sf}", "W31 explore memory traffic", [
        ("baseline", "default of this step"),
        ("no_frontier_bitmap", "no summary bitmap")]),
    ("microbench_partitions_sf{sf}", "W32 partition geometry", [
        ("baseline", "default of this step"),
        ("partitions_4096", "destination ranges of 4096")]),
]
ABLATION_COLUMNS = [("random_pairs", "1"), ("random_pairs", "65536"),
                    ("multi_source", "1"), ("multi_source", "1024"), ("same_dst", "1024")]
# The table prints these rows and columns; every configuration of the blocks is printed with all five shapes as a
# note, for the text. (step name with {sf}, config, label)
ABLATION_TABLE = [
    ("microbench_sf{sf}", "baseline", "default"),
    ("microbench_sf{sf}", "single_source_kernel", "single-source traversal for every query"),
    ("microbench_sf{sf}", "no_grouped_batches", "batches not grouped by the scheduler"),
    ("microbench_scheduling_sf{sf}", "sched_g1_w32", "one batch at a time"),
    ("microbench_memory_sf{sf}", "no_frontier_bitmap", "no summary bitmap"),
    ("microbench_partitions_sf{sf}", "partitions_4096", "destination ranges of 4096"),
    ("microbench_sf{sf}", "pair_mode", "sources $\\times$ all in \\texttt{lengths} mode"),
    ("microbench_sf{sf}", "threads_1", "1 thread"),
]
ABLATION_TABLE_COLUMNS = [("random_pairs", "65536"), ("multi_source", "1024")]
ABLATION_DEFAULT_TOLERANCE = 0.05
RULE_OFF = "experimental_path_finding_operator_pairs_cost_rule=false"


def ablation_table(filename, sf="100", system="duckpgq_index"):
    """Table: the operator's mechanisms switched off or changed one at a time, index route at SF100, for 65,536
    random pairs and 1,024 sources to every reachable person; medians of the microbenchmark repeats. The rows are
    those of ABLATION_TABLE under one default row, the main microbenchmark's.
    The scheduling, memory and partition steps run with the pairs cost rule switched off (--set
    pairs_cost_rule=false), which pins the pairs to batches; their default is another configuration than the main
    microbenchmark's. A row of such a step is printed like the other rows (author, 18 Dec 2026), under two
    conditions that are checked here: the main default's strategy records that the rule chose batches at the pairs
    column (pairs_cost_choice=lane_waves), so both defaults run the same batches and differ in the rule's sample
    only; and the step's own default is within ABLATION_DEFAULT_TOLERANCE of the main default at every column the
    row has a value in. Otherwise the row is left out and reported. Rows of two steps are never pooled into one
    cell. Every configuration of ABLATION_BLOCKS is printed as a note with its five shapes, for the text."""
    medians, rule_off_of = {}, {}   # (step, config) -> {(shape, count): seconds}; step -> pairs cost rule off
    strategies = defaultdict(set)   # (step, config, shape, count) -> strategy texts of the completed rows
    blocks = 0
    for step_name, notes, configs in ABLATION_BLOCKS:
        step_name = step_name.format(sf=sf)
        _, path = pick(sf, rf"^{step_name}$", "microbench_sf*_threads32_*.csv", notes=notes, what=f"no step {step_name}; its block is left out")
        if path is None:
            continue
        by, settings, empty = defaultdict(list), defaultdict(set), set()
        for r in read_rows(path):
            if r["system"] != system:
                continue
            count = r["pairs"] if r["shape"] != "multi_source" else r["sources"]
            settings[r["config"]].add(r["settings"])
            if r["status"] != "ok":
                continue
            if r["shape"] == "random_pairs" and count == "1" and r.get("reachable_count") == "0":
                empty.add(r["config"])
                continue
            by[(r["config"], r["shape"], count)].append(float(r["query_s"]))
            strategies[(step_name, r["config"], r["shape"], count)].add(r.get("strategy") or "")
        # The one-pair point of a block whose pair had no path, measured again by the step microbench_one_pair_sf<sf>
        # (every configuration of the main run, the first pair of the sample that has a path). The whole column
        # then comes from that step, so its cells are still compared within one run.
        rerun = STEPS.get(f"microbench_one_pair_sf{sf}") if empty and step_name == f"microbench_sf{sf}" else None
        if rerun:
            filled = set()
            for r in read_rows(rerun["path"]):
                if (r["system"] == system and r["shape"] == "random_pairs" and r["pairs"] == "1" and r["status"] == "ok"
                        and r.get("reachable_count") != "0" and settings.get(r["config"]) == {r["settings"]}):
                    by[(r["config"], "random_pairs", "1")].append(float(r["query_s"]))
                    filled.add(r["config"])
            note_use(f"microbench_one_pair_sf{sf}", rerun["path"])
            note(f"{step_name}: column \"random pairs 1\" from microbench_one_pair_sf{sf} for {len(filled)} of "
                 f"{len(empty)} configurations (same settings per configuration)")
            empty -= filled
        if empty:
            note_missing(f"{step_name}: the one-pair point has no path (reachable_count 0); column \"random pairs 1\" "
                         f"left empty in this block ({len(empty)} of the file's {len(settings)} configurations) until "
                         f"the one-pair rerun is in")
        rule_off = all(RULE_OFF in text for text in settings.get("baseline", {""}))
        if any((RULE_OFF in text) != rule_off for config, _ in configs for text in settings.get(config, ())):
            note(f"{step_name}: the configurations of the block do not agree on the pairs cost rule; block left out")
            continue
        note(f"{step_name}: pairs cost rule {'off in every row' if rule_off else 'at its default'}")

        def fmt(config, shape, count):
            values = by.get((config, shape, count))
            return plain_seconds(statistics.median(values)) if values else "--"

        blocks += 1
        rule_off_of[step_name] = rule_off
        for config, label in configs:
            if not any((config, shape, count) in by for shape, count in ABLATION_COLUMNS):
                note_missing(f"{step_name}: no completed rows of config {config}")
                continue
            medians[(step_name, config)] = {(shape, count): statistics.median(by[(config, shape, count)])
                                            for shape, count in ABLATION_COLUMNS if (config, shape, count) in by}
            note(f"{step_name}, {config}, for the text (1 pair | 65,536 pairs | 1 source | 1,024 sources | 1,024 sources "
                 f"to one destination): " + " | ".join(fmt(config, shape, count) for shape, count in ABLATION_COLUMNS))
    if not blocks:
        print("no microbenchmark steps, skipping", filename)
        return
    main_step = ABLATION_TABLE[0][0].format(sf=sf)
    main_default = medians.get((main_step, "baseline"), {})
    rows = []
    for step_name, config, label in ABLATION_TABLE:
        step_name = step_name.format(sf=sf)
        values = medians.get((step_name, config))
        if values is None:
            note_missing(f"ablation table: no row {config} of {step_name}")
            continue
        cells = [plain_seconds(values[c]) if c in values else "--" for c in ABLATION_TABLE_COLUMNS]
        if step_name != main_step:
            own = medians.get((step_name, "baseline"), {})
            apart = [abs(own[c] / main_default[c] - 1) if c in own and c in main_default else None
                     for c in ABLATION_TABLE_COLUMNS if c in values]
            if not apart or any(a is None or a > ABLATION_DEFAULT_TOLERANCE for a in apart):
                note(f"ablation table: the default of {step_name} is not within {ABLATION_DEFAULT_TOLERANCE:.0%} of the main "
                     f"run's at the columns of {config}; row left out")
                continue
            pairs_columns = [c for c in ABLATION_TABLE_COLUMNS if c in values and c[0] == "random_pairs"]
            chosen = {m.group(1) if m else "not recorded" for c in pairs_columns
                      for text in strategies[(main_step, "baseline") + c]
                      for m in [re.search(r"pairs_cost_choice=(\w+)", text)]}
            if rule_off_of[step_name] and pairs_columns and chosen != {"lane_waves"}:
                note(f"ablation table: the main run's default did not run batches at the pairs column "
                     f"(pairs_cost_choice: {', '.join(sorted(chosen)) or 'no rows'}); row {config} of {step_name} left out")
                continue
            note(f"ablation table: {config} of {step_name} (pairs cost rule {'off' if rule_off_of[step_name] else 'on'}) "
                 f"under the main run's default: the main default chose batches, and that step's default is within "
                 f"{max(apart):.1%} of it")
        rows.append(f"{label} & " + " & ".join(cells) + r" \\")
    lines = [r"\begin{table}[t]\centering\scriptsize\setlength{\tabcolsep}{4pt}",
             r"\caption{One mechanism of the operator switched off or changed at a time, over the index at SF100 with 32 "
             r"threads unless stated: seconds per query for 65\,536 random pairs and for 1024 sources to every reachable "
             r"person, median of three runs; a dash where the point was not measured.}\label{tab:ablation}",
             r"\begin{tabular}{lrr}\toprule",
             r"configuration & 65\,536 pairs & 1024 sources $\times$ all \\ \midrule"]
    lines += rows
    lines.append(r"\bottomrule\end{tabular}\end{table}")
    write_table(filename, lines)


EXPLORE_VARIANTS = [("partitioned", "partitioned", "#2a78d6"), ("flat_ranges", "flat with ranges", "#eb6834"),
                    ("flat_locked", "flat locked", "#1baf7a"), ("flat_atomic", "flat atomic", "#eda100"),
                    ("flat_serial", "flat serial", "#e87ba4")]


def explore_scaling_figure(filename, sf="300"):
    """Seconds against threads (1 to 32) for the explore variants of the CSR ablation at one scale factor: 2,048
    random pairs (left) and 1,024 sources to every reachable person (right), index route, median of the repeats.
    Only rows of the steps microbench_explore_scaling_sf<sf> and microbench_explore_variants_sf<sf> are read. Both run
    with the pairs cost rule switched off (every row carries the setting, which is checked), so their "baseline"
    row is the partitioned variant at 32 threads of THIS configuration and is never pooled with the default of
    another step. The variant and the thread count are read from the row's settings, not from the config name."""
    panels = [("random_pairs", "2048", "2048 random pairs"), ("multi_source", "1024", "1024 sources × all")]
    series = defaultdict(lambda: defaultdict(list))   # (shape, count) -> (variant, threads) -> seconds
    statuses = defaultdict(set)
    seen_step = {}
    for kind, notes in (("scaling", "CSR ablation scaling"), ("variants", "CSR ablation variants")):
        step, path = pick(sf, rf"^microbench_explore_{kind}_sf{sf}$", "microbench_sf*_threads32_*.csv", notes=notes,
                          what=f"no step microbench_explore_{kind}_sf{sf}")
        if path is None:
            continue
        used = 0
        for r in read_rows(path):
            if r["system"] != "duckpgq_index":
                continue
            count = r["sources"] if r["shape"] == "multi_source" else r["pairs"]
            if (r["shape"], count) not in {(shape, c) for shape, c, _ in panels}:
                continue
            text = r["settings"]
            if RULE_OFF not in text:
                note(f"{path.name}: config {r['config']} runs with the pairs cost rule on; row not used")
                continue
            rest = text.replace(RULE_OFF, "").split()
            variant = next((m.group(1) for m in (re.match(r"^experimental_path_finding_operator_explore_variant='(\w+)'$", x) for x in rest) if m), "partitioned")
            threads = next((int(m.group(1)) for m in (re.match(r"^threads=(\d+)$", x) for x in rest) if m), int(r["threads"]))
            other = [x for x in rest if not re.match(r"^(threads=\d+|experimental_path_finding_operator_explore_variant='\w+')$", x)]
            if other:
                continue  # another switch of the ablation (partition geometry), not an explore variant
            key = ((r["shape"], count), (variant, threads))
            if seen_step.setdefault(key, step or path.name) != (step or path.name):
                note(f"{variant} at {threads} threads, {r['shape']} {count}: in two steps, taking {seen_step[key]}")
                continue
            statuses[key].add(r["status"])
            if r["status"] == "ok":
                series[key[0]][key[1]].append(float(r["query_s"]))
                used += 1
        note(f"{step or path.name}: {used} completed rows used")
    if not series:
        print("no explore-variant rows, skipping", filename)
        return
    for key, found in sorted(statuses.items()):
        if found != {"ok"}:
            note(f"{key[1][0]} at {key[1][1]} threads, {key[0][0]} {key[0][1]}: statuses {sorted(found)}")
    # one column of the paper: the two panels share the y axis and the legend below names the variants
    fig, axes = plt.subplots(1, 2, figsize=(3.33, 1.9), sharey=True, squeeze=False)
    for col, (ax, (shape, count, title)) in enumerate(zip(axes[0], panels)):
        data = series.get((shape, count), {})
        ax.set_xscale("log", base=2)
        ax.set_yscale("log")
        style_axes(ax)
        thread_counts = sorted({threads for _, threads in data})
        labels = []
        for variant, name, color in EXPLORE_VARIANTS:
            xs = [t for t in thread_counts if (variant, t) in data]
            if not xs:
                note_missing(f"SF{sf}, {title}: no rows of variant {variant}")
                continue
            ys = [statistics.median(data[(variant, t)]) for t in xs]
            missing = [t for t in (1, 2, 4, 8, 16, 32) if t not in xs]
            if missing:
                note_missing(f"SF{sf}, {title}: variant {variant} has no completed rows at threads {missing}")
            plot_series(ax, xs, ys, [], color, linewidth=1.7 if variant == "partitioned" else 1.1,
                        zorder=5 if variant == "partitioned" else 3)
        if thread_counts:
            ax.set_xticks(thread_counts)
            ax.set_xticklabels([str(t) for t in thread_counts], fontsize=6)
        ax.set_xticks([], minor=True)
        ax.set_yticks([0.2, 0.5, 1, 2, 5, 10, 20])
        ax.set_yticklabels(["0.2", "0.5", "1", "2", "5", "10", "20"], fontsize=6)
        ax.set_yticks([], minor=True)
        ax.tick_params(pad=1.5)
        ax.set_title(title, loc="left", fontsize=7.5)
        ax.set_xlabel("threads", fontsize=7)
        if col == 0:
            ax.set_ylabel("seconds per query", fontsize=7)
    handles = [Line2D([], [], color=c, linewidth=1.7 if k == "partitioned" else 1.1, marker="o", markersize=3,
                      markeredgecolor=SURFACE) for k, _, c in EXPLORE_VARIANTS]
    fig.legend(handles, [n for _, n, _ in EXPLORE_VARIANTS], loc="lower center", ncol=3, bbox_to_anchor=(0.5, -0.01),
               handlelength=1.6, columnspacing=0.9, handletextpad=0.4, fontsize=6, labelspacing=0.3)
    fig.tight_layout(rect=(0, 0.13, 1.0, 1.0), w_pad=0.8)
    save(fig, filename)


def scaling_column_figure(filename):
    """Figure 6 in one column: scale factors as rows, random pairs and sources x all as columns."""
    shapes = [("random_pairs", "random pairs", "pairs per query"),
              ("multi_source", "sources × all", "sources per query")]
    fig, axes = plt.subplots(3, 2, figsize=(3.3, 5.6), sharey=True, squeeze=False)
    used = []
    for row, sf in enumerate(SCALE_FACTORS):
        points = load("sweep_pairs", sf)
        for col, (shape, title, xlabel) in enumerate(shapes):
            ax = axes[row][col]
            counts = sorted({k[2] for k in points if k[1] == shape})
            ax.set_xscale("log", base=2)
            ax.set_yscale("log")
            ax.axhline(TIMEOUT_S, color=AXIS, linewidth=0.6)
            for system, name, color in ALL_SYSTEMS:
                if system in PAIRS_ONLY and shape == "multi_source":
                    continue
                xs, ys, exceeded_x = [], [], []
                for count in counts:
                    point = fastest_path(points, system, shape, count)
                    if point is None:
                        continue
                    if point["status"] == "ok":
                        xs.append(count)
                        ys.append(point["mean"])
                    elif point["status"] == "exceeded":
                        exceeded_x.append(count)
                if not xs and not exceeded_x:
                    continue
                if (system, name, color) not in used:
                    used.append((system, name, color))
                linewidth, alpha, zorder = emphasis(system)
                plot_series(ax, xs, ys, exceeded_x, color, linestyle=LINESTYLE.get(system, "-"),
                            linewidth=linewidth * 0.8, alpha=alpha, zorder=zorder)
            ax.set_ylim(0.001, 3000)
            ax.set_yticks([0.001, 0.1, 10, 1000])
            ax.set_yticklabels(["1 ms", "0.1 s", "10 s", "1000 s"], fontsize=6)
            ax.set_xticks(counts)
            ax.set_xticklabels([count_label(c) if c not in (2048, 16384) else "" for c in counts], fontsize=5.5)
            style_axes(ax)
            ax.tick_params(pad=1.5)
            if row == 0:
                ax.set_title(title, loc="left", fontsize=7.5)
            if row == 2:
                ax.set_xlabel(xlabel, fontsize=7)
            ax.annotate(f"SF{sf}", (0.97, 0.04), xycoords="axes fraction", fontsize=6.5, color=INK2, ha="right", va="bottom")
    handles = [Line2D([], [], color=c, linewidth=1.3, linestyle=LINESTYLE.get(k, "-"), marker="o", markersize=3,
                      markeredgecolor=SURFACE) for k, _, c in used]
    labels = [n for _, n, _ in used]
    handles.append(Line2D([], [], linestyle="none", marker="^", markersize=4.5, markerfacecolor=SURFACE, markeredgecolor=INK2))
    labels.append("timed out (600 s)")
    fig.legend(handles, labels, loc="lower center", ncol=3, bbox_to_anchor=(0.5, -0.005), handlelength=1.5,
               columnspacing=0.6, handletextpad=0.4, fontsize=5.4, labelspacing=0.3)
    fig.tight_layout(rect=(0, 0.11, 1.0, 1.0), h_pad=0.6, w_pad=0.6)
    save(fig, filename)


def concurrency_column_figure(filename):
    """Figure 7 in one column: scale factors as rows; left, single-pair throughput against clients; right, reader
    latency under a writer, median as the line and the p99 as a hollow marker."""
    columns = []
    for sf in SCALE_FACTORS:
        points = {}
        for r in throughput_rows(sf):
            points[(r["route"], int(r["clients"]))] = (float(r["queries_per_s"]), float(r["median_ms"]),
                                                       float(r["p99_ms"]), float(r.get("peak_rss_mib") or 0))
        columns.append((sf, points, concurrent_series(sf)))
    fig, axes = plt.subplots(3, 2, figsize=(3.3, 5.0), squeeze=False)
    for row, (sf, points, series) in enumerate(columns):
        left, right = axes[row][0], axes[row][1]
        for ax in (left, right):
            ax.set_xscale("log", base=2)
            ax.set_yscale("log")
            style_axes(ax)
            ax.tick_params(pad=1.5, labelsize=6)
        clients = sorted({c for _, c in points})
        peaks = {}
        for (system, name, color), route in zip(ROUTES, ("index", "build")):
            xs = [c for c in clients if (route, c) in points]
            if not xs:
                continue
            rates = [points[(route, c)][0] for c in xs]
            linewidth, alpha, zorder = emphasis(system)
            plot_series(left, xs, rates, [], color, linewidth=linewidth * 0.8, alpha=alpha, zorder=zorder)
            left.annotate(f"{rates[-1]:.0f}/s", (xs[-1], rates[-1]), xytext=(2, 3 if route == "index" else -3), textcoords="offset points",
                          fontsize=5.5, color=color, va="bottom" if route == "index" else "top", ha="right")
            peaks[route] = points[(route, xs[-1])][3] / 1024
        left.set_xticks(clients)
        left.set_xticklabels([str(c) for c in clients], fontsize=5.5)
        left.set_ylim(2, 20000)
        if peaks:
            left.annotate(f"SF{sf}, peak at 32 clients\nindex {peaks.get('index', 0):.1f}, build {peaks.get('build', 0):.1f} GiB", (0.03, 0.96),
                          xycoords="axes fraction", fontsize=5.5, color=INK2, va="top", ha="left", linespacing=1.2)
        readers = sorted(set(series["query_index"]) | set(series["query_build"]))
        for (system, name, color), kind in zip(ROUTES, ("query_index", "query_build")):
            xs = [r for r in readers if r in series[kind]]
            if not xs:
                continue
            medians = [series[kind][r][0] for r in xs]
            tails = [series[kind][r][1] for r in xs]
            linewidth, alpha, zorder = emphasis(system)
            plot_series(right, xs, medians, [], color, linewidth=linewidth * 0.8, alpha=alpha, zorder=zorder)
            right.vlines(xs, medians, tails, color=color, alpha=0.5 * alpha, linewidth=0.6, zorder=zorder - 1)
            right.plot(xs, tails, linestyle="none", marker="o", markersize=3, markerfacecolor=SURFACE,
                       markeredgecolor=color, markeredgewidth=0.9, alpha=alpha, zorder=zorder)
            right.annotate(f"{ms_label(medians[-1])}", (xs[-1], medians[-1]), xytext=(2, -3), textcoords="offset points",
                           fontsize=5.5, color=color, va="top", ha="right")
        both = [r for r in readers if r in series["query_index"] and r in series["query_build"]
                and series["query_index"][r][2] is not None and series["query_build"][r][2] is not None]
        if both:
            r = both[-1]
            right.annotate(f"writer's commit, {r} readers\n{keyed_commit_label(sf, r)} ms\nbuild {ms_label(series['query_build'][r][2])} ms",
                           (0.03, 0.96), xycoords="axes fraction", fontsize=5.5, color=INK2, va="top", ha="left", linespacing=1.2)
        right.set_xticks(readers)
        right.set_xticklabels([str(r) for r in readers], fontsize=5.5)
        right.set_ylim(1, 20000)   # the index's median at SF10 is under 5 ms
        if row == 0:
            left.set_title("queries per second", loc="left", fontsize=7.5)
            right.set_title("latency under a writer (ms)", loc="left", fontsize=7.5)
        if row == 2:
            left.set_xlabel("clients, one pair each", fontsize=7)
            right.set_xlabel("readers, 1 source → 1024", fontsize=7)
    handles = [Line2D([], [], color=c, linewidth=1.3, marker="o", markersize=3, markeredgecolor=SURFACE) for _, _, c in ROUTES]
    handles.append(Line2D([], [], linestyle="none", marker="o", markersize=3, markerfacecolor=SURFACE,
                          markeredgecolor=INK2, markeredgewidth=0.9))
    fig.legend(handles, [n for _, n, _ in ROUTES] + ["p99"], loc="lower center", ncol=3,
               bbox_to_anchor=(0.5, -0.005), handlelength=1.8, columnspacing=1.0, fontsize=6.3)
    fig.tight_layout(rect=(0, 0.05, 1.0, 1.0), h_pad=0.6, w_pad=0.8)
    save(fig, filename)



def save(fig, filename):
    """The PDF goes to the figures directory; a PNG preview is written only where DUCKPGQ_PREVIEW_DIR points, so
    paper/figures holds nothing the build does not read"""
    FIGURES.mkdir(parents=True, exist_ok=True)
    fig.savefig(FIGURES / f"{filename}.pdf")
    preview = os.environ.get("DUCKPGQ_PREVIEW_DIR")
    if preview:
        Path(preview).mkdir(parents=True, exist_ok=True)
        fig.savefig(Path(preview) / f"{filename}.png", dpi=220)
    plt.close(fig)
    print(f"wrote {FIGURES / filename}.pdf")


def produce(name, function, *args):
    """Run one output under its name: the steps and files it reads and what it misses are printed beneath it. An
    output that raises is reported and the others still run; the script then exits with status 1."""
    CURRENT_OUTPUT[0] = name
    print(f"\n== {name}")
    try:
        function(*args)
    except Exception as error:  # noqa: BLE001  (reported, and the exit status says so)
        import traceback
        traceback.print_exc()
        FAILED.append(name)
        print(f"   FAILED {name}: {type(error).__name__}: {error}")
    CURRENT_OUTPUT[0] = None


if __name__ == "__main__":
    print(f"results: {RESULTS}")
    if STEP_MODE:
        origins = defaultdict(int)
        for entry in STEPS.values():
            origins[entry["origin"]] += 1
        print("selection: by step, " + "; ".join(f"{count} steps from {origin}" for origin, count in sorted(origins.items())))
    else:
        print(f"selection: NEWEST FILE PER PATTERN (no step logs with a result line under {logs_dir()}); files of "
              f"other runs and of other steps with the same pattern are not told apart in this mode")
    for line in STEP_NOTES:
        print(f"   note: {line}")
    # The figures and tables the paper includes (paper/figures, paper/tables)
    produce("figure teaser", teaser_bi19_scales_figure, "teaser")
    produce("figure scaling_column", scaling_column_figure, "scaling_column")
    produce("figure concurrency_column", concurrency_column_figure, "concurrency_column")
    produce("figure explore_scaling", explore_scaling_figure, "explore_scaling")
    produce("table graphalytics", graphalytics_table, "graphalytics")
    produce("table ldbc_queries", ldbc_table, "ldbc_queries")
    produce("table fixed_costs", fixed_costs_table, "fixed_costs")
    produce("table update_stream", update_stream_table, "update_stream")
    produce("table ablation", ablation_table, "ablation")
    # Diagnostic figures and the earlier table layouts are not part of the paper. They are written only when
    # DUCKPGQ_EXTRA_DIR names a directory for them, never into paper/.
    extra = os.environ.get("DUCKPGQ_EXTRA_DIR")
    if extra:
        FIGURES = TABLES = Path(extra)
        produce("extra random_pairs", sweep_figure, "random_pairs", "pairs per query", "random_pairs",
                "Bound pairs: n random pairs per query; the other systems on their best path")
        produce("extra sources_all", sweep_figure, "multi_source", "sources per query (each to every person)", "sources_all",
                "Sources × all persons: distances to every reachable vertex from k sources")
        produce("extra ldbc_queries", ldbc_figure, "ldbc_queries")
        produce("extra client_threads", client_threads_figure, "client_threads")
        produce("extra speedup", speedup_figure, "speedup")
        produce("extra teaser_pairs", teaser_figure, "teaser_pairs")
        produce("extra teaser_bi19_sf300", teaser_bi19_figure, "teaser_bi19_sf300")
        produce("extra scaling", scaling_figure, "scaling")
        produce("extra throughput", throughput_figure, "throughput")
        produce("extra first_query", first_query_figure, "first_query")
        produce("extra updates", updates_figure, "updates")
        produce("extra updates_timeline", updates_timeline_figure, "updates_timeline")
        produce("extra graphalytics", graphalytics_figure, "graphalytics")
        produce("extra concurrent", concurrent_figure, "concurrent")
        produce("extra fold_timeline", fold_timeline_figure, "fold_timeline")
        produce("extra throughput_clients", client_throughput_figure, "throughput_clients")
        produce("extra scaling_grid", scaling_grid_figure, "scaling_grid")
        produce("extra concurrency", concurrency_figure, "concurrency")
        produce("extra table random_pairs", sweep_table, "random_pairs", "random_pairs",
                r"Shortest-path lengths for $n$ random pairs per query, median of three runs, 32 threads, 600\,s timeout; "
                r"rows marked conn.\ split the pairs over 32 client connections.", "tab:random-pairs", "system / pairs")
        produce("extra table sources_all", sweep_table, "multi_source", "sources_all",
                r"Distances from $k$ sources to every reachable person, median of three runs; n/r: not run above 500M pairs.",
                "tab:sources-all", "system / sources")
    print("\n== summary")
    print("not produced any more: table numbering, figure crossover_sf100 (and the diagnostic crossover figure)")
    if any(MISSING.values()):
        print("cells and points left empty because their input is not there:")
        for name, items in MISSING.items():
            for item in items:
                print(f"   {name}: {item}")
    else:
        print("no missing inputs")
    if FAILED:
        print(f"FAILED outputs: {', '.join(FAILED)}")
        sys.exit(1)
