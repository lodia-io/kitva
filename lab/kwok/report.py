#!/usr/bin/env python3
"""One Markdown table of runs of run.sh: a column for each run, a row for each figure.

usage: report.py <run directory>...

On S3 Standard and S3 Express it also prices the journal's requests at rest for a month, checkpoints among them.
A journal with no price below gets its requests and no price.
A directory that cannot be read is named on stderr, leaves the others in the table and makes the exit status 1.
"""
import math
import re
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

# Prices in US dollars of eu-central-1, from AWS's price list published 2026-12-10, read on the day below.
# write: a PUT, COPY, POST or LIST request. read: a GET request. upload_gb: a GB of a request's upload, all its bytes.
PRICES_READ = "2026-12-14"
PRICES = {
    "S3 Standard": {"write": 5.40e-6, "read": 4.30e-7, "upload_gb": 0.0},
    "S3 Express": {"write": 1.22e-6, "read": 3.23e-8, "upload_gb": 0.00346},
}

MONTH = 730 * 3600
GB = 2**30
# A checkpoint comes after CHECKPOINT_SEGMENTS appends and one more for each STORED_PER_SEGMENT bytes the last one
# stored, MOST_SEGMENTS at most (internal/server/server.go).
CHECKPOINT_SEGMENTS = 4096
STORED_PER_SEGMENT = 4096
MOST_SEGMENTS = 20_000
PART_BYTES = 6 * 2**20
# What a checkpoint and the collection after it send (internal/ledger/checkpoint.go), each a write: the create of its
# header object; the lists of the checkpoints and of the pins; the replace of the lock that raises its floor; and the
# delete of the objects it lets go. A trim, which is a DeleteObjects too, for each 100 of the segments it lets go, and
# a create of a part for each PART_BYTES of its upload come on top.
CHECKPOINT_REQUESTS = {"create": 1, "list": 2, "replace": 1, "delete": 1}
OPS = ("append", "replace", "list", "trim", "create", "delete", "get", "read")

BEFORE = (
    ("nodes_ready_s", "nodes Ready after their creation (s)", "{:.1f}", 1),
    ("pods_available_s", "pods available after their creation (s)", "{:.1f}", 1),
    ("nodes_not_ready", "nodes not Ready a minute later", "{:,.0f}", 1),
    ("store_rss_mib", "the store's resident memory (MiB)", "{:,.0f}", 1),
    ("apiserver_rss_mib", "kube-apiserver's resident memory (MiB)", "{:,.0f}", 1),
    ("store_bytes", "the store's size (MB): etcd's database, the weight of what lives in Kitva", "{:,.1f}", 1e6),
    ("create_p50_ms", "a create through the API server, median (ms)", "{:.1f}", 1),
    ("create_p90_ms", "a create through the API server, 90th percentile (ms)", "{:.1f}", 1),
    ("put_p50_ms", "a put straight to the store, median (ms)", "{:.2f}", 1),
)
AFTER = (
    ("stop_s", "the store stopped in (s)", "{:.1f}", 1),
    ("serve_s", "the store serving again after (s)", "{:.1f}", 1),
    ("whole_s", "the cluster whole again after the store served (s)", "{:.1f}", 1),
)
MONEY = ("requests at rest, a month ($)", "checkpoints, a month ($)", "together, a month ($)")
STEP = re.compile(r"-|[1-9][0-9]*:[1-9][0-9]*")
TEXT = ("store", "failed")


def finite(value):
    try:
        return math.isfinite(float(value))
    except ValueError:
        return False


def load(directory):
    """The run's figures as {step: {figure: text}}, the step "-" holding what is true of the whole run."""
    path = Path(directory) / "result.tsv"
    if not path.is_file():
        raise ValueError(f"{path} is missing")
    steps = {}
    for line in path.read_text().splitlines():
        parts = line.split("\t", 2)
        if len(parts) != 3:
            raise ValueError(f"{path} has a line that is not a step, a figure and a value: {line!r}")
        step, key, value = parts
        if not STEP.fullmatch(step):
            raise ValueError(f"{path} has the step {step!r}, which is neither - nor NODES:PODS")
        if key not in TEXT and not finite(value):
            raise ValueError(f"{path} has {key} {value!r} at step {step}, which is not a number")
        steps.setdefault(step, {})[key] = value
    if "store" not in steps.get("-", {}):
        raise ValueError(f"{path} does not say which store the run used")
    try:
        store_kind(steps["-"]["store"])
    except ValueError as e:
        raise ValueError(f"{path} names a store that is no URL: {e}") from e
    return steps


def read(directories):
    """The runs that can be read as (name, steps), and what is wrong with each directory that cannot be."""
    runs, problems = [], []
    for directory in directories:
        try:
            runs.append((Path(directory).name, load(directory)))
        except (OSError, ValueError) as e:
            problems.append(f"report.py: {e}")
    return runs, problems


def store_kind(url):
    """The store by its URL: etcd, or a journal, which has a price when it is AWS's S3."""
    if url == "etcd":
        return "etcd"
    parts = urlsplit(url)
    if parts.scheme == "s3" and "endpoint" not in parse_qs(parts.query):
        return "S3 Express" if parts.netloc.endswith("--x-s3") else "S3 Standard"
    return parts.scheme + "://"


def rates(figures):
    """Requests a second at rest by kind, or None where the store counts none."""
    if "quiet_s" not in figures:
        return None
    return {op: float(figures.get("requests_" + op, 0)) / float(figures["quiet_s"]) for op in OPS}


def price(kind, figures):
    """The month's price of the window's appends and reads and of the checkpoints, or None where kind has no price.

    A checkpoint and its collection come once in thousands of appends, so whether the window holds one is chance: the
    window prices only the appends and the reads, and a checkpoint is priced from its appends' rate.
    """
    rate = rates(figures)
    if kind not in PRICES or rate is None:
        return None
    p = PRICES[kind]
    requests = MONTH * (rate["append"] * p["write"] + (rate["get"] + rate["read"]) * p["read"])
    upload = float(figures["store_bytes"])
    segments = min(MOST_SEGMENTS, CHECKPOINT_SEGMENTS + upload // STORED_PER_SEGMENT)
    writes = sum(CHECKPOINT_REQUESTS.values()) + math.ceil(segments / 100) + upload // PART_BYTES
    checkpoint = writes * p["write"] + upload / GB * p["upload_gb"]
    return requests, MONTH * rate["append"] / segments * checkpoint


def column(kind, figures, ops):
    """The cells of one run at one step by their label."""
    cells = {}
    for key, label, fmt, divisor in BEFORE + AFTER:
        if key in figures:
            cells[label] = fmt.format(float(figures[key]) / divisor)
    rate = rates(figures)
    for op in ops:
        if rate is not None:
            cells[f"{op} requests a second at rest"] = f"{rate[op]:.2f}"
    priced = price(kind, figures)
    if priced:
        cells.update(zip(MONEY, (f"{v:,.2f}" for v in (*priced, sum(priced)))))
    return cells


def render(runs):
    kinds = [store_kind(steps["-"]["store"]) for _, steps in runs]
    header = [""] + [name for name, _ in runs]
    rows = [["store"] + kinds]
    if any("failed" in figures for _, steps in runs for figures in steps.values()):
        rows.append(["ended with"] + [next((f["failed"] for f in steps.values() if "failed" in f), "-") for _, steps in runs])
    ordered = []
    for _, steps in runs:
        ordered += [step for step in steps if step != "-" and step not in ordered]
    for step in ordered:
        nodes, pods = step.split(":")
        rows.append([f"**{int(nodes):,} nodes, {int(pods):,} pods**"] + [""] * len(runs))
        figures = [steps.get(step, {}) for _, steps in runs]
        ops = [op for op in OPS if any((rates(f) or {}).get(op, 0) > 0 for f in figures)]
        cells = [column(kind, f, ops) for kind, f in zip(kinds, figures)]
        labels = [label for _, label, _, _ in BEFORE] + [f"{op} requests a second at rest" for op in ops] + list(MONEY)
        labels += [label for _, label, _, _ in AFTER]
        for label in labels:
            if any(label in c for c in cells):
                rows.append([label] + [c.get(label, "-") for c in cells])
    lines = ["| " + " | ".join(row) + " |" for row in [header, *rows]]
    lines.insert(1, "|" + "---|" * len(header))
    if not any(row[0] in MONEY for row in rows):
        return "\n".join(lines)
    note = (
        f"Prices of eu-central-1 read on {PRICES_READ}, a month of 730 hours. The requests at rest are the window's appends and reads; "
        f"a checkpoint, one in {CHECKPOINT_SEGMENTS:,} appends and one more for each {STORED_PER_SEGMENT // 2**10} KiB of its upload, "
        f"{MOST_SEGMENTS:,} at most, is priced as the create of its header object and of a part for each "
        f"{PART_BYTES // 2**20} MiB of its upload, its upload, the {sum(CHECKPOINT_REQUESTS.values()) - 1} other requests of its collection "
        "and a trim for each 100 appends. "
        "Its upload is counted at the weight of what lives, which beside the keys and values counts 256 bytes for each version and each lease, "
        "and as if nothing compressed it. The upload of the appended bytes, under 1 % of the figure, is not counted."
    )
    return "\n".join([*lines, "", note])


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    runs, problems = read(sys.argv[1:])
    for problem in problems:
        print(problem, file=sys.stderr)
    if runs:
        print(render(runs))
    sys.exit(1 if problems else 0)
