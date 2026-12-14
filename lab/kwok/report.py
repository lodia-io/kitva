#!/usr/bin/env python3
"""One Markdown table of runs of run.sh: a column for each run, a row for each figure.

usage: report.py <run directory>...

On S3 Standard and S3 Express it also prices the journal's requests at rest for a month, checkpoints among them.
A journal with no price below gets its requests and no price.
"""
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

# Prices in US dollars of eu-central-1, from AWS's price list published 2026-12-10, read on the day below.
# write: a PUT, COPY, POST or LIST request. read: a GET request. upload_gb: a GB of a request's upload past 512 KiB.
PRICES_READ = "2026-12-14"
PRICES = {
    "S3 Standard": {"write": 5.40e-6, "read": 4.30e-7, "upload_gb": 0.0},
    "S3 Express": {"write": 1.22e-6, "read": 3.23e-8, "upload_gb": 0.00346},
}

MONTH = 730 * 3600
GB = 2**30
UNPRICED_BYTES = 512 * 1024
CHECKPOINT_SEGMENTS = 4096
OPS = ("append", "replace", "list", "trim", "create", "delete", "get", "read")
WRITES = ("append", "replace", "list", "trim")
READS = ("get", "read")

BEFORE = (
    ("nodes_ready_s", "nodes Ready after their creation (s)", "{:.1f}", 1),
    ("pods_available_s", "pods available after their creation (s)", "{:.1f}", 1),
    ("nodes_not_ready", "nodes not Ready a minute later", "{:,.0f}", 1),
    ("store_rss_mib", "the store's resident memory (MiB)", "{:,.0f}", 1),
    ("apiserver_rss_mib", "kube-apiserver's resident memory (MiB)", "{:,.0f}", 1),
    ("store_bytes", "the store's size (MB): etcd's database, Kitva's live keys and values", "{:,.1f}", 1e6),
    ("create_p50_ms", "a create through the API server, median (ms)", "{:.1f}", 1),
    ("create_p90_ms", "a create through the API server, 90th percentile (ms)", "{:.1f}", 1),
    ("put_p50_ms", "a put straight to the store, median (ms)", "{:.1f}", 1),
)
AFTER = (
    ("stop_s", "the store stopped in (s)", "{:.1f}", 1),
    ("serve_s", "the store serving again after (s)", "{:.1f}", 1),
    ("whole_s", "the cluster whole again after the store served (s)", "{:.1f}", 1),
)
MONEY = ("requests at rest, a month ($)", "checkpoints, a month ($)", "together, a month ($)")


def load(directory):
    """The run's figures as {step: {figure: text}}, the step "-" holding what is true of the whole run."""
    path = Path(directory) / "result.tsv"
    if not path.is_file():
        sys.exit(f"report.py: {path} is missing")
    steps = {}
    for line in path.read_text().splitlines():
        step, figure, value = line.split("\t", 2)
        steps.setdefault(step, {})[figure] = value
    return steps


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
    """The month's price of the requests at rest and of the checkpoints, or None where kind has no price."""
    rate = rates(figures)
    if kind not in PRICES or rate is None:
        return None
    p = PRICES[kind]
    requests = MONTH * (sum(rate[op] for op in WRITES) * p["write"] + sum(rate[op] for op in READS) * p["read"])
    # A create is a checkpoint, and whether one falls in the window is chance: one comes every CHECKPOINT_SEGMENTS appends.
    upload = max(0.0, float(figures["store_bytes"]) - UNPRICED_BYTES) / GB * p["upload_gb"]
    checkpoints = MONTH * rate["append"] / CHECKPOINT_SEGMENTS * (p["write"] + upload)
    return requests, checkpoints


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


def render(directories):
    runs = [(Path(d).name, load(d)) for d in directories]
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
    if not any(kind in PRICES for kind in kinds):
        return "\n".join(lines)
    note = f"Prices of eu-central-1 read on {PRICES_READ}, a month of 730 hours, a checkpoint every {CHECKPOINT_SEGMENTS:,} appends."
    return "\n".join([*lines, "", note])


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    print(render(sys.argv[1:]))
