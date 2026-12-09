#!/usr/bin/env python3
"""The numbers results.md tabulates, from results/<scenario>-<label>.json. usage: summary.py <label>..."""
import json
import pathlib
import sys

RESULTS = pathlib.Path(__file__).resolve().parent / "results"


def load(scenario, label):
    f = RESULTS / f"{scenario}-{label}.json"
    return json.loads(f.read_text()) if f.exists() else None


def mark(r, *words):
    for at, name in r.get("timeline", []):
        if all(w in name for w in words):
            return at
    return None


def takeover(r):
    c = r.get("client", {})
    out = {"leads": mark(r, "site B's ledger leads"), "API": mark(r, "site B's API server ready"),
           "no answer": c.get("longest time without an acknowledged write, s"), "lost": c.get("acknowledged writes lost"),
           "write p50/p99": c.get("a write's latency before the loss, ms")}
    first = r.get("the first site afterwards")
    if first:
        out["A acked"] = f'{first.get("acknowledged by site A")} of {first.get("writes sent to site A's API server")}'
        out["A ledger"] = first.get("site A's ledger container")
    return out


def summary(label):
    out = {}
    for s in ("lost", "silent", "frozen", "planned"):
        if r := load(s, label):
            out[s] = takeover(r)
    if r := load("alive", label):
        c = r["client"]
        out["alive"] = {"B led": r["site B's ledger led"], "acked": f'{c["acknowledged"]} of {c["attempts"]}'}
    if r := load("branch", label):
        out["branch"] = [at for at, _ in r["timeline"]]
    if r := load("latency", label):
        for row in r["rows"]:
            one, burst, puts = (row["one write at a time through the API server, ms"], row["1000 creates from 16 clients through the API server"],
                                row["5000 puts of 1 KiB from 16 clients, past the API server"])
            out[f'latency {row["store"]}'] = {"one write p50/p99": (one["p50"], one["p99"]), "creates/s": burst["per second"], "puts/s": puts["per_second"],
                                              "put p50/p99": (puts["p50_ms"], puts["p99_ms"]), "memory": row["memory"]}
    if r := load("cold", label):
        for row in r["rows"]:
            key = f'cold {row["entries written"]}{" +ckpt" if row["a checkpoint after them"] else ""}'
            fill = row["the fill"]
            out[key] = {"starts": [s["leads after, s"] for s in row["starts"]], "gets": [s["bucket requests"].get("get") for s in row["starts"]], "reads": [s["bucket requests"].get("read") for s in row["starts"]],
                        "fill/s": fill and fill["per_second"], "resident": [row["the first site's resident MiB"]] + [s["resident MiB"] for s in row["starts"]]}
    return out


for label in sys.argv[1:]:
    print(f"== {label}")
    for k, v in summary(label).items():
        print(f"  {k}: {json.dumps(v)}")
