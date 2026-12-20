"""What in a scenario's result is a fault: something Kitva promises that the run did not see."""

COPY_SECONDS = 5
# WRITES is more than a tenant at rest writes of its own while it is forked.
WRITES = 10


def takeover(r):
    first, after, zombie = r["pods when the new site first served"], r["after"], r.get("the first site afterwards", {})
    stale = {what: after[what] for what in ("secret s1", "configmap c1", "configmap c2") if after[what] != "after"}
    return lost(r) + [fault for found, fault in (
        (not r["what the tenant asked for before the loss runs"], "what the tenant asked for before the loss does not run"),
        (not first["the pod created seconds before the loss exists"], "the pod created before the loss is gone"),
        (not first["the pod deleted seconds before the loss is gone or going"], "the pod deleted before the loss is back"),
        (stale, f"not as acknowledged before the loss: {stale}"),
        (after["pods made anew that nobody asked for"], f"pods made anew: {after['pods made anew that nobody asked for']}"),
        (after["pods restarted"], f"pods restarted: {after['pods restarted']}"),
        (after["kubelet restarted"], "the kubelet restarted"),
        # The kubelet stays with a frozen site's API server, which wakes with a scratch that works, until the lab removes it,
        # about as late as the new site's controller manager gives a node up.
        (r["scenario"] != "frozen" and r["node not Ready or tainted, samples"], f"the node was not Ready or tainted: {r['node not Ready or tainted, samples'][:2]}"),
        (not r["the node is Ready in the end"], "the node is not Ready in the end"),
        (r["nobody answered for the node, samples"], f"the new site did not answer for the node: {r['nobody answered for the node, samples'][:2]}"),
        (not r["client"]["last acknowledged before the loss"], "the client had no write acknowledged before the loss"),
        (not r["client"]["acknowledged by the new site"], "the new site acknowledged no write of the client"),
        (not r["client"]["resourceVersions seen by the client, in order"], "the client saw a resourceVersion go back"),
        (zombie.get("acknowledged by site A"), f"the replaced site acknowledged {zombie.get('acknowledged by site A')} writes"),
        (zombie.get("zombie field on site B") is not None, "a write of the replaced site is in the new one"),
    ) if found]


def lost(r):
    n = r["client"]["acknowledged writes lost"]
    return [f"acknowledged writes lost: {n}"] if n else []


def alive(r):
    return lost(r) + [fault for found, fault in (
        (r["site B's ledger led"], "the second site's ledger led while the first site served"),
        (not r["site A still leads"], "the first site's ledger stopped leading"),
        (r["client"]["failed"], f"writes that failed beside the second site: {len(r['client']['failed'])}"),
    ) if found]


def fork(r):
    wanted = {
        "ConfigMaps of the namespace: the same names and UIDs": True,
        "pods: the same names and UIDs": True,
        "a write on the fork": 201,
        "a delete on the fork": 200,
        "the source has the fork's ConfigMap": 404,
        "the source still has the Deployment": 200,
        "the source's pods all still run": True,
    }
    behind = r["the fork's revision"] < r["the source's revision"]
    return behind * ["the fork's revision is below the source's"] + [f"{what}: {r[what]} and not {want}" for what, want in wanted.items() if r[what] != want]


def copy(r):
    source, copied = r["the source at the fork's revision"], r["the copy at the fork's revision"]
    took = r["the fork's command and the node's lead together, s"]
    return fork(r) + [fault for found, fault in (
        (source != copied, f"the copy at the fork's revision holds {copied} and not {source}"),
        ("checkpoint" not in r["the bucket, fork prefix"], "the second bucket holds no checkpoint of the copy"),
        (r["the fork's revision"] < r["the source's revision"] + WRITES, "no client wrote to the source while the fork read it"),
        (r["the source's revision once the fork had ended"] < r["the fork's revision"] + WRITES, "no client wrote to the source while the fork wrote the copy"),
        (took > COPY_SECONDS, f"the fork and its node took {took} s, more than {COPY_SECONDS}"),
    ) if found]


def latency(r):
    return [f"{row['store']}: {what}" for row in r["rows"] for found, what in (
        (row["one write at a time through the API server, ms"]["failed"], "writes failed"),
        (row["1000 creates from 16 clients through the API server"]["created"] != 1000, "creates failed"),
    ) if found]


def cold(r):
    return [f"{row['entries written']} entries: a start {start['after']} holds revision {start['revision']} and not {row['revision']}"
            for row in r["rows"] for start in row["starts"] if start["revision"] != row["revision"]]


def same_writer(row):
    return [] if row["the ledger is the writer it was, in the term it was"] else ["the ledger lost its lock"]


def faults(scenario, result):
    return {
        "lost": takeover, "silent": takeover, "frozen": takeover, "planned": takeover,
        "alive": alive, "fork": fork, "copy": copy, "latency": latency, "cold": cold,
        "budget": lambda r: [fault for row in r["rows"] for fault in same_writer(row)],
        "soak": lambda r: lost(r) + same_writer(r),
    }.get(scenario, lambda _: [])(result)
