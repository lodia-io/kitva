#!/usr/bin/env python3
"""The ledger lab's scenarios; each starts from nothing and writes results/<scenario>-<label>.json.

A run fails when a wait runs out or when its result holds a fault, as faults.py names them; scratch, idle and stream
measure, and have none.

usage: run.py lost <label>       the serving site dies, with everything it held; another starts from the journal alone
       run.py alive <label>      a second site is started while the first serves: who may write
       run.py silent <label>     the first site loses the journal and its clients, and lives on; the second takes over
       run.py frozen <label>     the first site hangs; the second takes over; the first wakes up
       run.py planned <label>    the tenant is moved on purpose

       run.py cold <label>       the time a ledger needs to start from the journal, by how much it has to replay
       run.py budget <label>     what an idle tenant asks of the bucket in ten minutes, and where its writes go
       run.py latency <label>    a write's latency and a burst's rate, on etcd with a volume and on the ledger
       run.py fork <label>       a fork of the tenant while it serves, with an API server of its own
       run.py copy <label>       the same tenant grown to 100 MiB and forked into another bucket while a client writes to it: every key compared, and what the fork and its node took
       run.py scratch <label>    the scratch alone is restarted, empty, under a site that runs
       run.py idle <label>       what a tenant at rest asks of its API server with no controller manager and scheduler
       run.py stream <label>     5,000 ConfigMaps of 10 KiB listed by an API server with and without EtcdRangeStream: the list's time and the ledger's peak memory
       run.py soak <label>       a tenant at rest with a steady client for hours: the tail of writes and of the bucket
"""
import base64
import datetime
import http.client
import io
import json
import os
import pathlib
import re
import ssl
import statistics
import subprocess
import sys
import tarfile
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from faults import faults

LAB = pathlib.Path(__file__).resolve().parent
WORK = LAB / ".work"
PKI = WORK / "pki"
KUBECONFIG = str(WORK / "admin.kubeconfig")
TOOL = str(WORK / "bin" / "lltool")
MERGE = "application/merge-patch+json"
PODS = "/api/v1/namespaces/app/pods"
LEASE = "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/sl-node"
DOOR = 27910
HELD = "the counter in site B's ledger before any API server"
SAME_WRITER = "the ledger is the writer it was, in the term it was"
N = {"a": 2, "b": 3, "c": 4}

_ctx = None


def port(site, what):
    return 27900 + N[site] * 10 + what


def sh(*args, check=True, timeout=900, env=None):
    full = dict(os.environ, **env) if env else None
    done = subprocess.run(list(args), capture_output=True, text=True, timeout=timeout, env=full)
    if check and done.returncode != 0:
        raise RuntimeError(f"{' '.join(args)}: {(done.stderr or done.stdout).strip()[-400:]}")
    return done.stdout


def ll(*args, **env):
    return sh("bash", str(LAB / "lab.sh"), *args, env={k: str(v) for k, v in env.items() if v is not None} or None)


def api(method, path, body=None, ctype="application/json", timeout=5, at=DOOR):
    global _ctx
    if _ctx is None:
        _ctx = ssl.create_default_context(cafile=str(PKI / "ca.crt"))
        _ctx.load_cert_chain(str(PKI / "admin.crt"), str(PKI / "admin.key"))
        _ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
    conn = http.client.HTTPSConnection("127.0.0.1", at, context=_ctx, timeout=timeout)
    try:
        headers = {"Accept": "application/json"}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = ctype
        conn.request(method, path, body=data, headers=headers)
        response = conn.getresponse()
        raw = response.read()
        try:
            return response.status, json.loads(raw)
        except ValueError:
            return response.status, raw.decode(errors="replace")
    finally:
        conn.close()


def ready(at=DOOR):
    try:
        return api("GET", "/readyz", timeout=2, at=at)[0] == 200
    except Exception:  # noqa: BLE001
        return False


def wait(what, timeout, step=0.05):
    start = time.time()
    while time.time() - start < timeout:
        try:
            if what():
                return time.time() - start
        except Exception:  # noqa: BLE001
            pass
        time.sleep(step)
    return None


def must(what, timeout, name, step=0.2):
    took = wait(what, timeout, step)
    if took is None:
        raise RuntimeError(f"timed out after {timeout}s: {name}")
    return took


def metrics(site):
    """The ledger's own metrics and its resident memory, as {name{labels}: value}."""
    with urllib.request.urlopen(f"http://127.0.0.1:{port(site, 1)}/metrics", timeout=2) as response:
        out = {}
        for line in response.read().decode().splitlines():
            if line.startswith(("kitva_", "process_resident_memory_bytes ")):
                name, _, value = line.rpartition(" ")
                out[name] = float(value)
        return out


def leads(site):
    try:
        return metrics(site).get("kitva_writer") == 1
    except Exception:  # noqa: BLE001
        return False


def bucket_ops(site):
    m = metrics(site)
    out = {}
    for name, value in m.items():
        found = re.match(r'kitva_journal_requests_total\{op="([a-z_]+)"\}', name)
        if found:
            out[found.group(1)] = int(value)
    return out


def tool(*args, check=True):
    return sh(TOOL, *args, check=check, timeout=700)


def rev(site, what=0):
    return int(tool("rev", f"127.0.0.1:{port(site, what)}").strip())


def probe_in_ledger(site):
    """The counter as the site's ledger holds it, read past the API server."""
    raw = subprocess.run([TOOL, "get", f"127.0.0.1:{port(site, 0)}", "/registry/configmaps/app/probe"], capture_output=True).stdout
    found = re.search(rb"\x12.\n\x01n\x12.([0-9]+)", raw, re.S)
    return int(found.group(1)) if found else None


def pod(name):
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": "app"},
        "spec": {
            "terminationGracePeriodSeconds": 1,
            "dnsPolicy": "Default",
            "containers": [{"name": "c", "image": "registry.k8s.io/pause:3.10", "imagePullPolicy": "Never"}],
        },
    }


def pods(at=DOOR):
    status, body = api("GET", PODS, at=at)
    if status != 200:
        raise RuntimeError(f"pods: {status}")
    out = {}
    for item in body["items"]:
        statuses = item.get("status", {}).get("containerStatuses") or [{}]
        out[item["metadata"]["name"]] = {
            "uid": item["metadata"]["uid"],
            "phase": item.get("status", {}).get("phase"),
            "container": (statuses[0].get("containerID") or "").replace("containerd://", ""),
            "restarts": statuses[0].get("restartCount"),
            "rev": (item["metadata"].get("annotations") or {}).get("rev"),
            "deleting": "deletionTimestamp" in item["metadata"],
        }
    return out


def containers():
    raw = sh("docker", "exec", "sl-node", "crictl", "ps", "-o", "json")
    out = {}
    for c in json.loads(raw).get("containers", []):
        labels = c.get("labels", {})
        if labels.get("io.kubernetes.pod.namespace") == "app" and c.get("state") == "CONTAINER_RUNNING":
            out[labels["io.kubernetes.pod.name"]] = c["id"]
    return out


def node(at=DOOR):
    status, body = api("GET", "/api/v1/nodes/sl-node", at=at)
    if status != 200:
        return {"status": status}
    conditions = {c["type"]: c["status"] for c in body.get("status", {}).get("conditions", [])}
    return {
        "status": 200,
        "uid": body["metadata"]["uid"],
        "ready": conditions.get("Ready"),
        "taints": [t["key"] for t in body.get("spec", {}).get("taints", [])],
    }


def lease():
    status, body = api("GET", LEASE)
    if status != 200:
        return None
    renew = body["spec"]["renewTime"]
    parsed = datetime.datetime.strptime(renew, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=datetime.timezone.utc)
    return parsed.timestamp()


def kubelet_pid():
    return sh("docker", "exec", "sl-node", "systemctl", "show", "kubelet", "-p", "MainPID", "--value").strip()


def value(kind, name):
    status, body = api("GET", f"/api/v1/namespaces/app/{kind}/{name}")
    if status != 200:
        return f"absent ({status})"
    v = body.get("data", {}).get("v", body.get("data", {}).get("n"))
    if kind == "secrets" and v is not None:
        return base64.b64decode(v).decode()
    return v


def kubelet_log(since):
    stamp = datetime.datetime.fromtimestamp(since, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    raw = sh("docker", "exec", "sl-node", "journalctl", "-u", "kubelet", "--no-pager", "--utc", "--since", stamp, check=False)
    keep = re.compile(r"resource version|esourceVersion|[Ww]atch|[Rr]eflector|connection|lease|not found|refused", re.I)
    return [line[:300] for line in raw.splitlines() if keep.search(line)]


def ledger_log(site, pattern=r"lock|writer|supersed|standing|checkpoint|collect|stopped|ERROR|WARN"):
    logs = subprocess.run(["docker", "logs", f"sl-{site}-ledger"], capture_output=True, text=True)
    keep = re.compile(pattern, re.I)
    return [line[:260] for line in (logs.stdout + logs.stderr).splitlines() if keep.search(line)]


def bucket_list_s3(prefix, region, bucket=None):
    raw = sh("aws", "s3api", "list-objects-v2", "--bucket", bucket or os.environ["S3_BUCKET"], "--prefix", prefix,
             "--region", region, "--output", "json")
    return [(o["Key"], o["Size"]) for o in (json.loads(raw or "{}").get("Contents") or [])]


def bucket_list_file(prefix, bucket=None):
    """Names and sizes of the files under a prefix of the volume a file:// journal lives on, read through a container
    that is created and never started: docker cp reads a volume of a container that does not run. A log's files hold
    many entries each, and zeros laid out behind them."""
    name = "sl-journal-list"
    sh("docker", "rm", "-f", name, check=False)
    sh("docker", "create", "--name", name, "-v", "sl-journal:/journal:ro", os.environ.get("KITVA_IMAGE", "kitva:dev"))
    try:
        base = prefix.rstrip("/")
        copied = subprocess.run(["docker", "cp", f"{name}:/journal/{bucket + '/' if bucket else ''}{base}", "-"], capture_output=True, timeout=900)
    finally:
        sh("docker", "rm", "-f", name, check=False)
    if copied.returncode != 0:
        if b"Could not find the file" in copied.stderr:
            return []
        raise RuntimeError(f"docker cp of the journal's volume failed: {copied.stderr.decode(errors='replace')}")
    parent = base.rpartition("/")[0]
    with tarfile.open(fileobj=io.BytesIO(copied.stdout)) as tar:
        return [((parent + "/" if parent else "") + m.name, m.size) for m in tar.getmembers() if m.isfile()]


def bucket_list(prefix, bucket=None):
    """Keys and sizes under a prefix of the journal, or of the second bucket where it is named."""
    region = os.environ.get("S3_REGION", "eu-central-1")
    if os.environ.get("JOURNAL") == "file":
        return bucket_list_file(prefix, bucket)
    if os.environ.get("DYNAMODB_TABLE"):
        large = dict(bucket_list_s3("large/" + prefix, region))
        raw = sh("aws", "dynamodb", "scan", "--table-name", os.environ["DYNAMODB_TABLE"], "--region", region, "--output", "json",
                 "--filter-expression", "begins_with(d, :p)", "--expression-attribute-values", json.dumps({":p": {"S": "/" + prefix}}),
                 "--projection-expression", "d, n, v, s3")
        return [(i["d"]["S"][1:] + i["n"]["S"], len(base64.b64decode(i["v"]["B"])) if "v" in i else large.get(i["s3"]["S"], 0))
                for i in json.loads(raw or "{}").get("Items", [])]
    if os.environ.get("S3_BUCKET"):
        return bucket_list_s3(prefix, region, bucket)
    out, token = [], None
    while True:
        url = f"http://127.0.0.1:27911/{bucket or 'tenants'}?list-type=2&prefix={prefix}" + (f"&continuation-token={token}" if token else "")
        raw = ll("s3", url)
        out += list(zip(re.findall(r"<Key>([^<]+)</Key>", raw), [int(n) for n in re.findall(r"<Size>([0-9]+)</Size>", raw)]))
        more = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", raw)
        if not more:
            return out
        token = urllib.request.quote(more.group(1), safe="")


def bucket_summary(prefix, bucket=None):
    prefix = prefix.rstrip("/") + "/"
    by = {}
    for key, size in bucket_list(prefix, bucket):
        kind = key[len(prefix):].split("/")[0]
        count, total = by.get(kind, (0, 0))
        by[kind] = (count + 1, total + size)
    counted = "files" if os.environ.get("JOURNAL") == "file" else "objects"
    return {kind: {counted: count, "bytes": total} for kind, (count, total) in sorted(by.items())}


class Timeline:
    def __init__(self):
        self.t0 = time.time()
        self.marks = []

    def mark(self, name, at=None):
        offset = (at or time.time()) - self.t0
        self.marks.append([round(offset, 2), name])
        print(f"  +{offset:6.2f} s  {name}", flush=True)


def site_start(site, **env):
    """A whole site from the journal: the ledger first, the rest once it leads. Returns the two waits."""
    start = time.time()
    ll("ledger-up", site, **env)
    led = must(lambda: leads(site), 180, f"ledger {site} leads", step=0.05)
    ll("site-up", site, **env)
    served = must(lambda: ready(port(site, 5)), 120, f"site {site} ready", step=0.05)
    return round(led, 2), round(time.time() - start, 2), round(served, 2)


def prepare(prefix="t1", workload=True, **env):
    os.environ["PREFIX"] = prefix
    for key, val in env.items():
        os.environ[key] = str(val)
    ll("clean")
    ll("init")
    site_start("a")
    ll("door", "a")
    must(ready, 60, "site A ready through the door")
    if not workload:
        return
    ll("node-up")
    must(lambda: node().get("ready") == "True", 120, "node Ready")
    apply = ["kubectl", "--kubeconfig", KUBECONFIG, "apply", "-f", str(LAB / "workload.yaml")]
    must(lambda: subprocess.run(apply, capture_output=True).returncode == 0, 60, "the workload applied", step=1)
    api("POST", "/api/v1/namespaces/app/configmaps", {"metadata": {"name": "probe"}, "data": {"n": "0"}})
    must(lambda: sum(p["phase"] == "Running" for p in pods().values()) == 7 and len(containers()) == 7, 120, "7 pods run")


def start_prober(label, at=DOOR):
    log = LAB / "results" / f"prober-{label}.jsonl"
    log.parent.mkdir(exist_ok=True)
    if log.exists():
        log.unlink()
    return subprocess.Popen([sys.executable, str(LAB / "prober.py"), str(log), str(at)]), log


def prober_report(log, t0, held, moved=float("inf"), how=None):
    """held is the counter in the store before the door moved, or at the end where it did not; a counter read after the
    client has written again hides a lost write under the next one. A write on a connection that reached a site before moved was
    answered by the first, however late: one that wakes answers what it was sent before it hung. A frozen site takes a
    connection and shakes hands when it wakes, so there the moment it was opened counts."""
    since = "opened" if how == "frozen" else "reached"
    rows = [json.loads(line) for line in log.read_text().splitlines()]
    acked = [r for r in rows if r["status"] == 200]
    before = [r for r in acked if r["t"] + r["d"] <= t0]
    after = [r for r in acked if r["t"] >= t0]
    failed = [r for r in rows if r["status"] != 200]
    stall, previous = 0.0, None
    for r in acked:
        end = r["t"] + r["d"]
        if previous is not None and end - previous > stall:
            stall = end - previous
        previous = end
    last_before = before[-1] if before else None
    took = sorted(r["d"] for r in before)
    return {
        "attempts": len(rows),
        "acknowledged": len(acked),
        "failed": [{"i": r["i"], "at": round(r["t"] - t0, 2), "took": round(r["d"], 2), "status": r["status"], "err": r["err"]} for r in failed],
        "last acknowledged before the loss": last_before["i"] if last_before else None,
        "its resourceVersion": last_before["rv"] if last_before else None,
        "the counter the store held": held,
        "acknowledged writes lost": sum(r[since] < moved and r["i"] > (held or 0) for r in acked),
        "acknowledged by the new site": sum(r[since] >= moved for r in acked),
        "resourceVersions seen by the client, in order": all(a["rv"] < b["rv"] for a, b in zip(acked, acked[1:])),
        "longest time without an acknowledged write, s": round(stall, 2),
        "first acknowledged after, s": round(after[0]["t"] + after[0]["d"] - t0, 2) if after else None,
        "a write's latency before the loss, ms": {"p50": round(took[len(took) // 2] * 1000, 1), "p99": round(took[len(took) * 99 // 100] * 1000, 1)} if took else None,
    }


def late_writes():
    """What the tenant did in the last seconds before the loss; each call returns only once the API server has
    acknowledged it. Nothing waits for the kubelet."""
    for call in (
        ("POST", PODS, pod("late")),
        ("DELETE", f"{PODS}/gone"),
        ("PATCH", "/apis/apps/v1/namespaces/app/deployments/web/scale", {"spec": {"replicas": 5}}, MERGE),
        ("PATCH", "/apis/apps/v1/namespaces/app/deployments/roll", {"spec": {"template": {"metadata": {"annotations": {"rev": "2"}}}}}, MERGE),
        ("PATCH", "/api/v1/namespaces/app/secrets/s1", {"stringData": {"v": "after"}}, MERGE),
        ("PATCH", "/api/v1/namespaces/app/configmaps/c1", {"data": {"v": "after"}}, MERGE),
        ("POST", "/api/v1/namespaces/app/configmaps", {"metadata": {"name": "c2"}, "data": {"v": "after"}}),
    ):
        status, body = api(*call)
        if status not in (200, 201):
            raise RuntimeError(f"{call[0]} {call[1]}: {status} {str(body)[:200]}")


def settled():
    now, run = pods(), containers()
    web = [n for n, p in now.items() if n.startswith("web-") and p["phase"] == "Running"]
    roll = [p for n, p in now.items() if n.startswith("roll-")]
    return (
        now.get("late", {}).get("phase") == "Running"
        and "gone" not in now
        and len(web) == 5
        and len(roll) == 2
        and all(p["rev"] == "2" and p["phase"] == "Running" for p in roll)
        and set(run) == set(now)
    )


def healthy(n):
    return n.get("ready") == "True" and not n.get("taints")


def observe(seconds, lease_before):
    """Samples the node for a while; returns when it was not healthy, when nobody answered, and when the lease moved again."""
    bad, silent, renewed = [], [], None
    end = time.time() + seconds
    while time.time() < end:
        try:
            n = node()
            if n["status"] != 200:
                silent.append([round(time.time(), 2), n])
            elif not healthy(n):
                bad.append([round(time.time(), 2), n])
            now = lease()
            if renewed is None and now and lease_before and now > lease_before:
                renewed = time.time()
        except Exception as e:  # noqa: BLE001
            silent.append([round(time.time(), 2), f"{type(e).__name__}: {str(e)[:80]}"])
        time.sleep(0.5)
    return bad, silent, renewed


def takeover_report(tl, t0, moved, before, result, lease_before, pid_before, prober, log, watch=60):
    first_pods = pods()
    result["pods when the new site first served"] = {
        "the pod created seconds before the loss exists": "late" in first_pods,
        "the pod deleted seconds before the loss is gone or going": "gone" not in first_pods or first_pods["gone"]["deleting"],
        "pods whose UID changed": [n for n, p in first_pods.items() if n in before and before[n]["uid"] != p["uid"]],
    }
    bad, silent, renewed = observe(watch, lease_before)
    tl.mark("the kubelet renewed its Lease on the new site", renewed) if renewed else None
    result["node not Ready or tainted, samples"] = bad[:10]
    result["nobody answered for the node, samples"] = silent[:10]
    result["what the tenant asked for before the loss runs"] = wait(settled, 120, 0.2) is not None
    tl.mark("what the tenant asked for before the loss was waited for")
    result["the node is Ready in the end"] = wait(lambda: healthy(node()), 60) is not None
    after, run = pods(), containers()
    kept = sorted(n for n, p in after.items() if n in before and before[n]["uid"] == p["uid"] and before[n]["container"] == p["container"])
    result["after"] = {
        "node": node(),
        "kubelet restarted": kubelet_pid() != pid_before,
        "pods that kept their UID and their container": kept,
        "pods made anew that nobody asked for": sorted(n for n in before if n != "gone" and not n.startswith("roll-") and n not in kept),
        "pods restarted": sorted(n for n, p in after.items() if (p["restarts"] or 0) > 0),
        "secret s1": value("secrets", "s1"),
        "configmap c1": value("configmaps", "c1"),
        "configmap c2": value("configmaps", "c2"),
        "pods the API lists": len(after),
        "containers that run": len(run),
    }
    prober.terminate()
    result["client"] = prober_report(log, t0, result[HELD], moved, result["scenario"])
    result["kubelet log"] = kubelet_log(t0)[:40]


def save(name, label, tl, result):
    result["timeline"] = tl.marks
    result["faults"] = faults(name, result)
    out = LAB / "results" / f"{name}-{label}.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(result, indent=1, default=str) + "\n")
    print(f"wrote {out.relative_to(LAB)}")
    if result["faults"]:
        raise RuntimeError("; ".join(result["faults"]))


def lost(label, how="kill"):
    """how: kill (containers and all they held are removed), silent (no journal, no clients), frozen (paused)."""
    prepare()
    tl = Timeline()
    result = {"scenario": how, "before": {"node": node(), "ledger revision": rev("a"), "scratch revision": rev("a", 2)}}
    pid_before = kubelet_pid()
    prober, log = start_prober(f"{how}-{label}")
    time.sleep(5)
    before = pods()
    late_writes()
    lease_before = lease()
    result["before"]["ledger revision at the loss"] = rev("a")
    result["before"]["bucket"] = bucket_summary("t1")
    t0 = time.time()
    tl.t0 = t0
    if how == "kill":
        ll("site-kill", "a")
    elif how == "silent":
        ll("silence", "a")
    else:
        ll("freeze", "a")
    tl.mark(f"site A is gone ({how})")
    ll("ledger-up", "b")
    tl.mark("site B's ledger asked for")
    must(lambda: leads("b"), 180, "ledger B leads", step=0.05)
    tl.mark("site B's ledger leads, from the bucket alone")
    result["site B's ledger revision when it led"] = rev("b")
    result[HELD] = probe_in_ledger("b")
    ll("site-up", "b")
    moved = time.time()
    ll("door", "b")
    must(ready, 120, "site B ready through the door", step=0.05)
    tl.mark("site B's API server ready; the door leads there")
    if how in ("silent", "frozen"):
        result["the first site afterwards"] = zombie(tl, how)
    takeover_report(tl, t0, moved, before, result, lease_before, pid_before, prober, log)
    result["ledger B log"] = ledger_log("b")[:30]
    result["bucket after"] = bucket_summary("t1")
    save(how if how != "kill" else "lost", label, tl, result)


def zombie(tl, how):
    """What the first site's own API server and ledger do once the second serves."""
    out = {}
    if how == "frozen":
        for c in ("ledger", "scratch", "apiserver", "kcm", "sched"):
            subprocess.run(["docker", "unpause", f"sl-a-{c}"], capture_output=True)
        tl.mark("site A wakes up")
    answers = []
    end = time.time() + 12
    i = 0
    while time.time() < end:
        i += 1
        try:
            status, body = api("PATCH", "/api/v1/namespaces/app/configmaps/c1", {"data": {"zombie": str(i)}}, MERGE, timeout=3, at=port("a", 5))
            answers.append(status if status != 200 else "200 ACKNOWLEDGED")
        except Exception as e:  # noqa: BLE001
            answers.append(type(e).__name__)
        time.sleep(0.25)
    out["writes sent to site A's API server"] = len(answers)
    out["acknowledged by site A"] = answers.count("200 ACKNOWLEDGED")
    out["answers"] = {a: sum(1 for x in answers if str(x) == a) for a in sorted(set(map(str, answers)))}
    try:
        status, body = api("GET", "/api/v1/namespaces/app/configmaps/c1?resourceVersion=0", timeout=3, at=port("a", 5))
        out["a read from site A's cache"] = status
        status, body = api("GET", "/api/v1/namespaces/app/configmaps/c1", timeout=3, at=port("a", 5))
        out["a consistent read from site A"] = status
    except Exception as e:  # noqa: BLE001
        out["a read from site A"] = type(e).__name__
    state = subprocess.run(["docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", "sl-a-ledger"], capture_output=True, text=True).stdout.strip()
    out["site A's ledger container"] = state
    out["site A's ledger log"] = [line for line in ledger_log("a") if "(env:" not in line][-8:]
    out["zombie field on site B"] = api("GET", "/api/v1/namespaces/app/configmaps/c1")[1].get("data", {}).get("zombie")
    if how == "frozen":
        # Site A's API server lives on with a ledger that is gone and a scratch that works.
        time.sleep(25)

        def renewed(at):
            try:
                status, body = api("GET", LEASE + "?resourceVersion=0", timeout=3, at=at)
                return body["spec"]["renewTime"] if status == 200 else status
            except Exception as e:  # noqa: BLE001
                return type(e).__name__

        out["the kubelet's Lease as site A's API server holds it, 37 s after it woke"] = renewed(port("a", 5))
        out["the kubelet's Lease as site B's API server holds it"] = renewed(DOOR)
        out["now"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        try:
            out["site A's API server /livez"] = api("GET", "/livez", timeout=8, at=port("a", 5))[0]
        except Exception as e:  # noqa: BLE001
            out["site A's API server /livez"] = type(e).__name__
        subprocess.run(["docker", "rm", "-f", "sl-a-apiserver", "sl-a-scratch", "sl-a-kcm", "sl-a-sched"], capture_output=True)
        tl.mark("site A's API server is stopped, as a liveness probe on /livez would stop it")
    return out


def alive(label):
    """Someone starts a second site for a tenant whose first site serves."""
    prepare()
    tl = Timeline()
    result = {"scenario": "alive"}
    prober, log = start_prober(f"alive-{label}")
    time.sleep(5)
    t0 = time.time()
    tl.t0 = t0
    ll("ledger-up", "b")
    tl.mark("site B's ledger started while site A serves")
    led = wait(lambda: leads("b"), 45, step=0.25)
    tl.mark("45 s later" if led is None else f"SITE B'S LEDGER LEADS after {led:.1f} s")
    result["site B's ledger led"] = led is not None
    try:
        result["site B's ledger role"] = {k: v for k, v in metrics("b").items() if k == "kitva_writer"}
    except Exception as e:  # noqa: BLE001
        result["site B's ledger role"] = f"no answer: {type(e).__name__}"
    result["site B's ledger container"] = subprocess.run(["docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", "sl-b-ledger"], capture_output=True, text=True).stdout.strip()
    result["site B's ledger log"] = ledger_log("b")[-15:]
    result["site A still leads"] = leads("a")
    prober.terminate()
    report = prober_report(log, time.time(), int(value("configmaps", "probe")))
    result["client"] = {k: report[k] for k in ("attempts", "acknowledged", "failed", "acknowledged writes lost", "longest time without an acknowledged write, s")}
    save("alive", label, tl, result)


def planned(label):
    prepare()
    tl = Timeline()
    result = {"scenario": "planned", "before": {"node": node()}}
    pid_before = kubelet_pid()
    prober, log = start_prober(f"planned-{label}")
    time.sleep(5)
    before = pods()
    late_writes()
    lease_before = lease()
    t0 = time.time()
    tl.t0 = t0
    stop = threading.Thread(target=lambda: ll("site-stop", "a"))
    stop.start()
    tl.mark("site A asked to stop")
    ll("ledger-up", "b")
    tl.mark("site B's ledger asked for")
    stop.join()
    tl.mark("site A stopped: its API server in order, then its ledger")
    must(lambda: leads("b"), 180, "ledger B leads", step=0.05)
    tl.mark("site B's ledger leads")
    result[HELD] = probe_in_ledger("b")
    ll("site-up", "b")
    moved = time.time()
    ll("door", "b")
    must(ready, 120, "site B ready through the door", step=0.05)
    tl.mark("site B's API server ready; the door leads there")
    takeover_report(tl, t0, moved, before, result, lease_before, pid_before, prober, log, watch=30)
    result["ledger A log"] = ledger_log("a")[-10:]
    result["ledger B log"] = ledger_log("b")[:20]
    save("planned", label, tl, result)


def cold(label):
    """How long a ledger takes to lead from the journal alone, by what it must replay."""
    rows = []
    for entries, size, checkpoint in ((0, 0, False), (2000, 1024, False), (20000, 1024, False), (200000, 1024, False), (200000, 1024, True)):
        prefix = f"cold{entries}{'c' if checkpoint else ''}"
        os.environ["PREFIX"] = prefix
        ll("clean")
        ll("init")
        ll("ledger-up", "a", PREFIX=prefix)
        must(lambda: leads("a"), 60, "ledger A leads")
        fill = json.loads(tool("fill", f"127.0.0.1:{port('a', 0)}", str(entries), str(size), "32", "/registry/fill")) if entries else None
        at = rev("a")
        if checkpoint:
            must(lambda: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port('a', 1)}/checkpoint", method="POST"), timeout=120).status == 200, 180, "a checkpoint", step=1)
        m = metrics("a")
        ll("site-kill", "a")
        runs = []
        for after in ("the first site was killed", "the second site was stopped in order", "the second site was stopped in order"):
            start = time.time()
            ll("ledger-up", "b", PREFIX=prefix)
            must(lambda: leads("b"), 600, "ledger B leads", step=0.02)
            total = time.time() - start
            got = rev("b")
            mb = metrics("b")
            runs.append({"after": after, "leads after, s": round(total, 2), "revision": got, "resident MiB": round(mb.get("process_resident_memory_bytes", 0) / 2**20),
                         "bucket requests": {k: v for k, v in bucket_ops("b").items() if v}})
            sh("docker", "stop", "-t", "20", "sl-b-ledger")
            ll("site-kill", "b")
        rows.append({
            "entries written": entries, "value bytes": size, "a checkpoint after them": checkpoint, "the fill": fill,
            "revision": at, "the weight of what lives, MiB": round(m.get("kitva_live_bytes", 0) / 2**20, 1), "the first site's resident MiB": round(m.get("process_resident_memory_bytes", 0) / 2**20),
            "bucket": bucket_summary(prefix), "starts": runs,
        })
        print(json.dumps(rows[-1]), flush=True)
    tl = Timeline()
    save("cold", label, tl, {"scenario": "cold", "rows": rows})


def budget(label):
    """Idle minutes of a tenant with one node and seven pods: what it asks of the bucket, where its writes go, and
    what its clients ask of the API server. WINDOW is the length in seconds, 600 unless set; ROWS is how many of
    the three settings to run."""
    rows = []
    window = int(os.environ.get("WINDOW", "600"))
    for split, lwi in ((1, 2), (0, 2), (1, 20))[: int(os.environ.get("ROWS", "3"))]:
        prepare(SPLIT=split, LWI=lwi)
        time.sleep(90)
        ops0, rev0, t0, term0 = bucket_ops("a"), rev("a"), time.time(), metrics("a")["kitva_term"]
        scratch0 = rev("a", 2) if split else None
        etcd0, mix0 = requests_by_resource(), request_mix()
        time.sleep(window)
        ops1, rev1, minutes = bucket_ops("a"), rev("a"), (time.time() - t0) / 60
        scratch1 = rev("a", 2) if split else None
        etcd1, mix1 = requests_by_resource(), request_mix()
        stats = sh("docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}", "sl-a-ledger", "sl-a-apiserver", *(["sl-a-scratch"] if split else []))
        rows.append({
            "Leases and Events in the scratch": bool(split), "time between two reads of the lock, s": lwi, "minutes": round(minutes, 2),
            "ledger revisions per minute": round((rev1 - rev0) / minutes, 1),
            "scratch revisions per minute": round((scratch1 - scratch0) / minutes, 1) if split else None,
            "bucket requests per minute, by kind": {k: round((ops1.get(k, 0) - ops0.get(k, 0)) / minutes, 1) for k in sorted(ops1) if ops1.get(k, 0) != ops0.get(k, 0)},
            "writes to storage per minute, by resource": {k: round((etcd1[k] - etcd0.get(k, 0)) / minutes, 1) for k in sorted(etcd1) if etcd1[k] != etcd0.get(k, 0)},
            "requests to the API server per minute, by verb and resource": {k: round((mix1[k] - mix0.get(k, 0)) / minutes, 1) for k in sorted(mix1) if mix1[k] != mix0.get(k, 0)},
            "memory": stats.split("\n"),
            SAME_WRITER: leads("a") and metrics("a")["kitva_term"] == term0,
            "bucket": bucket_summary("t1"),
        })
        print(json.dumps(rows[-1]), flush=True)
    save("budget", label, Timeline(), {"scenario": "budget", "rows": rows})


def soak(label):
    """A tenant at rest whose client writes ten times a second, for WINDOW seconds (12 hours unless set): how long
    its writes and the bucket's requests took, and every write and request that failed. The ledger's
    metrics go to results/soak-<label>.jsonl every ten minutes."""
    window = int(os.environ.get("WINDOW", str(12 * 3600)))

    def sample():
        try:
            return metrics("a")
        except Exception as e:  # noqa: BLE001
            return {"error": f"{type(e).__name__}: {e}"}

    prepare()
    term0 = metrics("a")["kitva_term"]
    prober, log = start_prober(label)
    samples = LAB / "results" / f"soak-{label}.jsonl"
    t0 = time.time()
    with open(samples, "w", buffering=1) as f:
        while (left := window - (time.time() - t0)) > 0:
            time.sleep(min(600, left))
            f.write(json.dumps({"t": round(time.time() - t0), "metrics": sample()}) + "\n")
    prober.terminate()
    prober.wait()
    rows = [json.loads(line) for line in log.read_text().splitlines()]
    took = sorted(r["d"] for r in rows if r["status"] == 200)
    last = sample()
    by = lambda name: {k[len(name):]: v for k, v in last.items() if k.startswith(name)}  # noqa: E731
    save("soak", label, Timeline(), {
        "scenario": "soak", "hours": round((time.time() - t0) / 3600, 2),
        SAME_WRITER: last.get("kitva_writer") == 1 and last.get("kitva_term") == term0,
        "client": prober_report(log, t0 + window + 1, int(value("configmaps", "probe"))),
        "a write's latency, ms": {q: round(took[min(len(took) - 1, int(len(took) * f))] * 1000, 1) for q, f in
                                  (("p50", .5), ("p99", .99), ("p99.9", .999), ("p99.99", .9999), ("max", 1))} if took else None,
        "bucket requests by kind": by("kitva_journal_requests_total"),
        "bucket requests by time, cumulative": by("kitva_journal_seconds_bucket"),
        "bucket requests that failed": by("kitva_journal_failed_total"),
        "ledger log": ledger_log("a", r"WARN|ERROR|fenced|stopped|superseded"),
        "resident, KiB": round(last["process_resident_memory_bytes"] / 1024) if "process_resident_memory_bytes" in last else None,
    })


def request_mix():
    """The API server's own count of the requests it answered, by verb and resource; long-running ones count when
    they end."""
    status, raw = api("GET", "/metrics", timeout=20)
    out = {}
    for line in str(raw).splitlines():
        if not line.startswith("apiserver_request_total{"):
            continue
        labels = dict(re.findall(r'([a-z_]+)="([^"]*)"', line))
        key = f'{labels.get("verb")} {labels.get("resource") or labels.get("subresource") or "(none)"}'
        if labels.get("subresource"):
            key += "/" + labels["subresource"]
        out[key] = out.get(key, 0) + float(line.rsplit(" ", 1)[1])
    return out


def requests_by_resource():
    """The API server's own count of the writes it sent to storage, by resource."""
    status, raw = api("GET", "/metrics", timeout=20)
    out = {}
    for line in str(raw).splitlines():
        if not line.startswith("etcd_requests_total{"):
            continue
        labels = dict(re.findall(r'([a-z_]+)="([^"]*)"', line))
        if labels.get("operation") in ("create", "update", "delete"):
            kind = f'{labels.get("group") + "/" if labels.get("group") else ""}{labels.get("resource") or labels.get("type")}'
            out[kind] = out.get(kind, 0) + float(line.rsplit(" ", 1)[1])
    return out


def idle(label):
    """What a tenant at rest asks of its API server when its controller manager and scheduler do not run: one node,
    nine pods, nothing changing. WINDOW is the length in seconds, 600 unless set."""
    prepare()
    late_writes()
    must(settled, 120, "the tenant settled")
    sh("docker", "rm", "-f", "sl-a-kcm", "sl-a-sched")
    window = int(os.environ.get("WINDOW", "600"))
    time.sleep(90)
    mix0, etcd0, rev0, scratch0, t0 = request_mix(), requests_by_resource(), rev("a"), rev("a", 2), time.time()
    time.sleep(window)
    mix1, etcd1, rev1, scratch1, minutes = request_mix(), requests_by_resource(), rev("a"), rev("a", 2), (time.time() - t0) / 60
    mix = {k: round((mix1[k] - mix0.get(k, 0)) / minutes, 2) for k in sorted(mix1) if mix1[k] != mix0.get(k, 0)}
    leases = sum(v for k, v in mix.items() if k.split(" ", 1)[1].startswith("leases"))
    watches = sum(v for k, v in mix.items() if k.startswith("WATCH "))
    result = {
        "scenario": "idle", "minutes": round(minutes, 2),
        "requests per minute, by verb and resource": mix,
        "requests per minute": round(sum(mix.values()), 1),
        "of them on Leases": round(leases, 1),
        "of them watches that ended and began again": round(watches, 1),
        "the rest": {k: v for k, v in mix.items() if not k.startswith("WATCH ") and not k.split(" ", 1)[1].startswith("leases")},
        "writes to storage per minute, by resource": {k: round((etcd1[k] - etcd0.get(k, 0)) / minutes, 2) for k in sorted(etcd1) if etcd1[k] != etcd0.get(k, 0)},
        "ledger revisions per minute": round((rev1 - rev0) / minutes, 2),
        "scratch revisions per minute": round((scratch1 - scratch0) / minutes, 2),
        "node": node(),
    }
    print(json.dumps(result), flush=True)
    save("idle", label, Timeline(), result)


def latency(label):
    """The same tenant's client on etcd with a volume and on the ledger: one write at a time, then a burst."""
    rows = []
    for store in ("etcd", "ledger"):
        ll("clean")
        ll("init")
        if store == "etcd":
            ll("etcd-site-up", "a")
        else:
            site_start("a")
        ll("door", "a")
        must(ready, 90, "site A ready")
        api("POST", "/api/v1/namespaces", {"metadata": {"name": "app"}})
        must(lambda: api("POST", "/api/v1/namespaces/app/configmaps", {"metadata": {"name": "probe"}, "data": {"n": "0"}})[0] in (201, 409), 30, "the probe")
        prober, log = start_prober(f"latency-{store}-{label}")
        time.sleep(60)
        prober.terminate()
        wrote = [json.loads(line) for line in log.read_text().splitlines()]
        took = sorted(r["d"] for r in wrote if r["status"] == 200)

        def create(i):
            start = time.time()
            status, _ = api("POST", "/api/v1/namespaces/app/configmaps", {"metadata": {"name": f"burst-{i}"}, "data": {"v": "x" * 512}}, timeout=30)
            return status, time.time() - start

        start = time.time()
        with ThreadPoolExecutor(16) as pool:
            burst = list(pool.map(create, range(1000)))
        seconds = time.time() - start
        each = sorted(d for status, d in burst if status == 201)
        direct = json.loads(tool("fill", f"127.0.0.1:{port('a', 0)}", "5000", "1024", "16", "/registry/fill"))
        name = "sl-a-etcd" if store == "etcd" else "sl-a-ledger"
        rows.append({
            "store": store,
            "one write at a time through the API server, ms": {"n": len(took), "failed": len(wrote) - len(took), "p50": round(took[len(took) // 2] * 1000, 1), "p99": round(took[len(took) * 99 // 100] * 1000, 1)},
            "1000 creates from 16 clients through the API server": {"created": len(each), "seconds": round(seconds, 2), "per second": round(len(each) / seconds), "p50 ms": round(each[len(each) // 2] * 1000, 1), "p99 ms": round(each[len(each) * 99 // 100] * 1000, 1)},
            "5000 puts of 1 KiB from 16 clients, past the API server": direct,
            "memory": sh("docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}", name).strip(),
        })
        print(json.dumps(rows[-1]), flush=True)
    save("latency", label, Timeline(), {"scenario": "latency", "rows": rows})


def second_bucket():
    """The bucket a copy is written to: RustFS's second, a directory of the volume, or the lab's own on AWS."""
    if os.environ.get("DYNAMODB_TABLE"):
        raise RuntimeError("copy does not run on DynamoDB, whose second table the lab does not make")
    if os.environ.get("S3_BUCKET") and not os.environ.get("S3_BUCKET2"):
        raise RuntimeError("copy needs S3_BUCKET2, a second bucket of the lab's own")
    first = os.environ.get("FROM_BUCKET") or os.environ.get("S3_BUCKET") or "tenants"
    second = os.environ.get("S3_BUCKET2") or "tenants2"
    if first == second:
        raise RuntimeError(f"copy needs a second bucket, and {second} is the first")
    return second


def apart(began, ended):
    """Seconds between two times as Docker and the logs print them."""
    return round((datetime.datetime.fromisoformat(ended) - datetime.datetime.fromisoformat(began)).total_seconds(), 3)


def seconds(duration):
    """A duration as a log prints it, rounded to a millisecond: 1m2.09s or 34ms."""
    units = {"h": 3600, "m": 60, "s": 1, "ms": 0.001}
    return round(sum(float(n) * units[unit] for n, unit in re.findall(r"([0-9.]+)(ms|h|m|s)", duration)), 3)


def fork(label, copy=False):
    """A fork of the tenant while its ledger serves: its state written anew under another prefix, an API server on it.
    A copy grows the tenant to 100 MiB first, writes the fork into another bucket while a client writes to the source,
    compares every key of the two at the fork's revision, and times the fork and its node."""
    other = second_bucket() if copy else None
    prepare()
    tl = Timeline()
    result = {"scenario": "copy" if copy else "fork"}
    ledger_a = f"127.0.0.1:{port('a', 0)}"
    if copy:
        tool("fill", ledger_a, "102400", "1024", "16", "/fill", "102400", "distinct")
    late_writes()
    must(settled, 120, "the tenant settled")
    source_rev = rev("a")
    status, listing = api("GET", "/api/v1/namespaces/app/configmaps")
    source_objects = {i["metadata"]["name"]: i["metadata"]["uid"] for i in listing["items"]}
    source_pods = pods()
    t0 = time.time()
    tl.t0 = t0
    writer = subprocess.Popen([TOOL, "fill", ledger_a, "1000000", "1024", "2", "/fill", "102400", "distinct"]) if copy else None
    try:
        made = ll("fork", "x1", TO_BUCKET=other)
        if copy:
            result["the source's revision once the fork had ended"] = rev("a")
    finally:
        if writer:
            writer.terminate()
            writer.wait()
    wrote = re.search(r"^revision ([0-9]+) .*$", made, re.M)
    tl.mark(f"the fork is written: {wrote.group()}")
    if copy:
        result["the source at the fork's revision"] = json.loads(tool("sum", ledger_a, wrote.group(1)))
    ll("ledger-up", "c", PREFIX="t1-x1", FROM_BUCKET=other)
    must(lambda: leads("c"), 120, "the fork's ledger leads", step=0.02)
    tl.mark("the fork's ledger leads")
    result["the fork's revision"] = rev("c")
    if copy:
        result["the copy at the fork's revision"] = json.loads(tool("sum", f"127.0.0.1:{port('c', 0)}", wrote.group(1)))
        began, ended = re.search(r"^ran (\S+) (\S+)$", made, re.M).groups()
        loaded, written = re.search(r'"loaded in"=(\S+) "written in"=(\S+)', made).groups()
        must(lambda: ledger_log("c", "msg=writer "), 30, "the fork's ledger logs that it leads")
        command = apart(began, ended)
        started = sh("docker", "inspect", "-f", "{{.State.StartedAt}}", "sl-c-ledger").strip()
        led = apart(started, re.search(r"time=(\S+)", ledger_log("c", "msg=writer ")[0]).group(1))
        result.update({
            "the fork loaded its source in, s": seconds(loaded),
            "the fork wrote the copy in, s": seconds(written),
            "the fork's command, from its start to its end in its container, s": command,
            "the copy's node led after its container's start, s": led,
            "the fork's command and the node's lead together, s": round(command + led, 3),
        })
    ll("site-up", "c", SPLIT=1, HELD=1)
    must(lambda: ready(port("c", 5)), 120, "the fork's API server ready", step=0.05)
    tl.mark("the fork's API server ready")
    status, listing = api("GET", "/api/v1/namespaces/app/configmaps", at=port("c", 5))
    fork_objects = {i["metadata"]["name"]: i["metadata"]["uid"] for i in listing["items"]}
    fork_pods = pods(at=port("c", 5))
    result["the source's revision"] = source_rev
    result["ConfigMaps of the namespace: the same names and UIDs"] = source_objects == fork_objects
    result["pods: the same names and UIDs"] = {n: p["uid"] for n, p in source_pods.items()} == {n: p["uid"] for n, p in fork_pods.items()}
    result["a write on the fork"] = api("POST", "/api/v1/namespaces/app/configmaps", {"metadata": {"name": "only-on-fork"}, "data": {"v": "1"}}, at=port("c", 5))[0]
    result["a delete on the fork"] = api("DELETE", "/apis/apps/v1/namespaces/app/deployments/web", at=port("c", 5))[0]
    time.sleep(3)
    result["the source has the fork's ConfigMap"] = api("GET", "/api/v1/namespaces/app/configmaps/only-on-fork")[0]
    result["the source still has the Deployment"] = api("GET", "/apis/apps/v1/namespaces/app/deployments/web")[0]
    now = pods()
    result["the source's pods all still run"] = all(now.get(n, {}).get("uid") == p["uid"] and now[n]["phase"] == "Running" for n, p in source_pods.items())
    result["the bucket, source prefix"] = bucket_summary("t1")
    result["the bucket, fork prefix"] = bucket_summary("t1-x1", other)
    result["ledger C log"] = ledger_log("c")[:20]
    save(result["scenario"], label, tl, result)


def state(container):
    return subprocess.run(["docker", "inspect", "-f", "{{.State.Status}} since {{.State.StartedAt}}", container], capture_output=True, text=True).stdout.strip()


def scratch(label):
    """The scratch alone is removed and started again, empty, under a site that runs: who notices."""
    prepare()
    tl = Timeline()
    result = {"scenario": "scratch", "before": {"node": node(), "scratch revision": rev("a", 2), "ledger revision": rev("a")}}
    pid_before = kubelet_pid()
    before = pods()
    states = {c: state(f"sl-a-{c}") for c in ("apiserver", "kcm", "sched")}
    leases_before = sorted(i["metadata"]["namespace"] + "/" + i["metadata"]["name"] for i in api("GET", "/apis/coordination.k8s.io/v1/leases")[1]["items"])
    prober, log = start_prober(f"scratch-{label}")
    time.sleep(5)
    lease_before = lease()
    t0 = time.time()
    tl.t0 = t0
    ll("scratch-restart", "a")
    tl.mark("the scratch is gone and started again, empty")
    samples, renewed, back = [], None, None
    end = time.time() + 90
    while time.time() < end:
        try:
            n = node()
            if n.get("ready") != "True" or n.get("taints"):
                samples.append([round(time.time() - t0, 1), n])
            now = lease()
            if renewed is None and now and now > lease_before:
                renewed = time.time()
                tl.mark("the kubelet's Lease exists again and is renewed", renewed)
            if back is None and ready():
                back = time.time()
                tl.mark("/readyz answers 200", back)
        except Exception as e:  # noqa: BLE001
            samples.append([round(time.time() - t0, 1), f"{type(e).__name__}: {str(e)[:60]}"])
        time.sleep(0.5)
    leases_after = sorted(i["metadata"]["namespace"] + "/" + i["metadata"]["name"] for i in api("GET", "/apis/coordination.k8s.io/v1/leases")[1]["items"])
    after = pods()
    prober.terminate()
    report = prober_report(log, t0, int(value("configmaps", "probe")))
    result["after"] = {
        "node": node(),
        "node not Ready, tainted or unreadable, samples": samples[:12],
        "kubelet restarted": kubelet_pid() != pid_before,
        "the API server, the controller manager and the scheduler: the same processes": {c: state(f"sl-a-{c}") == states[c] for c in states},
        "their states": {c: state(f"sl-a-{c}") for c in states},
        "Leases before": leases_before,
        "Leases after": leases_after,
        "pods: the same UIDs and containers": all(n in after and after[n]["uid"] == p["uid"] and after[n]["container"] == p["container"] for n, p in before.items()),
        "pods restarted": sorted(n for n, p in after.items() if (p["restarts"] or 0) > 0),
        "scratch revision": rev("a", 2),
        "a pod created afterwards runs": None,
    }
    api("POST", PODS, pod("after-scratch"))
    result["after"]["a pod created afterwards runs"] = wait(lambda: pods().get("after-scratch", {}).get("phase") == "Running", 60, step=0.5) is not None
    result["client"] = {k: report[k] for k in ("attempts", "acknowledged", "failed", "longest time without an acknowledged write, s", "resourceVersions seen by the client, in order")}
    result["kubelet log"] = kubelet_log(t0)[:20]
    kcm = subprocess.run(["docker", "logs", "--since", "3m", "sl-a-kcm"], capture_output=True, text=True)
    result["controller manager log"] = [line[:260] for line in (kcm.stdout + kcm.stderr).splitlines() if re.search(r"lease|leader|too large|Too large|resource version", line)][:20]
    save("scratch", label, tl, result)


def histogram(raw, name, **want):
    total = count = 0.0
    for line in raw.splitlines():
        if line.startswith((f"{name}_sum{{", f"{name}_count{{")):
            labels = dict(re.findall(r'([a-z_]+)="([^"]*)"', line))
            if all(labels.get(k) == v for k, v in want.items()):
                if line.startswith(f"{name}_sum{{"):
                    total += float(line.rsplit(" ", 1)[1])
                else:
                    count += float(line.rsplit(" ", 1)[1])
    return total, count


def handled_ok(site):
    with urllib.request.urlopen(f"http://127.0.0.1:{port(site, 1)}/metrics", timeout=2) as response:
        found = re.findall(r'^grpc_server_handled_total\{grpc_code="OK",grpc_method="([A-Za-z]+)"[^}]*\} ([0-9]+)$', response.read().decode(), re.M)
    return {method: int(n) for method, n in found if method in ("Range", "RangeStream")}


class Peak:
    def __init__(self, site):
        self.site, self.peak, self.done = site, 0, threading.Event()

    def __enter__(self):
        def sample():
            while not self.done.is_set():
                try:
                    self.peak = max(self.peak, metrics(self.site)["process_resident_memory_bytes"])
                except Exception:  # noqa: BLE001
                    pass
                self.done.wait(0.2)

        self.thread = threading.Thread(target=sample)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.done.set()
        self.thread.join()


def stream(label):
    """5,000 ConfigMaps of 10 KiB, listed by an API server that starts with EtcdRangeStream off and on, twice each.
    A: the lists of the API server's start, through its watch cache, which etcd_request_duration_seconds counts as
    listStream when the ledger streams and as list when it is read in pages. B: one list of the namespace with no
    limit, with the watch cache off for ConfigMaps so that it reaches storage, which
    apiserver_storage_list_duration_seconds counts. Each phase starts with the ledger restarted, so that its resident
    memory is what the journal alone gives, and the peak is sampled from the API server's start to the end of the phase."""
    prepare(workload=False, HELD=1)
    site, at = "a", port("a", 5)
    api("POST", "/api/v1/namespaces", {"metadata": {"name": "big"}})

    def create(i):
        body = {"metadata": {"name": f"c{i:05d}"}, "data": {"v": base64.b64encode(os.urandom(7680)).decode()}}
        return api("POST", "/api/v1/namespaces/big/configmaps", body, timeout=30)[0]

    start = time.time()
    with ThreadPoolExecutor(8) as pool:
        created = list(pool.map(create, range(5000)))
    print(f"created {created.count(201)} ConfigMaps of 10240 bytes in {time.time() - start:.1f} s", flush=True)
    if created.count(201) != 5000:
        raise RuntimeError(f"ConfigMaps created: {created.count(201)} of 5000")
    must(lambda: len(api("GET", "/api/v1/namespaces/big/configmaps?limit=1")[1]["items"]) == 1, 60, "the ConfigMaps are readable")

    def fresh(gate, extra=""):
        sh("docker", "rm", "-f", f"sl-{site}-apiserver")
        sh("docker", "restart", "-t", "20", f"sl-{site}-ledger")
        must(lambda: leads(site), 120, "the ledger leads again", step=0.05)
        time.sleep(10)
        before = metrics(site)["process_resident_memory_bytes"]
        flags = " ".join(f for f in ("--feature-gates=EtcdRangeStream=false" if gate == "off" else "", extra) if f)
        return before, flags

    rows = []
    for run in (1, 2):
        for gate in ("off", "on"):
            row = {"EtcdRangeStream": gate, "run": run}
            before, flags = fresh(gate)
            row["A resident before, MiB"] = round(before / 2**20, 1)
            with Peak(site) as peak:
                ll("apiserver-restart", site, APISERVER_FLAGS=flags)
                must(lambda: ready(at), 120, "the API server is ready", step=0.1)
                must(lambda: api("GET", "/api/v1/namespaces/big/configmaps?resourceVersion=0&limit=1&labelSelector=sl-probe%3D1", at=at, timeout=60)[0] == 200, 120, "the ConfigMaps' watch cache is ready", step=0.2)
                time.sleep(2)
            raw = api("GET", "/metrics", at=at, timeout=30)[1]
            row["A start's lists, listStream s and count"] = histogram(raw, "etcd_request_duration_seconds", resource="configmaps", operation="listStream")
            row["A start's lists, list s and count"] = histogram(raw, "etcd_request_duration_seconds", resource="configmaps", operation="list")
            row["A peak resident, MiB"] = round(peak.peak / 2**20, 1)
            row["A ledger answered OK"] = handled_ok(site)
            row["A falling back lines in the API server's log"] = sh("bash", "-c", f"docker logs sl-{site}-apiserver 2>&1 | grep -c 'falling back to paginated list' || true").strip()

            before, flags = fresh(gate, "--watch-cache-sizes=configmaps#0")
            row["B resident before, MiB"] = round(before / 2**20, 1)
            with Peak(site) as peak:
                ll("apiserver-restart", site, APISERVER_FLAGS=flags)
                must(lambda: ready(at), 120, "the API server is ready", step=0.1)
                listed = time.time()
                status, body = api("GET", "/api/v1/namespaces/big/configmaps", at=at, timeout=300)
                took = time.time() - listed
            if status != 200 or len(body["items"]) != 5000:
                raise RuntimeError(f"the list of the namespace: {status} {str(body)[:200]}")
            raw = api("GET", "/metrics", at=at, timeout=30)[1]
            for streamed in ("false", "true"):
                row[f"B list, streamed={streamed}, s and count"] = histogram(raw, "apiserver_storage_list_duration_seconds", resource="configmaps", streamed=streamed)
            row["B request wall time, s"] = round(took, 2)
            row["B peak resident, MiB"] = round(peak.peak / 2**20, 1)
            row["B ledger answered OK"] = handled_ok(site)
            rows.append(row)
            print(json.dumps(row), flush=True)
    print()
    print("| EtcdRangeStream | run | A: start's list of ConfigMaps, s | A: Kitva's peak resident, MiB | B: list of the namespace, s | B: Kitva's peak resident, MiB |")
    print("|---|---|---|---|---|---|")
    for row in rows:
        a = row["A start's lists, listStream s and count"] if row["EtcdRangeStream"] == "on" else row["A start's lists, list s and count"]
        b = row["B list, streamed=true, s and count"] if row["EtcdRangeStream"] == "on" else row["B list, streamed=false, s and count"]
        print(f'| {row["EtcdRangeStream"]} | {row["run"]} | {a[0]:.3f} ({a[1]:.0f} calls) | {row["A peak resident, MiB"]} (before {row["A resident before, MiB"]}) '
              f'| {b[0]:.3f} ({b[1]:.0f} calls) | {row["B peak resident, MiB"]} (before {row["B resident before, MiB"]}) |')
    save("stream", label, Timeline(), {"scenario": "stream", "rows": rows})


def diagnose():
    """What the lab looked like when a scenario gave up."""
    print(subprocess.run(["docker", "ps", "-a", "--format", "{{.Names}} {{.Status}}"], capture_output=True, text=True).stdout)
    for name in ("sl-a-ledger", "sl-a-scratch", "sl-a-apiserver", "sl-b-ledger", "sl-b-apiserver", "sl-c-ledger", "sl-c-apiserver"):
        logs = subprocess.run(["docker", "logs", "--tail", "15", name], capture_output=True, text=True)
        if logs.returncode == 0:
            print(f"--- {name}")
            print("\n".join(line[:300] for line in (logs.stdout + logs.stderr).splitlines()[-15:]))


def run(scenario, label):
    {
        "lost": lambda: lost(label, "kill"),
        "silent": lambda: lost(label, "silent"),
        "frozen": lambda: lost(label, "frozen"),
        "alive": lambda: alive(label),
        "planned": lambda: planned(label),
        "cold": lambda: cold(label),
        "budget": lambda: budget(label),
        "latency": lambda: latency(label),
        "fork": lambda: fork(label),
        "copy": lambda: fork(label, copy=True),
        "scratch": lambda: scratch(label),
        "idle": lambda: idle(label),
        "stream": lambda: stream(label),
        "soak": lambda: soak(label),
    }[scenario]()


if __name__ == "__main__":
    scenario, label = sys.argv[1], sys.argv[2]
    try:
        run(scenario, label)
    except Exception:
        diagnose()
        raise
