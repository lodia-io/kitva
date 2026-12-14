#!/usr/bin/env python3
"""What run.sh puts into the cluster and how it times the API server.

usage: load.py nodes <from> <to>             a List of the Nodes kwok-node-<from> to kwok-node-<to - 1>, which KWOK manages
       load.py deployments <from> <to>       a List of the Deployments d-<from> to d-<to - 1>, each of 100 pods
       load.py ready-again <stages>          KWOK's stage pod-ready from its file of stages, for a Running pod instead of a Pending one
       load.py probe <port> <pki> <tag> <n>  n ConfigMaps of 1 KiB created one after another; prints the median and the 90th percentile in ms
"""
import http.client
import json
import ssl
import sys
import time
from pathlib import Path

REPLICAS = 100


def node(i):
    name = f"kwok-node-{i}"
    size = {"cpu": "32", "memory": "256Gi", "pods": "110"}
    return {
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": name,
            "annotations": {"node.alpha.kubernetes.io/ttl": "0", "kwok.x-k8s.io/node": "fake"},
            "labels": {"kubernetes.io/hostname": name, "type": "kwok"},
        },
        "spec": {"taints": [{"effect": "NoSchedule", "key": "kwok.x-k8s.io/node", "value": "fake"}]},
        "status": {"allocatable": size, "capacity": size},
    }


def deployment(i):
    labels = {"app": f"d-{i}"}
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": f"d-{i}", "namespace": "load"},
        "spec": {
            "replicas": REPLICAS,
            "selector": {"matchLabels": labels},
            "template": {
                "metadata": {"labels": labels},
                "spec": {
                    "nodeSelector": {"type": "kwok"},
                    "tolerations": [{"key": "kwok.x-k8s.io/node", "operator": "Exists", "effect": "NoSchedule"}],
                    "containers": [
                        {"name": "c", "image": "registry.example/app:1", "resources": {"requests": {"cpu": "10m", "memory": "16Mi"}}}
                    ],
                },
            },
        },
    }


def ready_again(stages):
    """A kubelet reports a running pod Ready again after the controller manager marked it not Ready; KWOK's stage does it once."""
    [stage] = [s for s in stages.split("\n---\n") if "\n  name: pod-ready\n" in s]
    again = stage.replace("\n  name: pod-ready\n", "\n  name: pod-ready-again\n").replace("      - Pending\n", "      - Running\n")
    if again.count("      - Running\n") != 1:
        sys.exit("load.py: KWOK's stage pod-ready does not select Pending pods alone")
    return "---\n" + again


def probe(port, pki, tag, n):
    ctx = ssl.create_default_context(cafile=f"{pki}/ca.crt")
    ctx.load_cert_chain(f"{pki}/admin.crt", f"{pki}/admin.key")
    conn = http.client.HTTPSConnection("127.0.0.1", port, context=ctx, timeout=10)
    millis = []
    for i in range(n):
        body = json.dumps(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": f"probe-{tag}-{i}", "namespace": "default"},
                "data": {"v": "x" * 1024},
            }
        )
        start = time.perf_counter()
        conn.request("POST", "/api/v1/namespaces/default/configmaps", body, {"Content-Type": "application/json"})
        resp = conn.getresponse()
        resp.read()
        millis.append((time.perf_counter() - start) * 1000)
        if resp.status != 201:
            sys.exit(f"load.py: a create answered {resp.status}")
    millis.sort()
    print(f"{millis[n // 2]:.1f} {millis[int(n * 0.9)]:.1f}")


def main(argv):
    if len(argv) == 3 and argv[0] in ("nodes", "deployments"):
        make = node if argv[0] == "nodes" else deployment
        items = [make(i) for i in range(int(argv[1]), int(argv[2]))]
        json.dump({"apiVersion": "v1", "kind": "List", "items": items}, sys.stdout)
    elif len(argv) == 2 and argv[0] == "ready-again":
        print(ready_again(Path(argv[1]).read_text()))
    elif len(argv) == 5 and argv[0] == "probe":
        probe(int(argv[1]), argv[2], argv[3], int(argv[4]))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
