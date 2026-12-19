#!/usr/bin/env python3
"""A tenant's client: it writes a counter into ConfigMap app/probe ten times a second, on one connection it reopens
when it breaks, and logs every attempt with the resourceVersion the API server answered, when its connection was
opened and when it reached a site, which say whose answer it is: the door leads each connection to one site, and holds it
until one takes it.
usage: prober.py <log> [port]   the port is the door's, 27910, unless another is given"""
import http.client
import json
import pathlib
import ssl
import sys
import time

PKI = pathlib.Path(__file__).resolve().parent / ".work" / "pki"
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 27910
ctx = ssl.create_default_context(cafile=str(PKI / "ca.crt"))
ctx.load_cert_chain(str(PKI / "admin.crt"), str(PKI / "admin.key"))
ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT

conn, opened, reached = None, None, None
i = 0
with open(sys.argv[1], "a", buffering=1) as log:
    while True:
        i += 1
        start = time.time()
        status, err, rv = None, "", None
        try:
            if conn is None:
                conn = http.client.HTTPSConnection("127.0.0.1", PORT, context=ctx, timeout=40)
            if conn.sock is None:  # a server that stops closes after its answer, and http.client would open the next one unseen
                opened = time.time()
                conn.connect()
                reached = time.time()
            conn.request(
                "PATCH",
                "/api/v1/namespaces/app/configmaps/probe",
                body=json.dumps({"data": {"n": str(i)}}),
                headers={"Content-Type": "application/merge-patch+json", "Accept": "application/json", "Host": "api.ll"},
            )
            response = conn.getresponse()
            raw = response.read()
            status = response.status
            if status == 200:
                rv = int(json.loads(raw)["metadata"]["resourceVersion"])
        except Exception as e:  # noqa: BLE001
            err = f"{type(e).__name__}: {str(e)[:80]}"
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
            conn = None
        log.write(json.dumps({"i": i, "t": start, "d": time.time() - start, "status": status, "rv": rv, "opened": opened, "reached": reached, "err": err}) + "\n")
        time.sleep(0.1)
