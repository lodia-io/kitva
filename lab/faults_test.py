import copy
import json
import pathlib
import runpy
import tempfile
import unittest
from unittest import mock

from faults import faults
from run import prober_report

TAKEOVER = {
    "scenario": "kill",
    "pods when the new site first served": {
        "the pod created seconds before the loss exists": True,
        "the pod deleted seconds before the loss is gone or going": True,
    },
    "after": {
        "secret s1": "after",
        "configmap c1": "after",
        "configmap c2": "after",
        "pods made anew that nobody asked for": [],
        "pods restarted": [],
        "kubelet restarted": False,
    },
    "node not Ready or tainted, samples": [],
    "what the tenant asked for before the loss runs": True,
    "nobody answered for the node, samples": [],
    "the node is Ready in the end": True,
    "client": {
        "acknowledged writes lost": 0,
        "resourceVersions seen by the client, in order": True,
        "last acknowledged before the loss": 48,
        "acknowledged by the new site": 524,
    },
    "the first site afterwards": {"acknowledged by site A": 0, "zombie field on site B": None},
}
ALIVE = {"site B's ledger led": False, "site A still leads": True, "client": {"acknowledged writes lost": 0, "failed": []}}
FORK = {
    "the source's revision": 418,
    "the fork's revision": 418,
    "ConfigMaps of the namespace: the same names and UIDs": True,
    "pods: the same names and UIDs": True,
    "a write on the fork": 201,
    "a delete on the fork": 200,
    "the source has the fork's ConfigMap": 404,
    "the source still has the Deployment": 200,
    "the source's pods all still run": True,
}
FORK_WRONG = (
    ("the fork's revision", 417),
    ("ConfigMaps of the namespace: the same names and UIDs", False),
    ("pods: the same names and UIDs", False),
    ("a write on the fork", 500),
    ("a delete on the fork", 500),
    ("the source still has the Deployment", 404),
    ("the source has the fork's ConfigMap", 200),
    ("the source's pods all still run", False),
)
COPY = {
    **FORK,
    "the source at the fork's revision": {"count": 102520, "sha256": "9f2c"},
    "the copy at the fork's revision": {"count": 102520, "sha256": "9f2c"},
    "the fork's revision": 568,
    "the source's revision once the fork had ended": 700,
    "the bucket, fork prefix": {"checkpoint": {"objects": 18, "bytes": 106329542}, "lock": {"objects": 1, "bytes": 106}},
    "the fork's command and the node's lead together, s": 0.9,
}
LATENCY = {"rows": [{
    "store": "ledger",
    "one write at a time through the API server, ms": {"failed": 0},
    "1000 creates from 16 clients through the API server": {"created": 1000},
}]}
COLD = {"rows": [{"entries written": 2000, "revision": 2001, "starts": [{"after": "a kill", "revision": 2001}]}]}
BUDGET = {"rows": [{"the ledger is the writer it was, in the term it was": True}]}
SOAK = {"client": {"acknowledged writes lost": 0}, "the ledger is the writer it was, in the term it was": True}


class Faults(unittest.TestCase):
    def test_a_result_with_nothing_wrong_has_none(self):
        for scenario, result in (("lost", TAKEOVER), ("alive", ALIVE), ("fork", FORK), ("copy", COPY), ("latency", LATENCY), ("cold", COLD), ("budget", BUDGET), ("soak", SOAK)):
            self.assertEqual(faults(scenario, result), [], scenario)

    def test_each_wrong_answer_is_one(self):
        for scenario, result, *at, wrong in (
            ("lost", TAKEOVER, "client", "acknowledged writes lost", 1),
            ("planned", TAKEOVER, "client", "resourceVersions seen by the client, in order", False),
            ("lost", TAKEOVER, "client", "last acknowledged before the loss", None),
            ("lost", TAKEOVER, "client", "acknowledged by the new site", 0),
            ("lost", TAKEOVER, "what the tenant asked for before the loss runs", False),
            ("lost", TAKEOVER, "the node is Ready in the end", False),
            ("lost", TAKEOVER, "nobody answered for the node, samples", [[1.5, "ConnectionRefusedError"]]),
            ("lost", TAKEOVER, "pods when the new site first served", "the pod created seconds before the loss exists", False),
            ("lost", TAKEOVER, "pods when the new site first served", "the pod deleted seconds before the loss is gone or going", False),
            ("lost", TAKEOVER, "after", "secret s1", "before"),
            ("lost", TAKEOVER, "after", "configmap c1", "before"),
            ("lost", TAKEOVER, "after", "configmap c2", "absent (404)"),
            ("lost", TAKEOVER, "after", "pods made anew that nobody asked for", ["keep"]),
            ("lost", TAKEOVER, "after", "pods restarted", ["keep"]),
            ("lost", TAKEOVER, "after", "kubelet restarted", True),
            ("lost", TAKEOVER, "node not Ready or tainted, samples", [[1.5, {"ready": "Unknown"}]]),
            ("frozen", TAKEOVER, "the first site afterwards", "acknowledged by site A", 1),
            ("silent", TAKEOVER, "the first site afterwards", "zombie field on site B", "7"),
            ("alive", ALIVE, "site B's ledger led", True),
            ("alive", ALIVE, "site A still leads", False),
            ("alive", ALIVE, "client", "acknowledged writes lost", 1),
            ("alive", ALIVE, "client", "failed", [{"i": 7}]),
            *(("fork", FORK, *row) for row in FORK_WRONG),
            *(("copy", COPY, *row) for row in FORK_WRONG[1:]),
            ("copy", COPY, "the copy at the fork's revision", "count", 102519),
            ("copy", COPY, "the copy at the fork's revision", "sha256", "9f2d"),
            ("copy", COPY, "the fork's revision", 427),
            ("copy", COPY, "the source's revision once the fork had ended", 577),
            ("copy", COPY, "the bucket, fork prefix", {}),
            ("copy", COPY, "the fork's command and the node's lead together, s", 5.001),
            ("latency", LATENCY, "rows", 0, "one write at a time through the API server, ms", "failed", 1),
            ("latency", LATENCY, "rows", 0, "1000 creates from 16 clients through the API server", "created", 999),
            ("cold", COLD, "rows", 0, "starts", 0, "revision", 2000),
            ("budget", BUDGET, "rows", 0, "the ledger is the writer it was, in the term it was", False),
            ("soak", SOAK, "client", "acknowledged writes lost", 1),
            ("soak", SOAK, "the ledger is the writer it was, in the term it was", False),
        ):
            with self.subTest(scenario, at=at):
                broken = copy.deepcopy(result)
                inner = broken
                for key in at[:-1]:
                    inner = inner[key]
                inner[at[-1]] = wrong
                self.assertEqual(len(faults(scenario, broken)), 1)

    def test_a_node_lost_to_a_frozen_sites_api_server_is_none(self):
        for how, n in (("frozen", 0), ("silent", 1), ("planned", 1)):
            self.assertEqual(len(faults(how, {**TAKEOVER, "scenario": how, "node not Ready or tainted, samples": [[1.5, {"ready": "Unknown"}]]})), n, how)

    def test_a_frozen_site_excuses_neither_a_new_one_that_does_not_answer_nor_a_node_that_stays_lost(self):
        for wrong in ({"nobody answered for the node, samples": [[1.5, "ConnectionRefusedError"]]}, {"the node is Ready in the end": False}):
            self.assertEqual(len(faults("frozen", {**TAKEOVER, "scenario": "frozen", **wrong})), 1, wrong)

    def test_a_write_is_the_first_sites_when_its_connection_is_and_lost_unless_the_store_held_it(self):
        def report(i, opened, reached, how="kill"):
            rows = [{"i": 7, "t": 10, "d": 0.1, "status": 200, "rv": 70, "opened": 5, "reached": 5, "err": ""},
                    {"i": i, "t": 11, "d": 30, "status": 200, "rv": 80, "opened": opened, "reached": reached, "err": ""}]
            with tempfile.TemporaryDirectory() as work:
                log = pathlib.Path(work) / "prober.jsonl"
                log.write_text("".join(json.dumps(row) + "\n" for row in rows))
                told = prober_report(log, 12, 8, 20, how)
                return told["acknowledged writes lost"], told["acknowledged by the new site"]

        self.assertEqual(report(9, opened=5, reached=5), (1, 0))
        self.assertEqual(report(8, opened=5, reached=5), (0, 0))
        self.assertEqual(report(9, opened=11, reached=21), (0, 1))
        self.assertEqual(report(9, opened=11, reached=21, how="frozen"), (1, 0))

    def test_the_prober_sees_the_connection_after_one_that_the_server_closed(self):
        class Connection:
            def __init__(self, *_, **__):
                self.sock = None

            def connect(self):
                self.sock = object()

            def request(self, *_, **__):
                self.sock = self.sock or object()

            def getresponse(self):
                self.sock = None
                return mock.Mock(status=200, read=lambda: b'{"metadata": {"resourceVersion": "1"}}')

        with tempfile.TemporaryDirectory() as work:
            log = pathlib.Path(work) / "prober.jsonl"
            with mock.patch("http.client.HTTPSConnection", Connection), mock.patch("ssl.create_default_context"), \
                    mock.patch("sys.argv", ["prober.py", str(log)]), mock.patch("time.sleep", side_effect=[None, SystemExit]), \
                    self.assertRaises(SystemExit):
                runpy.run_path(str(pathlib.Path(__file__).with_name("prober.py")))
            first, second = (json.loads(line) for line in log.read_text().splitlines())
        self.assertLess(first["reached"], second["opened"])


if __name__ == "__main__":
    unittest.main()
