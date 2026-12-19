import copy
import unittest

from faults import faults

TAKEOVER = {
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
    "client": {"acknowledged writes lost": 0, "resourceVersions seen by the client, in order": True},
    "the first site afterwards": {"acknowledged by site A": 0, "zombie field on site B": None},
}
ALIVE = {"site B's ledger led": False, "site A still leads": True, "client": {"acknowledged writes lost": 0, "failed": []}}
BRANCH = {
    "the source's revision": 418,
    "the branch's revision": 418,
    "ConfigMaps of the namespace: the same names and UIDs": True,
    "pods: the same names and UIDs": True,
    "a write on the branch": 201,
    "a delete on the branch": 200,
    "the source has the branch's ConfigMap": 404,
    "the source still has the Deployment": 200,
    "the source's pods all still run": True,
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
        for scenario, result in (("lost", TAKEOVER), ("alive", ALIVE), ("branch", BRANCH), ("latency", LATENCY), ("cold", COLD), ("budget", BUDGET), ("soak", SOAK)):
            self.assertEqual(faults(scenario, result), [], scenario)

    def test_each_wrong_answer_is_one(self):
        for scenario, result, *at, wrong in (
            ("lost", TAKEOVER, "client", "acknowledged writes lost", 1),
            ("planned", TAKEOVER, "client", "resourceVersions seen by the client, in order", False),
            ("lost", TAKEOVER, "what the tenant asked for before the loss runs", False),
            ("lost", TAKEOVER, "pods when the new site first served", "the pod created seconds before the loss exists", False),
            ("lost", TAKEOVER, "pods when the new site first served", "the pod deleted seconds before the loss is gone or going", False),
            ("lost", TAKEOVER, "after", "secret s1", "before"),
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
            ("branch", BRANCH, "the branch's revision", 417),
            ("branch", BRANCH, "pods: the same names and UIDs", False),
            ("branch", BRANCH, "the source has the branch's ConfigMap", 200),
            ("branch", BRANCH, "the source's pods all still run", False),
            ("latency", LATENCY, "rows", 0, "one write at a time through the API server, ms", "failed", 1),
            ("latency", LATENCY, "rows", 0, "1000 creates from 16 clients through the API server", "created", 999),
            ("cold", COLD, "rows", 0, "starts", 0, "revision", 2000),
            ("budget", BUDGET, "rows", 0, "the ledger is the writer it was, in the term it was", False),
            ("soak", SOAK, "client", "acknowledged writes lost", 1),
        ):
            with self.subTest(scenario, at=at):
                broken = copy.deepcopy(result)
                inner = broken
                for key in at[:-1]:
                    inner = inner[key]
                inner[at[-1]] = wrong
                self.assertEqual(len(faults(scenario, broken)), 1)


if __name__ == "__main__":
    unittest.main()
