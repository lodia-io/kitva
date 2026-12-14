import tempfile
import unittest
from pathlib import Path

import report

QUIET = {
    "-": {"store": ""},
    "100:3000": {
        "quiet_s": "100",
        "requests_append": "1000",
        "requests_get": "50",
        "requests_create": "7",
        "store_bytes": str(512 * 1024 + 2**30),
    },
}


def run(directory, name, store, steps=QUIET):
    path = Path(directory) / name
    path.mkdir()
    lines = [f"{step}\t{key}\t{value}" for step, figures in steps.items() for key, value in figures.items()]
    (path / "result.tsv").write_text("\n".join(lines).replace("-\tstore\t", f"-\tstore\t{store}", 1) + "\n")
    return str(path)


def rows(table):
    return {line.split(" | ")[0].strip("| "): [c.strip(" |") for c in line.split(" | ")[1:]] for line in table.splitlines() if line.startswith("| ")}


class ReportTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def table(self, **stores):
        directory = tempfile.mkdtemp(dir=self.dir.name)
        return rows(report.render([run(directory, name, store) for name, store in stores.items()]))

    def test_express_prices_requests_and_checkpoints(self):
        table = self.table(a="s3://bucket--euc1-az2--x-s3?prefix=p/")
        self.assertEqual(table["requests at rest, a month ($)"], ["32.10"])
        self.assertEqual(table["checkpoints, a month ($)"], ["22.21"])
        self.assertEqual(table["together, a month ($)"], ["54.31"])

    def test_standard_has_no_upload_charge(self):
        table = self.table(a="s3://bucket?prefix=p/")
        self.assertEqual(table["requests at rest, a month ($)"], ["142.48"])
        self.assertEqual(table["checkpoints, a month ($)"], ["0.03"])

    def test_a_journal_with_no_price_gets_its_requests_only(self):
        for store in ("file:///j", "mem://", "dynamodb://t?bucket=b", "s3://bucket?endpoint=http://rustfs:9000"):
            with self.subTest(store=store):
                table = self.table(a=store)
                self.assertEqual(table["append requests a second at rest"], ["10.00"])
                self.assertEqual(table["get requests a second at rest"], ["0.50"])
                self.assertNotIn("together, a month ($)", table)

    def test_etcd_has_no_requests_beside_a_journal(self):
        steps = {"-": {"store": ""}, "100:3000": {"store_rss_mib": "60"}}
        etcd = run(self.dir.name, "e", "etcd", steps)
        kitva = run(self.dir.name, "k", "mem://")
        table = rows(report.render([etcd, kitva]))
        self.assertEqual(table["append requests a second at rest"], ["-", "10.00"])
        self.assertEqual(table["the store's resident memory (MiB)"], ["60", "-"])

    def test_a_failed_run_shows_what_it_measured_and_how_it_ended(self):
        steps = {"-": {"store": ""}, "100:3000": {"nodes_ready_s": "12.0", "failed": "0 of 3000 pods available after 2400 s"}}
        table = rows(report.render([run(self.dir.name, "f", "etcd", steps)]))
        self.assertEqual(table["nodes Ready after their creation (s)"], ["12.0"])
        self.assertEqual(table["ended with"], ["0 of 3000 pods available after 2400 s"])


if __name__ == "__main__":
    unittest.main()
