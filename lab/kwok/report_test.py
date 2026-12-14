import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import report

WINDOW = {
    "quiet_s": "100",
    "requests_append": "1000",
    "requests_get": "50",
    "requests_read": "20",
    "requests_create": "7",
    "requests_list": "3",
    "requests_replace": "2",
    "requests_trim": "41",
    "requests_delete": "1",
    "store_bytes": str(2**30),
}
QUIET = {"-": {"store": ""}, "100:3000": WINDOW}


def run(directory, name, store, steps=QUIET):
    path = Path(directory) / name
    path.mkdir()
    lines = [f"{step}\t{key}\t{value}" for step, figures in steps.items() for key, value in figures.items()]
    (path / "result.tsv").write_text("\n".join(lines).replace("-\tstore\t", f"-\tstore\t{store}", 1) + "\n")
    return str(path)


def rows(table):
    return {line.split(" | ")[0].strip("| "): [c.strip(" |") for c in line.split(" | ")[1:]] for line in table.splitlines() if line.startswith("| ")}


def render(directories):
    return report.render(report.read(directories)[0])


class ReportTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def table(self, steps=QUIET, **stores):
        directory = tempfile.mkdtemp(dir=self.dir.name)
        return rows(render([run(directory, name, store, steps) for name, store in stores.items()]))

    def test_express_prices_the_window_and_the_checkpoints_apart(self):
        table = self.table(a="s3://bucket--euc1-az2--x-s3?prefix=p/")
        self.assertEqual(table["requests at rest, a month ($)"], ["32.12"])
        self.assertEqual(table["checkpoints, a month ($)"], ["22.56"])
        self.assertEqual(table["together, a month ($)"], ["54.68"])

    def test_standard_has_no_upload_charge(self):
        table = self.table(a="s3://bucket?prefix=p/")
        self.assertEqual(table["requests at rest, a month ($)"], ["142.70"])
        self.assertEqual(table["checkpoints, a month ($)"], ["1.59"])
        self.assertEqual(table["together, a month ($)"], ["144.30"])

    def test_express_prices_every_byte_of_a_checkpoint(self):
        steps = {"-": {"store": ""}, "100:3000": {"quiet_s": "100", "requests_append": "10000", "store_bytes": str(512 * 1024)}}
        self.assertEqual(self.table(steps, a="s3://bucket--euc1-az2--x-s3")["checkpoints, a month ($)"], ["3.71"])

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
        table = rows(render([etcd, kitva]))
        self.assertEqual(table["append requests a second at rest"], ["-", "10.00"])
        self.assertEqual(table["the store's resident memory (MiB)"], ["60", "-"])

    def test_a_failed_run_shows_what_it_measured_and_how_it_ended(self):
        steps = {"-": {"store": ""}, "100:3000": {"nodes_ready_s": "12.0", "failed": "interrupted by SIGTERM"}}
        table = rows(render([run(self.dir.name, "f", "etcd", steps)]))
        self.assertEqual(table["nodes Ready after their creation (s)"], ["12.0"])
        self.assertEqual(table["ended with"], ["interrupted by SIGTERM"])

    def test_every_row_shows_its_own_figure(self):
        figures = {
            "nodes_ready_s": "11.1",
            "pods_available_s": "22.2",
            "nodes_not_ready": "3",
            "store_rss_mib": "444",
            "apiserver_rss_mib": "555",
            "store_bytes": "6600000",
            "create_p50_ms": "0.7",
            "create_p90_ms": "0.9",
            "put_p50_ms": "0.07",
            "stop_s": "8.1",
            "serve_s": "0.5",
            "whole_s": "2.3",
        }
        table = self.table({"-": {"store": ""}, "100:3000": figures}, a="etcd")
        self.assertEqual(table["nodes Ready after their creation (s)"], ["11.1"])
        self.assertEqual(table["pods available after their creation (s)"], ["22.2"])
        self.assertEqual(table["nodes not Ready a minute later"], ["3"])
        self.assertEqual(table["the store's resident memory (MiB)"], ["444"])
        self.assertEqual(table["kube-apiserver's resident memory (MiB)"], ["555"])
        self.assertEqual(table["the store's size (MB): etcd's database, Kitva's live keys and values"], ["6.6"])
        self.assertEqual(table["a create through the API server, median (ms)"], ["0.7"])
        self.assertEqual(table["a create through the API server, 90th percentile (ms)"], ["0.9"])
        self.assertEqual(table["a put straight to the store, median (ms)"], ["0.07"])
        self.assertEqual(table["the store stopped in (s)"], ["8.1"])
        self.assertEqual(table["the store serving again after (s)"], ["0.5"])
        self.assertEqual(table["the cluster whole again after the store served (s)"], ["2.3"])

    def test_a_directory_that_cannot_be_read_leaves_the_others_in_the_table(self):
        good = run(self.dir.name, "good", "etcd")
        missing = str(Path(self.dir.name) / "missing")
        torn = Path(self.dir.name) / "torn"
        torn.mkdir()
        (torn / "result.tsv").write_text("-\tstore\tetcd\n100:3000\tstore_rss\n")
        nameless = Path(self.dir.name) / "nameless"
        nameless.mkdir()
        (nameless / "result.tsv").write_text("100:3000\tstore_rss_mib\t60\n")
        runs, problems = report.read([missing, good, str(torn), str(nameless)])
        self.assertEqual([name for name, _ in runs], ["good"])
        self.assertEqual(len(problems), 3)
        done = subprocess.run([sys.executable, "-I", report.__file__, missing, good], capture_output=True, text=True)
        self.assertEqual(done.returncode, 1)
        self.assertIn("| store | etcd |", done.stdout)
        self.assertIn("missing", done.stderr)


if __name__ == "__main__":
    unittest.main()
