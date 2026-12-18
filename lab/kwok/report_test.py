import subprocess
import sys
import tempfile
import unittest
import unittest.mock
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


def grid(table):
    return [[cell.strip() for cell in line.strip().strip("|").split("|")] for line in table.splitlines() if line.startswith("| ")]


def render(directories):
    return report.render(report.read(directories)[0])


class ReportTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def table(self, steps=QUIET, **stores):
        directory = tempfile.mkdtemp(dir=self.dir.name)
        return rows(render([run(directory, name, store, steps) for name, store in stores.items()]))

    def refused(self, content):
        directory = tempfile.mkdtemp(dir=self.dir.name)
        good = run(directory, "good", "etcd")
        bad = Path(directory) / "bad"
        bad.mkdir()
        (bad / "result.tsv").write_text(content)
        done = subprocess.run([sys.executable, "-I", report.__file__, good, str(bad)], capture_output=True, text=True)
        self.assertEqual(done.returncode, 1, done.stderr)
        self.assertIn(str(bad), done.stderr)
        self.assertIn("| store | etcd |", done.stdout)

    def test_express_prices_the_window_and_the_checkpoints_apart(self):
        table = self.table(a="s3://bucket--euc1-az2--x-s3?prefix=p/")
        self.assertEqual(table["requests at rest, a month ($)"], ["32.12"])
        self.assertEqual(table["checkpoints, a month ($)"], ["5.15"])
        self.assertEqual(table["together, a month ($)"], ["37.27"])

    def test_standard_has_no_upload_charge(self):
        table = self.table(a="s3://bucket?prefix=p/")
        self.assertEqual(table["requests at rest, a month ($)"], ["142.70"])
        self.assertEqual(table["checkpoints, a month ($)"], ["2.66"])
        self.assertEqual(table["together, a month ($)"], ["145.36"])

    def test_express_prices_every_byte_of_a_checkpoint(self):
        steps = {"-": {"store": ""}, "100:3000": {"quiet_s": "100", "requests_append": "10000", "store_bytes": str(512 * 1024)}}
        self.assertEqual(self.table(steps, a="s3://bucket--euc1-az2--x-s3")["checkpoints, a month ($)"], ["3.75"])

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
        self.assertEqual(table["the store's size (MB): etcd's database, the weight of what lives in Kitva"], ["6.6"])
        self.assertEqual(table["a create through the API server, median (ms)"], ["0.7"])
        self.assertEqual(table["a create through the API server, 90th percentile (ms)"], ["0.9"])
        self.assertEqual(table["a put straight to the store, median (ms)"], ["0.07"])
        self.assertEqual(table["the store stopped in (s)"], ["8.1"])
        self.assertEqual(table["the store serving again after (s)"], ["0.5"])
        self.assertEqual(table["the cluster whole again after the store served (s)"], ["2.3"])

    def test_two_runs_with_two_steps_keep_every_figure_in_its_place(self):
        etcd = {
            "-": {"store": ""},
            "100:3000": {"nodes_ready_s": "1.1", "store_rss_mib": "11"},
            "1000:6000": {"nodes_ready_s": "2.2", "store_rss_mib": "22", "stop_s": "2.5"},
        }
        s3 = {
            "-": {"store": ""},
            "100:3000": {"nodes_ready_s": "3.3", "store_rss_mib": "33"},
            "1000:6000": {"nodes_ready_s": "4.4", "put_p50_ms": "0.44", "whole_s": "4.5", **WINDOW},
        }
        table = grid(render([run(self.dir.name, "a", "etcd", etcd), run(self.dir.name, "b", "s3://bucket?prefix=p/", s3)]))
        self.assertEqual(
            table,
            [
                ["", "a", "b"],
                ["store", "etcd", "S3 Standard"],
                ["**100 nodes, 3,000 pods**", "", ""],
                ["nodes Ready after their creation (s)", "1.1", "3.3"],
                ["the store's resident memory (MiB)", "11", "33"],
                ["**1,000 nodes, 6,000 pods**", "", ""],
                ["nodes Ready after their creation (s)", "2.2", "4.4"],
                ["the store's resident memory (MiB)", "22", "-"],
                ["the store's size (MB): etcd's database, the weight of what lives in Kitva", "-", "1,073.7"],
                ["a put straight to the store, median (ms)", "-", "0.44"],
                ["append requests a second at rest", "-", "10.00"],
                ["replace requests a second at rest", "-", "0.02"],
                ["list requests a second at rest", "-", "0.03"],
                ["trim requests a second at rest", "-", "0.41"],
                ["create requests a second at rest", "-", "0.07"],
                ["delete requests a second at rest", "-", "0.01"],
                ["get requests a second at rest", "-", "0.50"],
                ["read requests a second at rest", "-", "0.20"],
                ["requests at rest, a month ($)", "-", "142.70"],
                ["checkpoints, a month ($)", "-", "2.66"],
                ["together, a month ($)", "-", "145.36"],
                ["the store stopped in (s)", "2.5", "-"],
                ["the cluster whole again after the store served (s)", "-", "4.5"],
            ],
        )

    def test_a_step_only_one_run_has_is_dashes_in_the_other(self):
        short = {"-": {"store": ""}, "100:3000": {"store_rss_mib": "11"}}
        long = {"-": {"store": ""}, "100:3000": {"store_rss_mib": "22"}, "1000:6000": {"store_rss_mib": "33"}}
        for first, second, cells in ((short, long, ["-", "33"]), (long, short, ["33", "-"])):
            with self.subTest(first=first is short):
                directory = tempfile.mkdtemp(dir=self.dir.name)
                table = grid(render([run(directory, "a", "etcd", first), run(directory, "b", "etcd", second)]))
                titles = [row[0] for row in table if row[0].startswith("**")]
                self.assertEqual(titles, ["**100 nodes, 3,000 pods**", "**1,000 nodes, 6,000 pods**"])
                self.assertEqual(table[-1], ["the store's resident memory (MiB)", *cells])

    def test_express_prices_its_reads_and_standard_prices_its_own(self):
        steps = {"-": {"store": ""}, "100:3000": {"quiet_s": "100", "requests_get": "600000", "requests_read": "400000", "store_bytes": "0"}}
        for store, month in (("s3://bucket--euc1-az2--x-s3", "848.84"), ("s3://bucket", "11,300.40")):
            with self.subTest(store=store):
                table = self.table(steps, a=store)
                self.assertEqual(table["requests at rest, a month ($)"], [month])
                self.assertEqual(table["checkpoints, a month ($)"], ["0.00"])
                self.assertEqual(table["together, a month ($)"], [month])

    def test_a_priced_run_that_failed_before_its_window_has_no_price_and_leaves_the_others_theirs(self):
        early = {"-": {"store": ""}, "100:3000": {"nodes_ready_s": "12.0", "failed": "the store was not serving"}}
        directory = tempfile.mkdtemp(dir=self.dir.name)
        table = rows(render([run(directory, "a", "s3://bucket--euc1-az2--x-s3", early), run(directory, "b", "s3://bucket?prefix=p/")]))
        self.assertEqual(table["ended with"], ["the store was not serving", "-"])
        self.assertEqual(table["nodes Ready after their creation (s)"], ["12.0", "-"])
        self.assertEqual(table["requests at rest, a month ($)"], ["-", "142.70"])
        self.assertEqual(table["together, a month ($)"], ["-", "145.36"])
        self.assertEqual(table["append requests a second at rest"], ["-", "10.00"])

    def test_the_note_comes_with_a_price_and_names_what_a_checkpoint_sends(self):
        lines = render([run(self.dir.name, "a", "s3://bucket?prefix=p/")]).splitlines()
        self.assertEqual(lines[-2], "")
        self.assertTrue(lines[-1].startswith(f"Prices of eu-central-1 read on {report.PRICES_READ}, a month of 730 hours."))
        self.assertIn(
            "a checkpoint, one in 4,096 appends and one more for each 4 KiB of its upload, 20,000 at most, is priced as the create of its header object and of a part for each 6 MiB of its upload, its upload, the 4 other requests of its collection and a trim for each 100 appends.",
            lines[-1],
        )
        self.assertIn(
            "Its upload is counted at the weight of what lives, which beside the keys and values counts 256 bytes for each version and each lease, and as if nothing compressed it.",
            lines[-1],
        )

    def test_no_note_without_a_price(self):
        for store in ("etcd", "file:///j", "mem://", "dynamodb://t?bucket=b", "s3://bucket?endpoint=http://rustfs:9000"):
            with self.subTest(store=store):
                directory = tempfile.mkdtemp(dir=self.dir.name)
                text = render([run(directory, "a", store)])
                self.assertNotIn("Prices", text)
                self.assertTrue(text.splitlines()[-1].startswith("| "))
        early = {"-": {"store": ""}, "100:3000": {"nodes_ready_s": "12.0", "failed": "store exited"}}
        self.assertNotIn("Prices", render([run(self.dir.name, "early", "s3://bucket", early)]))

    def test_a_step_that_is_not_nodes_and_pods_refuses_its_directory(self):
        for step in ("100", "100:", ":3000", "a:b", "100:3000:1", "", "100:3,000"):
            with self.subTest(step=step):
                self.refused(f"-\tstore\tetcd\n{step}\tstore_rss_mib\t60\n")

    def test_a_figure_that_is_not_a_finite_number_refuses_its_directory(self):
        for value in ("", "x", "nan", "inf", "-inf", "1e999", "12 s", "6,0"):
            with self.subTest(value=value):
                self.refused(f"-\tstore\tetcd\n100:3000\tstore_rss_mib\t{value}\n")

    def test_a_store_that_is_no_url_refuses_its_directory(self):
        self.refused("-\tstore\ts3://[bucket?prefix=p/\n-\tfailed\tstore exited\n")

    def test_a_file_that_cannot_be_opened_refuses_its_directory(self):
        bad = run(self.dir.name, "bad", "etcd")
        with unittest.mock.patch.object(Path, "read_text", side_effect=PermissionError("denied")):
            self.assertEqual(report.read([bad]), ([], ["report.py: denied"]))

    def test_no_table_when_no_directory_can_be_read(self):
        done = subprocess.run([sys.executable, "-I", report.__file__, str(Path(self.dir.name) / "missing")], capture_output=True, text=True)
        self.assertEqual((done.returncode, done.stdout), (1, ""))

    def test_the_line_under_the_header_has_a_cell_for_each_column(self):
        lines = render([run(self.dir.name, "a", "etcd"), run(self.dir.name, "b", "mem://")]).splitlines()
        self.assertEqual(lines[1], "|---|---|---|")

    def test_a_kind_of_request_that_no_run_sent_has_no_row(self):
        steps = {"-": {"store": ""}, "100:3000": {"quiet_s": "100", "requests_append": "10", "requests_trim": "0", "store_bytes": "0"}}
        table = self.table(steps, a="mem://", b="file:///j")
        self.assertIn("append requests a second at rest", table)
        self.assertNotIn("trim requests a second at rest", table)
        self.assertNotIn("get requests a second at rest", table)

    def test_a_store_and_a_failure_are_text(self):
        directory = tempfile.mkdtemp(dir=self.dir.name)
        steps = {"-": {"store": ""}, "100:3000": {"failed": "nan"}}
        table = rows(render([run(directory, "a", "s3://bucket", steps)]))
        self.assertEqual(table["store"], ["S3 Standard"])
        self.assertEqual(table["ended with"], ["nan"])

    def test_a_file_cut_anywhere_is_refused_or_rendered(self):
        window = {"store_bytes": WINDOW["store_bytes"], **WINDOW}
        steps = {"-": {"store": ""}, "100:3000": {"nodes_ready_s": "12.3", **window}, "1000:6000": {"nodes_ready_s": "45.6", "store_bytes": "6.5536e+06", "failed": "interrupted by SIGTERM"}}
        text = (Path(run(self.dir.name, "whole", "s3://bucket--euc1-az2--x-s3?prefix=p/", steps)) / "result.tsv").read_text()
        cut = Path(self.dir.name) / "cut"
        cut.mkdir()
        for n in range(len(text) + 1):
            (cut / "result.tsv").write_text(text[:n])
            runs, problems = report.read([str(cut)])
            self.assertEqual(len(runs) + len(problems), 1, text[:n])
            if runs:
                report.render(runs)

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
