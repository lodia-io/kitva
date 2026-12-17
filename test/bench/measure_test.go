package bench

import (
	"os/exec"
	"testing"
	"time"
)

const metrics = `# HELP kitva_journal_requests_total Requests the journal was asked, by kind.
# TYPE kitva_journal_requests_total counter
kitva_journal_requests_total{op="append"} 2000
kitva_journal_requests_total{op="get"} 31
kitva_journal_requests_total{op="trim"} 0
# HELP kitva_keys Keys that live.
# TYPE kitva_keys gauge
kitva_keys 2000
`

func TestTheJournalRequestsAreReadFromMetricsByKind(t *testing.T) {
	got, err := requestsOf(metrics)
	if err != nil || len(got) != 3 || got["append"] != 2000 || got["get"] != 31 || got["trim"] != 0 {
		t.Errorf("got %v, %v", got, err)
	}
}

func TestMetricsWithoutTheRequestsOrNotMetricsAtAllAreAnError(t *testing.T) {
	for name, text := range map[string]string{
		"no family":  "# TYPE kitva_keys gauge\nkitva_keys 3\n",
		"not parsed": "kitva_journal_requests_total{op=\"get\" 1\n",
	} {
		if got, err := requestsOf(text); err == nil {
			t.Errorf("%s: got %v with no error", name, got)
		}
	}
}

func burner(t *testing.T) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "sh", "-c", "while :; do :; done")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Wait() })
	return cmd
}

func TestTheMeterReadsTheCPUAndTheResidentMemoryOfAnotherProcess(t *testing.T) {
	cmd := burner(t)
	m, err := newMeter(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	before, err := m.cpu()
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	after, err := m.cpu()
	if err != nil {
		t.Fatal(err)
	}
	if used := after - before; used < 0.3 || used > 1.3 {
		t.Errorf("a loop that ran for 1 s used %.2f s of CPU", used)
	}
	if rss, err := m.rss(); err != nil || rss < 0.1 || rss > 100 {
		t.Errorf("a shell is %v MiB resident, %v", rss, err)
	}
}
