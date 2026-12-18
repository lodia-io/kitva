package bench

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/shirou/gopsutil/v4/process"
)

type meter struct{ p *process.Process }

func newMeter(pid int) (meter, error) {
	p, err := process.NewProcess(int32(pid))
	return meter{p}, err
}

func (m meter) cpu() (float64, error) {
	t, err := m.p.Times()
	if err != nil {
		return 0, err
	}
	return t.User + t.System, nil
}

// rss returns MiB.
func (m meter) rss() (float64, error) {
	i, err := m.p.MemoryInfo()
	if err != nil {
		return 0, err
	}
	return float64(i.RSS) / (1 << 20), nil
}

func journalRequests(ctx context.Context, admin string) (map[string]float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+admin+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return requestsOf(string(body))
}

func requestsOf(text string) (map[string]float64, error) {
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(text))
	if err != nil {
		return nil, fmt.Errorf("/metrics does not parse: %w", err)
	}
	family, ok := families["kitva_journal_requests_total"]
	if !ok {
		return nil, errors.New("/metrics has no kitva_journal_requests_total")
	}
	counts := map[string]float64{}
	for _, m := range family.GetMetric() {
		for _, l := range m.GetLabel() {
			if l.GetName() == "op" {
				counts[l.GetValue()] = m.GetCounter().GetValue()
			}
		}
	}
	return counts, nil
}
