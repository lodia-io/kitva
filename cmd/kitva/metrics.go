package main

import (
	"sync/atomic"

	grpcprom "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"go.kitva.io/kitva/internal/journals"
	"go.kitva.io/kitva/internal/server"
)

// newRegistry makes the process's own registry: the Go and process collectors, the gRPC server's counters as etcd
// registers them, the node's gauges and, when there is a journal, its requests.
// The node is nil until the journal is open, and counted is nil with -memory.
func newRegistry(node *atomic.Pointer[server.Node], counted *journals.Counted) (*prometheus.Registry, *grpcprom.ServerMetrics) {
	reg := prometheus.NewRegistry()
	grpcMetrics := grpcprom.NewServerMetrics()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), grpcMetrics, newNodeCollector(node))
	if counted != nil {
		counted.Register(reg)
	}
	return reg, grpcMetrics
}

type nodeCollector struct {
	node                                                                                             *atomic.Pointer[server.Node]
	writer, revision, keys, liveBytes, quotaBytes, historyBytes, leases, checkpoints, logIndex, term *prometheus.Desc
}

func newNodeCollector(node *atomic.Pointer[server.Node]) *nodeCollector {
	desc := func(name, help string) *prometheus.Desc { return prometheus.NewDesc(name, help, nil, nil) }
	return &nodeCollector{
		node:         node,
		writer:       desc("kitva_writer", "1 while this process is the writer, else 0."),
		revision:     desc("kitva_revision", "The newest revision readers see."),
		keys:         desc("kitva_keys", "Keys that live."),
		liveBytes:    desc("kitva_live_bytes", "What the versions and leases that live weigh, as the quota counts them: a version's key, its value and 256 bytes, and 256 bytes a lease."),
		quotaBytes:   desc("kitva_quota_bytes", "The quota, past which what grows the state is refused; 0 for none."),
		historyBytes: desc("kitva_history_bytes", "What the versions that no longer live weigh: their keys, their values and 256 bytes each."),
		leases:       desc("kitva_leases", "Leases granted and not yet revoked or expired."),
		checkpoints:  desc("kitva_checkpoints_total", "Checkpoints this process wrote."),
		logIndex:     desc("kitva_log_index", "The index of the last segment the state holds."),
		term:         desc("kitva_term", "The term this process writes in, 0 until it takes the lock."),
	}
}

func (c *nodeCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.writer, c.revision, c.keys, c.liveBytes, c.quotaBytes, c.historyBytes, c.leases, c.checkpoints, c.logIndex, c.term} {
		ch <- d
	}
}

func (c *nodeCollector) Collect(ch chan<- prometheus.Metric) {
	n := c.node.Load()
	writer := 0.0
	if n != nil && n.Serving() {
		writer = 1
	}
	ch <- prometheus.MustNewConstMetric(c.writer, prometheus.GaugeValue, writer)
	if n == nil {
		return
	}
	rev, keys, live, leases, history := n.Stats()
	ch <- prometheus.MustNewConstMetric(c.revision, prometheus.GaugeValue, float64(rev))
	ch <- prometheus.MustNewConstMetric(c.keys, prometheus.GaugeValue, float64(keys))
	ch <- prometheus.MustNewConstMetric(c.liveBytes, prometheus.GaugeValue, float64(live))
	ch <- prometheus.MustNewConstMetric(c.quotaBytes, prometheus.GaugeValue, float64(n.QuotaBytes))
	ch <- prometheus.MustNewConstMetric(c.historyBytes, prometheus.GaugeValue, float64(history))
	ch <- prometheus.MustNewConstMetric(c.leases, prometheus.GaugeValue, float64(leases))
	ch <- prometheus.MustNewConstMetric(c.checkpoints, prometheus.CounterValue, float64(n.Checkpoints.Load()))
	if n.Ledger != nil {
		ch <- prometheus.MustNewConstMetric(c.logIndex, prometheus.GaugeValue, float64(n.Ledger.Loaded()))
		ch <- prometheus.MustNewConstMetric(c.term, prometheus.GaugeValue, float64(n.Ledger.Term()))
	}
}
