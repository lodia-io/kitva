package robustness

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/tests/v3/robustness/client"
	"go.etcd.io/etcd/tests/v3/robustness/identity"
	"go.etcd.io/etcd/tests/v3/robustness/model"
	"go.etcd.io/etcd/tests/v3/robustness/report"
	"go.etcd.io/etcd/tests/v3/robustness/scenarios"
	"go.etcd.io/etcd/tests/v3/robustness/traffic"
	"go.etcd.io/etcd/tests/v3/robustness/validate"
	"go.kitva.io/kitva/internal/ledger"
	"go.uber.org/zap"
)

const (
	waitBeforeFailpoint = time.Second
	waitJitter          = 200 * time.Millisecond
	waitAfterFailpoint  = time.Second
	startTimeout        = 30 * time.Second
)

var catchUpTimeout = time.Minute

// pathless is the traffic whose standbys reach the writer through the journal alone.
const pathless = "EtcdTrafficDeleteLeases"

type Profile struct {
	Name    string
	Traffic traffic.Traffic
	Profile traffic.Profile
}

// Profiles returns etcd's profiles from its exploratory scenarios, one for each name.
func Profiles(t *testing.T) []Profile {
	var out []Profile
	for _, s := range scenarios.Exploratory(t) {
		name := path.Dir(filepath.ToSlash(s.Name))
		if !slices.ContainsFunc(out, func(p Profile) bool { return p.Name == name }) {
			out = append(out, Profile{Name: name, Traffic: s.Traffic, Profile: s.Profile})
		}
	}
	return out
}

type Scenario struct {
	Profile            Profile
	Processes          int
	CheckpointSegments int
	Failpoint          Failpoint
}

func (s Scenario) advertises() bool { return s.Profile.Name != pathless }

func (s Scenario) Name() string {
	checkpoints := "Default"
	if s.CheckpointSegments > 0 {
		checkpoints = strconv.Itoa(s.CheckpointSegments)
	}
	failpoint := "NoFailpoint"
	if s.Failpoint != nil {
		failpoint = s.Failpoint.Name()
	}
	return fmt.Sprintf("%s/Processes%d/CheckpointSegments%s/%s", s.Profile.Name, s.Processes, checkpoints, failpoint)
}

// Run follows etcd's testRobustness and runScenario: it starts the cluster, runs the traffic and the watches of
// etcd's tests against the front, and validates what clients saw against the requests that persisted, which are the
// log as the journal saw it land. It saves the report, with the journal's record and the processes' logs, before it
// validates, and keeps them if the run fails.
func Run(ctx context.Context, t *testing.T, lg *zap.Logger, s Scenario, binary string) {
	logs, err := os.MkdirTemp("", "krlogs")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(logs)
	c, err := NewCluster(Options{Processes: s.Processes, CheckpointSegments: s.CheckpointSegments, Advertise: s.advertises(), Binary: binary, LogDir: logs})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	reportPath := resultsDirectory(t)
	r, err := report.NewTestReport(lg, reportPath, map[string]string{}, &report.TrafficDetail{ExpectUniqueRevision: s.Profile.Traffic.ExpectUniqueRevision()})
	if err != nil {
		t.Fatal(err)
	}
	panicked := true
	defer func() {
		if err := r.Finalize(t.Failed(), panicked); err != nil {
			t.Error(err)
		}
	}()

	startCtx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	if err := c.Front.WaitReady(startCtx); err != nil {
		t.Fatalf("no process serves after %v: %v", startTimeout, err)
	}

	clientReports := runScenario(ctx, t, s, lg, c)
	c.Close()
	r.SetClientReports(clientReports)
	if err := r.SaveEtcdData(); err != nil {
		t.Error(err)
	}
	if err := c.Store.Save(filepath.Join(reportPath, "journal")); err != nil {
		t.Error(err)
	}
	if err := os.CopyFS(filepath.Join(reportPath, "logs"), os.DirFS(logs)); err != nil {
		t.Error(err)
	}
	if err := crashes(logs); err != nil {
		t.Error(err)
	}

	persisted, err := persistedRequests(c)
	if err != nil {
		t.Errorf("the persisted requests: %v", err)
	}
	lg.Info("The persisted requests", zap.Int("requests", len(persisted)), zap.Int("segments", c.Store.Entries(Prefix)))
	// @todo drop once etcd counts a failed transaction as persisted only by its unique operations (validate/patch_history.go)
	validated := dropUnpersistedTxns(clientReports, persisted)
	result := validate.ValidateAndReturnVisualize(lg, validate.Config{ExpectRevisionUnique: s.Profile.Traffic.ExpectUniqueRevision()}, validated, persisted, 5*time.Minute)
	if err := result.Error(); err != nil {
		t.Error(err)
	} else {
		r.SetVisualizer(result.Linearization.Visualize)
	}
	panicked = false
}

// sigterm and sigkill are the lines the test writes into a process's log before it sends the process that signal.
const (
	sigterm = "--- SIGTERM from the test"
	sigkill = "--- SIGKILL from the test"
)

// crashes reports a process that panicked, met a fatal error of the runtime, stopped with an error, or died of a
// signal the test did not send, which its supervisor would otherwise start again unseen; a stop because another
// writer took the log is none. A stop in order logs no error, so an error after the test's SIGTERM is a crash too.
func crashes(dir string) error {
	files, err := filepath.Glob(filepath.Join(dir, "kitva-*.log"))
	if err != nil {
		return err
	}
	fenced := " err=" + strconv.Quote(ledger.ErrFenced.Error())
	var found []string
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		terminated, killed := false, false
		for line := range strings.SplitSeq(string(data), "\n") {
			switch {
			case strings.HasPrefix(line, "--- start "):
				terminated, killed = false, false
			case line == sigterm:
				terminated = true
			case line == sigkill:
				killed = true
			}
			stopped := strings.Contains(line, " level=ERROR msg=stopped ") && !strings.HasSuffix(line, fenced)
			sent := killed && line == "--- exit: signal: killed" || terminated && line == "--- exit: signal: terminated"
			signaled := strings.HasPrefix(line, "--- exit: signal: ") && !sent
			if strings.HasPrefix(line, "panic:") || strings.HasPrefix(line, "fatal error:") || stopped || signaled {
				found = append(found, filepath.Base(f)+": "+line)
			}
		}
	}
	if len(found) > 0 {
		return fmt.Errorf("a process crashed or stopped with an error:\n%s", strings.Join(found, "\n"))
	}
	return nil
}

// persistedRequests fails when the record holds no request: etcd's validator then skips the watch and serializable
// checks and reports success.
func persistedRequests(c *Cluster) ([]model.EtcdRequest, error) {
	entries, err := c.Store.Record(Prefix)
	if err != nil {
		return nil, err
	}
	requests, err := PersistedRequests(entries)
	if err != nil {
		return requests, err
	}
	if len(requests) == 0 {
		return nil, fmt.Errorf("the record of %s holds %d entries and no request", Prefix, len(entries))
	}
	return requests, nil
}

func runScenario(ctx context.Context, t *testing.T, s Scenario, lg *zap.Logger, c *Cluster) []report.ClientReport {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	clus := c.Etcd()
	var wg sync.WaitGroup
	failpointInjected := make(chan report.FailpointInjection, 1)

	baseTime := time.Now()
	ids := identity.NewIDProvider()
	wg.Go(func() {
		defer close(failpointInjected)
		time.Sleep(randomizeTime(waitBeforeFailpoint, waitJitter))
		name := "NoFailpoint"
		start := time.Since(baseTime)
		if s.Failpoint != nil {
			name = s.Failpoint.Name()
			if err := inject(ctx, lg, c, s.Failpoint); err != nil {
				t.Error(err)
				cancel()
				return
			}
		}
		end := time.Since(baseTime)
		time.Sleep(randomizeTime(waitAfterFailpoint, waitJitter))
		failpointInjected <- report.FailpointInjection{Start: start, End: end, Name: name}
	})
	trafficSet := client.NewSet(ids, baseTime)
	defer trafficSet.Close()
	maxRevisionChan := make(chan int64, 1)
	wg.Go(func() {
		defer close(maxRevisionChan)
		operationReport := traffic.SimulateTraffic(ctx, t, lg, clus, s.Profile.Profile, s.Profile.Traffic, failpointInjected, trafficSet)
		maxRevision := report.OperationsMaxRevision(operationReport)
		maxRevisionChan <- maxRevision
		lg.Info("Finished simulating Traffic", zap.Int64("max-revision", maxRevision))
	})
	watchSet := client.NewSet(ids, baseTime)
	watched := make(chan error, 1)
	go func() {
		// @todo pass ctx, cancelled catchUpTimeout after the traffic's end, and wait for the collector once etcd's
		// watchUntilRevision returns when its context ends: on a cancelled context, or once its clients are closed, it
		// opens a new watch at once, without end, so it gets a context that is never cancelled and is left behind if it
		// does not catch up.
		watched <- client.CollectClusterWatchEvents(context.WithoutCancel(ctx), client.CollectClusterWatchEventsParam{
			Lg:              lg,
			Endpoints:       clus.EndpointsGRPC(),
			MaxRevisionChan: maxRevisionChan,
			ClientSet:       watchSet,
		})
	}()
	wg.Wait()
	select {
	case err := <-watched:
		if err != nil {
			t.Error(err)
		}
		return slices.Concat(trafficSet.Reports(), watchSet.Reports())
	case <-time.After(catchUpTimeout):
		t.Errorf("the watch did not reach the traffic's last revision within %v of the traffic's end; the report holds the traffic's clients only", catchUpTimeout)
		return trafficSet.Reports()
	}
}

func randomizeTime(base, jitter time.Duration) time.Duration {
	return base - jitter + time.Duration(rand.Int63n(int64(jitter)*2))
}

func resultsDirectory(t *testing.T) string {
	dir, ok := os.LookupEnv("RESULTS_DIR")
	if !ok {
		dir = os.TempDir()
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, strings.ReplaceAll(t.Name(), "/", "_"), strconv.FormatInt(time.Now().UnixNano(), 10))
	if err := os.MkdirAll(p, 0o700); err != nil {
		t.Fatal(err)
	}
	return p
}
