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
	"golang.org/x/sync/errgroup"
)

var (
	WaitBeforeFailpoint = time.Second
	WaitJitter          = 200 * time.Millisecond
	WaitAfterFailpoint  = time.Second
)

const startTimeout = 30 * time.Second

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
}

func (s Scenario) Name() string {
	checkpoints := "default"
	if s.CheckpointSegments > 0 {
		checkpoints = strconv.Itoa(s.CheckpointSegments)
	}
	return fmt.Sprintf("%s/Processes%d/CheckpointSegments%s", s.Profile.Name, s.Processes, checkpoints)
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
	c, err := NewCluster(Options{Processes: s.Processes, CheckpointSegments: s.CheckpointSegments, Binary: binary, LogDir: logs})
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

// crashes reports a process that panicked, met a fatal error of the runtime, or stopped with an error other than
// another writer's taking the log, which its supervisor would otherwise start again unseen.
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
		for line := range strings.SplitSeq(string(data), "\n") {
			stopped := strings.Contains(line, " level=ERROR msg=stopped ") && !strings.HasSuffix(line, fenced)
			if strings.HasPrefix(line, "panic:") || strings.HasPrefix(line, "fatal error:") || stopped {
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
	clus := c.Etcd(nil)
	g := errgroup.Group{}
	failpointInjected := make(chan report.FailpointInjection, 1)

	baseTime := time.Now()
	ids := identity.NewIDProvider()
	g.Go(func() error {
		defer close(failpointInjected)
		time.Sleep(randomizeTime(WaitBeforeFailpoint, WaitJitter))
		start := time.Since(baseTime)
		end := time.Since(baseTime)
		time.Sleep(randomizeTime(WaitAfterFailpoint, WaitJitter))
		failpointInjected <- report.FailpointInjection{Start: start, End: end, Name: "none"}
		return nil
	})
	trafficSet := client.NewSet(ids, baseTime)
	defer trafficSet.Close()
	maxRevisionChan := make(chan int64, 1)
	g.Go(func() error {
		defer close(maxRevisionChan)
		operationReport := traffic.SimulateTraffic(ctx, t, lg, clus, s.Profile.Profile, s.Profile.Traffic, failpointInjected, trafficSet)
		maxRevision := report.OperationsMaxRevision(operationReport)
		maxRevisionChan <- maxRevision
		lg.Info("Finished simulating Traffic", zap.Int64("max-revision", maxRevision))
		return nil
	})
	watchSet := client.NewSet(ids, baseTime)
	defer watchSet.Close()
	g.Go(func() error {
		return client.CollectClusterWatchEvents(ctx, client.CollectClusterWatchEventsParam{
			Lg:              lg,
			Endpoints:       clus.EndpointsGRPC(),
			MaxRevisionChan: maxRevisionChan,
			ClientSet:       watchSet,
		})
	})
	if err := g.Wait(); err != nil {
		t.Error(err)
	}
	return slices.Concat(trafficSet.Reports(), watchSet.Reports())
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
