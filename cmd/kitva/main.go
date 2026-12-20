// kitva speaks etcd's v3 API and keeps its state in a journal.
//
//	kitva run           serves; with -memory it keeps nothing, which is what Leases and Events need
//	kitva fork          writes the state of one prefix anew under another, in the same journal or not
//	kitva journal test  checks journals against the rules of their contract
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"net/url"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.etcd.io/etcd/client/pkg/v3/tlsutil"

	"go.kitva.io/kitva/internal/journals"
	"go.kitva.io/kitva/internal/journals/file"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/internal/server"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journaltest"
	"go.kitva.io/kitva/journal/remote"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: kitva run|fork|journal test [flags]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	var err error
	switch os.Args[1] {
	case "run":
		err = run(ctx, log, os.Args[2:])
	case "fork":
		err = fork(ctx, log, os.Stdout, os.Args[2:])
	case "journal":
		err = journalCommand(ctx, log, os.Stdout, os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	stop()
	if err != nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

// again calls try until it succeeds, fails in a way no wait mends, or has failed tries times, never when tries is 0.
// It pauses between calls, longer each time up to a bound, and logs each failed try.
func again(ctx context.Context, log *slog.Logger, tries int, try func() error) error {
	pause := 100 * time.Millisecond
	for n := 1; ; n++ {
		err := try()
		if err == nil || ctx.Err() != nil || n == tries || errors.Is(err, ledger.ErrBrokenRule) || errors.Is(err, remote.ErrUnimplemented) || errors.Is(err, remote.ErrNoStore) {
			return err
		}
		log.WarnContext(ctx, "the journal is not ready", "try", n, "again after", pause, "err", err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(pause):
		}
		pause = min(2*pause, 2*time.Second)
	}
}

func openTimes(ctx context.Context, log *slog.Logger, u *journals.URL, tries int) (opened *journals.Opened, err error) {
	err = again(ctx, log, tries, func() (err error) {
		opened, err = journals.Open(ctx, u)
		return err
	})
	return opened, err
}

func fork(ctx context.Context, log *slog.Logger, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("fork", flag.ExitOnError)
	from := fs.String("from", "", "the journal and prefix whose state is taken, as -journal of run takes them; a node may be serving it")
	to := fs.String("to", "", "the journal and prefix to write it to, the same journal or another, where no node has served and no fork has begun")
	_ = fs.Parse(args)
	var urls [2]*journals.URL
	for i, f := range []struct{ name, raw string }{{"-from", *from}, {"-to", *to}} {
		u, err := journals.Parse(f.raw)
		if err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
		if u.Scheme == "mem" {
			return fmt.Errorf("%s: %w", f.name, errNoOther)
		}
		urls[i] = u
	}
	if to := urls[1]; to.Scheme == "file" {
		if err := file.CheckNotRoots(to.Name, to.Prefix); err != nil {
			return fmt.Errorf("-to: %w", err)
		}
	}
	limitMemory(ctx, log)
	var cfgs [2]ledger.Config
	var opened []*journals.Opened
	defer func() {
		for _, o := range opened {
			o.Close()
		}
	}()
	for i, u := range urls {
		o, err := openTimes(ctx, log, u, 3)
		if err != nil {
			return fmt.Errorf("%w; nothing was written, so the fork can be run again into the same prefix", err)
		}
		opened = append(opened, o)
		cfgs[i] = ledger.Config{Journal: o.Journal, Prefix: u.Prefix, Log: log}
	}
	forked, err := ledger.Fork(ctx, cfgs[0], cfgs[1], server.New(server.Config{Log: log}))
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "revision %d with %d keys, at index %d\n", forked.Revision, forked.Keys, forked.Index)
	return nil
}

var errNoOther = errors.New("mem:// is refused: no other process reaches a journal in memory")

// limitMemory sets Go's memory limit from the container's, and has the collector run earlier than its default unless
// the environment says how.
func limitMemory(ctx context.Context, log *slog.Logger) {
	if _, err := memlimit.Set(memlimit.WithProvider(memlimit.ApplyFallback(memlimit.FromCgroup, memlimit.FromSystem))); err != nil {
		log.WarnContext(ctx, "Go's memory limit is not set", "err", err)
	}
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(75)
	}
}

type multiple []string

func (m *multiple) String() string     { return strings.Join(*m, " ") }
func (m *multiple) Set(s string) error { *m = append(*m, s); return nil }

func journalCommand(ctx context.Context, log *slog.Logger, out io.Writer, args []string) error {
	if len(args) == 0 || args[0] != "test" {
		return errors.New("usage: kitva journal test -journal <url> [-journal <url>]")
	}
	fs := flag.NewFlagSet("journal test", flag.ExitOnError)
	var raw multiple
	fs.Var(&raw, "journal", "a journal to check, as -journal of run takes it; twice for two provider processes on one store, with one prefix")
	_ = fs.Parse(args[1:])
	if len(raw) < 1 || len(raw) > 2 {
		return errors.New("journal test takes -journal once or twice")
	}
	urls := make([]*journals.URL, len(raw))
	for i, r := range raw {
		u, err := journals.Parse(r)
		if err != nil {
			return err
		}
		if u.Scheme == "mem" {
			return errNoOther
		}
		urls[i] = u
	}
	if len(urls) == 2 && urls[0].Prefix != urls[1].Prefix {
		return fmt.Errorf("the two journals have the prefixes %q and %q, and a check needs one", urls[0].Prefix, urls[1].Prefix)
	}
	toOpen := urls
	if len(urls) == 1 {
		toOpen = []*journals.URL{urls[0], urls[0]}
	}
	var opened []*journals.Opened
	defer func() {
		for _, o := range opened {
			o.Close()
		}
	}()
	for _, u := range toOpen {
		o, err := openTimes(ctx, log, u, 3)
		if err != nil {
			return err
		}
		opened = append(opened, o)
	}
	next := 0
	results := journaltest.Test(ctx, urls[0].Prefix, func() journal.Journal {
		next++
		return opened[next-1].Journal
	})
	for _, u := range urls {
		if u.Scheme == "unix" {
			r := remote.Test(ctx, u.Name, u.Prefix)
			r.Name += " on " + u.Name
			results = append(results, r)
		}
	}
	var failed int
	for _, r := range results {
		if len(r.Failed) == 0 {
			fmt.Fprintf(out, "ok    %s\n", r.Name)
			continue
		}
		failed++
		fmt.Fprintf(out, "FAIL  %s\n", r.Name)
		for _, f := range r.Failed {
			fmt.Fprintf(out, "      %s\n", f)
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d checks failed", failed, len(results))
	}
	fmt.Fprintf(out, "%d checks passed\n", len(results))
	return nil
}

func run(ctx context.Context, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	listen := fs.String("listen", ":2379", "where the etcd API is served")
	admin := fs.String("admin", ":9090", "where /metrics, /livez, /readyz, /alive and /checkpoint are served")
	profiling := fs.Bool("pprof", false, "serve net/http/pprof under /debug/pprof/ on -admin")
	advertise := fs.String("advertise", "", "the host:port at which other nodes reach this one's -admin: a node that waits for the lock asks the writer there whether it lives, and without it challenges the writer in the lock and takes over later")
	memory := fs.Bool("memory", false, "keep nothing: no journal, no lock, and an empty state at every start")
	where := fs.String("journal", "", "where the state lives: s3://<bucket>, dynamodb://<table>?bucket=<bucket>, file:///<directory> or unix:///<socket>, each with ?prefix=<prefix>/")
	ttl := fs.Duration("lock-ttl", 6*time.Second, "how long a challenge in the lock stands unanswered before the node that waits takes it")
	renew := fs.Duration("lock-renew", 2*time.Second, "how often the writer reads its lock, and a node that waits and cannot ask the writer at its -advertise reads it")
	quota := fs.Int64("quota-bytes", 0, "refuse what grows the state once the versions and leases that live weigh this much, a version its key, its value and 256 bytes and a lease 256 bytes; a third of the container's memory and 2 GiB at most by default, 0 for none")
	ckptSegments := fs.Int("checkpoint-segments", 4096, "write a checkpoint once the log after the last one has this many segments and one more for each 4 KiB that the last one stored, 20,000 at most or this if it is higher, or holds 64 MiB and no fewer bytes than the last one held, both counted before compression")
	certFile := fs.String("cert-file", "", "serve the etcd API over TLS with this certificate, read again at every handshake; needs -key-file")
	keyFile := fs.String("key-file", "", "the key of -cert-file, read again at every handshake")
	caFile := fs.String("trusted-ca-file", "", "the CAs a client's certificate must be signed by, read once at the start; a client without one is refused")
	clientCertAuth := fs.Bool("client-cert-auth", false, "refuse a client without a certificate that -trusted-ca-file, or else the system's roots, verify")
	_ = fs.Parse(args)
	if *renew <= 0 || *renew > *ttl/12*5 {
		return fmt.Errorf("-lock-renew %v with -lock-ttl %v: the period must be above zero, and two of it must fit in five sixths of the validity", *renew, *ttl)
	}
	if *advertise != "" {
		if *memory {
			return errors.New("-advertise with -memory: no other node waits for one that keeps nothing")
		}
		if err := checkAddress(*advertise); err != nil {
			return fmt.Errorf("-advertise: %w", err)
		}
	}

	var u *journals.URL
	var counted *journals.Counted
	if !*memory {
		var err error
		if u, err = journals.Parse(*where); err != nil {
			return err
		}
		counted = journals.NewCounted()
	}
	tlsConfig, err := serverTLS(log, *certFile, *keyFile, *caFile, *clientCertAuth)
	if err != nil {
		return err
	}

	var node atomic.Pointer[server.Node]
	reg, grpcMetrics := newRegistry(&node, counted)
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("/livez", server.Livez(node.Load))
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if n := node.Load(); n != nil && n.Serving() {
			return
		}
		http.Error(w, "not the writer", http.StatusServiceUnavailable)
	})
	mux.Handle("/alive", server.Alive(node.Load))
	mux.HandleFunc("POST /checkpoint", func(w http.ResponseWriter, r *http.Request) {
		n := node.Load()
		if n == nil {
			http.Error(w, "the journal is not open yet", http.StatusServiceUnavailable)
			return
		}
		if err := n.Checkpoint(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
	if *profiling {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	adminListener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", *admin)
	if err != nil {
		return fmt.Errorf("-admin: %w", err)
	}
	adminServer := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := adminServer.Serve(adminListener); !errors.Is(err, http.ErrServerClosed) {
			log.ErrorContext(ctx, "admin", "err", err)
		}
	}()
	defer adminServer.Close()

	ask := asker()
	limitMemory(ctx, log)
	limit := containerMemory(ctx, log, memlimit.FromCgroup)
	given := false
	fs.Visit(func(f *flag.Flag) { given = given || f.Name == "quota-bytes" })
	cfg := server.Config{Log: log, Memory: limit, QuotaBytes: quotaFor(ctx, log, given, *quota, limit), CheckpointSegments: *ckptSegments, TLS: tlsConfig, GRPCMetrics: grpcMetrics}
	if !*memory {
		var opened *journals.Opened
		err := again(ctx, log, 0, func() error {
			j, err := journals.Open(ctx, u)
			if err != nil {
				return err
			}
			counted.Journal = j.Journal
			led, err := ledger.Open(ctx, ledger.Config{Journal: counted, Prefix: u.Prefix, TTL: *ttl, Renew: *renew, Address: *advertise, Ask: ask, Log: log})
			if err != nil {
				j.Close()
				return err
			}
			opened, cfg.Ledger = j, led
			return nil
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		defer opened.Close()
		opening := []any{"journal", u.Journal(), "prefix", u.Prefix}
		if p := opened.Provider; p.Name != "" {
			opening = append(opening, "provider", p.Name, "version", p.Version)
		}
		log.InfoContext(ctx, "journal open", opening...)
	}
	n := server.NewNode(cfg)
	node.Store(n)

	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", *listen)
	if err != nil {
		return err
	}
	return n.Serve(ctx, lis)
}

// containerMemory is the limit on the memory of the process's container that read finds, 0 where nothing limits it. A
// limit that cannot be read is logged as an error, since the defaults of no limit may have the container killed.
func containerMemory(ctx context.Context, log *slog.Logger, read func() (uint64, error)) int64 {
	l, err := read()
	switch {
	case errors.Is(err, memlimit.ErrNoLimit) || errors.Is(err, memlimit.ErrNoCgroup) || errors.Is(err, memlimit.ErrCgroupsNotSupported):
		return 0
	case err != nil:
		log.ErrorContext(ctx, "the container's memory limit cannot be read, so the defaults are those of no limit", "err", err)
		return 0
	}
	return int64(l)
}

// quotaFor is the quota a node takes: a third of the container's memory and 2 GiB at most, unless one is given. One
// given above a third of the memory, none among them, is taken with a warning, since a node killed for its memory at
// every start cannot be mended by a delete.
func quotaFor(ctx context.Context, log *slog.Logger, given bool, quota, memory int64) int64 {
	const most = 2 << 30
	switch {
	case !given && memory > 0:
		return min(memory/3, most)
	case !given:
		return most
	case memory > 0 && (quota == 0 || quota > memory/3):
		log.WarnContext(ctx, "the quota is above a third of the container's memory", "quota", quota, "memory", memory)
	}
	return quota
}

// checkAddress says whether address is a host and a port that a URL can name.
func checkAddress(address string) error {
	u, err := url.Parse("http://" + address)
	if err != nil {
		return err
	}
	if port, err := strconv.ParseUint(u.Port(), 10, 16); err != nil || port == 0 || u.Hostname() == "" || u.Host != address {
		return fmt.Errorf("%q is not a host and a port", address)
	}
	return nil
}

// asker asks the node at an address for what its /alive answers. The address comes from the lock, so the question goes
// there and nowhere else, past any proxy of the environment and any redirect, and little is read of what answers.
func asker() func(context.Context, string) (ledger.Sign, error) {
	const most = 4 << 10
	client := &http.Client{
		Transport:     &http.Transport{MaxResponseHeaderBytes: most, IdleConnTimeout: time.Minute},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context, address string) (sign ledger.Sign, err error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/alive", nil)
		if err != nil {
			return sign, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return sign, err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, most))
		if err != nil {
			return sign, err
		}
		if resp.StatusCode != http.StatusOK {
			return sign, fmt.Errorf("%s answered %s", address, resp.Status)
		}
		err = json.Unmarshal(body, &sign)
		return sign, err
	}
}

// serverTLS is how the etcd API is served, from etcd's flags and with their meaning, or nil for plain text.
// Certificates stays empty, since crypto/tls otherwise calls GetCertificate only for a client that sends a server
// name, and one that dials an IP address sends none.
func serverTLS(log *slog.Logger, certFile, keyFile, caFile string, clientCertAuth bool) (*tls.Config, error) {
	switch {
	case certFile == "" && keyFile == "" && caFile != "":
		return nil, errors.New("-trusted-ca-file needs -cert-file and -key-file")
	case certFile == "" && keyFile == "" && clientCertAuth:
		return nil, errors.New("-client-cert-auth needs -cert-file and -key-file")
	case certFile == "" && keyFile == "":
		return nil, nil
	case certFile == "":
		return nil, errors.New("-key-file needs -cert-file")
	case keyFile == "":
		return nil, errors.New("-cert-file needs -key-file")
	}
	if _, err := loadPair(certFile, keyFile); err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert, err := loadPair(certFile, keyFile)
			if err != nil {
				log.WarnContext(hello.Context(), "a handshake failed: its certificate cannot be read", "err", err)
			}
			return cert, err
		},
	}
	if caFile != "" || clientCertAuth {
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	if caFile != "" {
		pool, err := tlsutil.NewCertPool([]string{caFile})
		if err != nil {
			return nil, fmt.Errorf("-trusted-ca-file: %w", err)
		}
		if pool.Equal(x509.NewCertPool()) {
			return nil, fmt.Errorf("-trusted-ca-file: no certificate in %s", caFile)
		}
		cfg.ClientCAs = pool
	}
	return cfg, nil
}

func loadPair(certFile, keyFile string) (*tls.Certificate, error) {
	certPEM, err := os.ReadFile(certFile)
	if err != nil {
		return nil, fmt.Errorf("-cert-file: %w", err)
	}
	keyPEM, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, fmt.Errorf("-key-file: %w", err)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("-cert-file %s and -key-file %s: %w", certFile, keyFile, err)
	}
	return &cert, nil
}
