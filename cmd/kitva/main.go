// kitva speaks etcd's v3 API and keeps its state in a journal.
//
//	kitva run           serves; with -memory it keeps nothing, which is what Leases and Events need
//	kitva fork          makes one prefix of a journal a branch of another
//	kitva journal test  checks journals against the rules of their contract
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"go.kitva.io/kitva/internal/journals"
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
		err = fork(ctx, log, os.Args[2:])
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
		if err == nil || ctx.Err() != nil || n == tries || errors.Is(err, ledger.ErrBrokenRule) || errors.Is(err, ledger.ErrRoot) || errors.Is(err, remote.ErrUnimplemented) || errors.Is(err, remote.ErrNoStore) {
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

func fork(ctx context.Context, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("fork", flag.ExitOnError)
	from := fs.String("from", "", "the journal and prefix to branch from, as -journal of run takes them")
	to := fs.String("to", "", "the branch: the same journal, under a non-empty prefix where no node has taken the lock")
	_ = fs.Parse(args)
	source, err := journals.Parse(*from)
	if err != nil {
		return err
	}
	branch, err := journals.Parse(*to)
	if err != nil {
		return err
	}
	if source.Journal() != branch.Journal() {
		return fmt.Errorf("-from names %s and -to names %s: a fork across journals belongs to pass 9", source.Journal(), branch.Journal())
	}
	opened, err := openTimes(ctx, log, source, 3)
	if err != nil {
		return err
	}
	defer opened.Close()
	root, err := ledger.Fork(ctx, opened.Journal, source.Prefix, branch.Prefix)
	if err != nil {
		return err
	}
	fmt.Printf("checkpoint %d through segment %d\n", root.Checkpoint, root.Through)
	return nil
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
			return errors.New("mem:// is refused: no other process reaches a journal in memory")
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
	admin := fs.String("admin", ":9090", "where /metrics, /readyz and /checkpoint are served")
	memory := fs.Bool("memory", false, "keep nothing: no journal, no lock, and an empty state at every start")
	where := fs.String("journal", "", "where the state lives: s3://<bucket>, dynamodb://<table>?bucket=<bucket>, file:///<directory> or unix:///<socket>, each with ?prefix=<prefix>/")
	ttl := fs.Duration("lock-ttl", 6*time.Second, "how long the lock stays valid after a renewal")
	renew := fs.Duration("lock-renew", 2*time.Second, "how often the lock is renewed")
	quota := fs.Int64("quota-bytes", 0, "refuse puts once this many bytes of keys and values live; 0 for no limit")
	ckptSegments := fs.Int("checkpoint-segments", 4096, "write a checkpoint once the log after the last one has this many segments")
	ckptBytes := fs.Int("checkpoint-bytes", 64<<20, "or this many bytes and no fewer than the state has")
	certFile := fs.String("cert-file", "", "serve the etcd API over TLS with this certificate, read again at every handshake; needs -key-file")
	keyFile := fs.String("key-file", "", "the key of -cert-file, read again at every handshake")
	caFile := fs.String("trusted-ca-file", "", "the CAs a client's certificate must be signed by, read once at the start; a client without one is refused")
	clientCertAuth := fs.Bool("client-cert-auth", false, "refuse a client without a certificate that -trusted-ca-file, or else the system's roots, verify")
	_ = fs.Parse(args)

	var u *journals.URL
	var counted *journals.Counted
	if !*memory {
		var err error
		if u, err = journals.Parse(*where); err != nil {
			return err
		}
		counted = &journals.Counted{}
	}
	tlsConfig, err := serverTLS(log, *certFile, *keyFile, *caFile, *clientCertAuth)
	if err != nil {
		return err
	}

	var node atomic.Pointer[server.Node]
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) { metrics(w, node.Load(), counted) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if n := node.Load(); n != nil && n.Serving() {
			return
		}
		http.Error(w, "not the writer", http.StatusServiceUnavailable)
	})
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
	adminServer := &http.Server{Addr: *admin, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := adminServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.ErrorContext(ctx, "admin", "err", err)
		}
	}()
	defer adminServer.Close()

	cfg := server.Config{Log: log, QuotaBytes: *quota, CheckpointSegments: *ckptSegments, CheckpointBytes: *ckptBytes, TLS: tlsConfig}
	if !*memory {
		var opened *journals.Opened
		err := again(ctx, log, 0, func() error {
			j, err := journals.Open(ctx, u)
			if err != nil {
				return err
			}
			counted.Journal = j.Journal
			led, err := ledger.Open(ctx, ledger.Config{Journal: counted, Prefix: u.Prefix, TTL: *ttl, Renew: *renew, Log: log})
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
		raw, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("-trusted-ca-file: %w", err)
		}
		cfg.ClientCAs = x509.NewCertPool()
		if !cfg.ClientCAs.AppendCertsFromPEM(raw) {
			return nil, fmt.Errorf("-trusted-ca-file: no certificate in %s", caFile)
		}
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

// metrics writes what the process knows; srv is nil until the journal is open, and b is nil with -memory.
func metrics(w http.ResponseWriter, srv *server.Node, b *journals.Counted) {
	if srv == nil {
		fmt.Fprint(w, "kitva_writer 0\n")
	} else {
		rev, keys, live, leases := srv.Stats()
		role := 0
		if srv.Serving() {
			role = 1
		}
		fmt.Fprintf(w, "kitva_writer %d\nkitva_revision %d\nkitva_keys %d\nkitva_live_bytes %d\nkitva_leases %d\nkitva_checkpoints_total %d\n",
			role, rev, keys, live, leases, srv.Checkpoints.Load())
		if srv.Ledger != nil {
			fmt.Fprintf(w, "kitva_log_index %d\nkitva_term %d\n", srv.Ledger.Loaded(), srv.Ledger.Term())
		}
	}
	if b != nil {
		for op, n := range map[string]int64{"get": b.Gets.Load(), "create": b.Creates.Load(), "replace": b.Replaces.Load(), "list": b.Lists.Load(), "delete": b.Deletes.Load(),
			"append": b.Appends.Load(), "read": b.Reads.Load(), "trim": b.Trims.Load()} {
			fmt.Fprintf(w, "kitva_bucket_requests_total{op=%q} %d\n", op, n)
		}
		for op, counts := range b.Times() {
			var sum int64
			for i, n := range counts {
				sum += n
				le := "+Inf"
				if i < len(journals.Bounds) {
					le = strconv.FormatFloat(journals.Bounds[i], 'g', -1, 64)
				}
				fmt.Fprintf(w, "kitva_bucket_seconds_bucket{op=%q,le=%q} %d\n", op, le, sum)
			}
		}
		for k, n := range b.Failed() {
			fmt.Fprintf(w, "kitva_bucket_failed_total{op=%q,status=%q} %d\n", k[0], k[1], n)
		}
	}
	if raw, err := os.ReadFile("/proc/self/status"); err == nil {
		for line := range strings.SplitSeq(string(raw), "\n") {
			if f := strings.Fields(line); len(f) == 3 && f[0] == "VmRSS:" {
				fmt.Fprintf(w, "kitva_resident_kib %s\n", f[1])
			}
		}
	}
}
