// kitva speaks etcd's v3 API and keeps its state in an object store bucket.
//
//	kitva run   serves; with -memory it keeps nothing, which is what Leases and Events need
//	kitva fork  makes one prefix of the bucket a branch of another
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.kitva.io/kitva/internal/journals"
	"go.kitva.io/kitva/internal/journals/dynamodb"
	"go.kitva.io/kitva/internal/journals/s3"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/internal/server"
	"go.kitva.io/kitva/journal"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: kitva run|fork [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = run(log, os.Args[2:])
	case "fork":
		err = fork(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func prefixed(p string) string {
	if p != "" && !strings.HasSuffix(p, "/") {
		p += "/"
	}
	return p
}

func open(ctx context.Context, endpoint, name, table string) (journal.Journal, error) {
	bucket, err := s3.New(ctx, endpoint, name)
	if err != nil {
		return nil, err
	}
	if table == "" {
		return bucket, nil
	}
	return dynamodb.New(ctx, table, bucket)
}

func fork(args []string) error {
	fs := flag.NewFlagSet("fork", flag.ExitOnError)
	endpoint := fs.String("s3-endpoint", "", "the URL of an S3-compatible store; empty for AWS")
	name := fs.String("s3-bucket", "", "the bucket")
	table := fs.String("dynamodb-table", "", "a DynamoDB table to keep the objects in, with only those too large for it in the bucket")
	from := fs.String("from", "", "the prefix to branch from")
	to := fs.String("to", "", "the branch's prefix, which must be empty")
	_ = fs.Parse(args)
	ctx := context.Background()
	j, err := open(ctx, *endpoint, *name, *table)
	if err != nil {
		return err
	}
	root, err := ledger.Fork(ctx, j, prefixed(*from), prefixed(*to))
	if err != nil {
		return err
	}
	fmt.Printf("checkpoint %d through segment %d\n", root.Checkpoint, root.Through)
	return nil
}

func run(log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	listen := fs.String("listen", ":2379", "where the etcd API is served")
	admin := fs.String("admin", ":9090", "where /metrics, /readyz and /checkpoint are served")
	memory := fs.Bool("memory", false, "keep nothing: no bucket, no lock, and an empty state at every start")
	endpoint := fs.String("s3-endpoint", "", "the URL of an S3-compatible store; empty for AWS")
	name := fs.String("s3-bucket", "", "the bucket")
	table := fs.String("dynamodb-table", "", "a DynamoDB table to keep the objects in, with only those too large for it in the bucket")
	prefix := fs.String("s3-prefix", "", "Kitva's prefix in the bucket")
	ttl := fs.Duration("lock-ttl", 6*time.Second, "how long the lock stays valid after a renewal")
	renew := fs.Duration("lock-renew", 2*time.Second, "how often the lock is renewed")
	quota := fs.Int64("quota-bytes", 0, "refuse puts once this many bytes of keys and values live; 0 for no limit")
	ckptSegments := fs.Int("checkpoint-segments", 4096, "write a checkpoint once the log after the last one has this many segments")
	ckptBytes := fs.Int("checkpoint-bytes", 64<<20, "or this many bytes and no fewer than the state has")
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	cfg := server.Config{Log: log, QuotaBytes: *quota, CheckpointSegments: *ckptSegments, CheckpointBytes: *ckptBytes}
	counted := &journals.Counted{}
	if !*memory {
		j, err := open(ctx, *endpoint, *name, *table)
		if err != nil {
			return err
		}
		counted.Journal = j
		led, err := ledger.Open(ctx, ledger.Config{Journal: counted, Prefix: prefixed(*prefix), TTL: *ttl, Renew: *renew, Log: log})
		if err != nil {
			return err
		}
		cfg.Ledger = led
	}
	node := server.NewNode(cfg)

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) { metrics(w, node, counted) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if node.Serving() {
			return
		}
		http.Error(w, "not the writer", http.StatusServiceUnavailable)
	})
	mux.HandleFunc("POST /checkpoint", func(w http.ResponseWriter, r *http.Request) {
		if err := node.Checkpoint(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
	adminServer := &http.Server{Addr: *admin, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { log.Error("admin", "err", adminServer.ListenAndServe()) }()

	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", *listen)
	if err != nil {
		return err
	}
	return node.Serve(ctx, lis)
}

func metrics(w http.ResponseWriter, srv *server.Node, b *journals.Counted) {
	rev, keys, live, leases := srv.Stats()
	role := 0
	if srv.Serving() {
		role = 1
	}
	fmt.Fprintf(w, "kitva_writer %d\nkitva_revision %d\nkitva_keys %d\nkitva_live_bytes %d\nkitva_leases %d\nkitva_checkpoints_total %d\n",
		role, rev, keys, live, leases, srv.Checkpoints.Load())
	if srv.Ledger != nil {
		fmt.Fprintf(w, "kitva_log_index %d\nkitva_term %d\n", srv.Ledger.Loaded(), srv.Ledger.Term())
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
