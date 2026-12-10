// tool talks to an etcd endpoint from the host, past the API server, over TLS with the lab's certificates in ../pki
// of the directory it is in.
//
//	tool rev <endpoint>                                  the endpoint's revision
//	tool get <endpoint> <key>                            the stored value, raw
//	tool fill <endpoint> <n> <bytes> <workers> <prefix> [keys]
//	    n puts of that size from that many writers, over n keys or over [keys] keys written again and again;
//	    prints the time, the rate and the latency of a put
package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func clientTLS() *tls.Config {
	exe, err := os.Executable()
	must(err)
	pki := filepath.Join(filepath.Dir(exe), "..", "pki")
	pair, err := tls.LoadX509KeyPair(filepath.Join(pki, "etcd-client.crt"), filepath.Join(pki, "etcd-client.key"))
	must(err)
	ca, err := os.ReadFile(filepath.Join(pki, "ca.crt"))
	must(err)
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca)
	return &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: roots}
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: tool rev|get|fill <endpoint> ...")
		os.Exit(2)
	}
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{"https://" + os.Args[2]}, DialTimeout: 3 * time.Second, TLS: clientTLS()})
	must(err)
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	switch os.Args[1] {
	case "rev":
		short, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		got, err := cli.Get(short, "/tool/none")
		must(err)
		fmt.Println(got.Header.Revision)
	case "get":
		short, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		got, err := cli.Get(short, os.Args[3])
		must(err)
		if len(got.Kvs) == 1 {
			os.Stdout.Write(got.Kvs[0].Value)
		}
	case "fill":
		n, _ := strconv.Atoi(os.Args[3])
		size, _ := strconv.Atoi(os.Args[4])
		workers, _ := strconv.Atoi(os.Args[5])
		prefix := os.Args[6]
		keys := n
		if len(os.Args) > 7 {
			keys, _ = strconv.Atoi(os.Args[7])
		}
		value := make([]byte, size)
		_, _ = rand.Read(value)
		took := make([]time.Duration, n)
		jobs := make(chan int, n)
		for i := range n {
			jobs <- i
		}
		close(jobs)
		var wg sync.WaitGroup
		start := time.Now()
		for range workers {
			wg.Go(func() {
				for i := range jobs {
					t := time.Now()
					_, err := cli.Put(ctx, fmt.Sprintf("%s/%08d", prefix, i%keys), string(value))
					must(err)
					took[i] = time.Since(t)
				}
			})
		}
		wg.Wait()
		total := time.Since(start)
		slices.Sort(took)
		fmt.Printf("{\"n\": %d, \"seconds\": %.3f, \"per_second\": %.0f, \"p50_ms\": %.2f, \"p99_ms\": %.2f, \"max_ms\": %.2f}\n", n, total.Seconds(),
			float64(n)/total.Seconds(), float64(took[n/2].Microseconds())/1000, float64(took[n*99/100].Microseconds())/1000, float64(took[n-1].Microseconds())/1000)
	}
}
