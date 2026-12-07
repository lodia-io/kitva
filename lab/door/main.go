// door holds the tenant's one name. It listens on :6443 and passes each connection, unread, to the API server
// named in /ctl/backend, which it reads again for every connection; while that one does not answer it holds the
// connection and keeps trying, for 30 s. It has no key: TLS is the client's with the API server.
// An experiment, not part of Kitva.
package main

import (
	"io"
	"log"
	"net"
	"os"
	"strings"
	"time"
)

func backend() string {
	raw, err := os.ReadFile("/ctl/backend")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

func serve(client net.Conn) {
	defer client.Close()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if to := backend(); to != "" {
			if up, err := net.DialTimeout("tcp", to, time.Second); err == nil {
				defer up.Close()
				go func() { _, _ = io.Copy(up, client); _ = up.(*net.TCPConn).CloseWrite() }()
				_, _ = io.Copy(client, up)
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func main() {
	ln, err := net.Listen("tcp", ":6443")
	if err != nil {
		log.Fatal(err)
	}
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go serve(conn)
	}
}
