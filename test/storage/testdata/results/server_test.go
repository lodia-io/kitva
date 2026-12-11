//go:build server

package results

import (
	"testing"

	"go.etcd.io/etcd/server/v3/config"
	"go.etcd.io/etcd/server/v3/etcdserver"
)

func TestServer(t *testing.T) {
	if mode("never") {
		_, _ = etcdserver.NewServer(config.ServerConfig{})
	}
}
