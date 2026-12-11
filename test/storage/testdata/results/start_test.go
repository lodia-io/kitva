//go:build start

package results

import (
	"testing"

	"go.etcd.io/etcd/server/v3/embed"
)

func TestStart(t *testing.T) {
	if mode("never") {
		_, _ = embed.StartEtcd(embed.NewConfig())
	}
}
