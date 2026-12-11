// Package storage runs Kubernetes' storage tests against Kitva: the etcd3, cacher, storagebackend/factory and registry/generic/registry packages of k8s.io/apiserver
// at the version of go.mod, unchanged but for the one file that starts an etcd, which testserver/test_server.go replaces.
// What a run must find at the version of go.mod is pinned here; `make storage-bump` prints the hash of upstream's test_server.go and the number of tests each package lists, where a new version moves them, and does not look at the skips.
package storage

const (
	Module      = "k8s.io/apiserver"
	SwappedFile = "pkg/storage/etcd3/testserver/test_server.go"
	// SwappedSymbol is a symbol that every test binary holds when it holds the swapped file.
	SwappedSymbol  = "k8s.io/apiserver/pkg/storage/etcd3/testserver.RunEtcd"
	UpstreamSHA256 = "91e2e0546f2cf0f646bf98199850959e86d15f4c8b26397e7d47dd90d1a507ce"
)

type Pin struct {
	Package string
	Tests   int
}

var Packages = []Pin{
	{"k8s.io/apiserver/pkg/storage/etcd3", 70},
	{"k8s.io/apiserver/pkg/storage/cacher", 135},
	{"k8s.io/apiserver/pkg/storage/storagebackend/factory", 6},
	{"k8s.io/apiserver/pkg/registry/generic/registry", 50},
}

type Test struct {
	Package, Name string
}

// Cacher's shared suite marks these cases ignoreForWatchCache and skips them under the cacher whatever the backend.
var Skips = []Test{
	{"k8s.io/apiserver/pkg/storage/cacher", "TestLists/ListFromCacheSnapshot=false/List/test_List_with_limit_at_resource_version_0"},
	{"k8s.io/apiserver/pkg/storage/cacher", "TestLists/ListFromCacheSnapshot=false/List/test_List_with_limit_at_resource_version_0_match=NotOlderThan"},
	{"k8s.io/apiserver/pkg/storage/cacher", "TestLists/ListFromCacheSnapshot=true/List/test_List_with_limit_at_resource_version_0"},
	{"k8s.io/apiserver/pkg/storage/cacher", "TestLists/ListFromCacheSnapshot=true/List/test_List_with_limit_at_resource_version_0_match=NotOlderThan"},
}
