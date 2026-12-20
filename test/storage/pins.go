// Package storage runs Kubernetes' storage tests against Kitva: the etcd3, cacher, cacher/delegator, storagebackend/factory and registry/generic/registry packages of k8s.io/apiserver
// at the version of go.mod, unchanged but for the one file that starts an etcd, which testserver/test_server.go replaces.
// What a run must find at the version of go.mod is pinned here; `make storage-bump` prints the hash of upstream's test_server.go and the number of tests each package lists, where a new version moves them, and does not look at the skips.
package storage

const (
	Module      = "k8s.io/apiserver"
	SwappedFile = "pkg/storage/etcd3/testserver/test_server.go"
	// SwappedSymbol is a symbol that every test binary holds when it holds the swapped file.
	SwappedSymbol  = "k8s.io/apiserver/pkg/storage/etcd3/testserver.RunEtcd"
	UpstreamSHA256 = "3fc542ace10555d89b43458412e0f865f690c9fa190b9034d986919eb00263eb"
)

type Pin struct {
	Package string
	Tests   int
}

var Packages = []Pin{
	{"k8s.io/apiserver/pkg/storage/etcd3", 78},
	{"k8s.io/apiserver/pkg/storage/cacher", 112},
	{"k8s.io/apiserver/pkg/storage/cacher/delegator", 25},
	{"k8s.io/apiserver/pkg/storage/storagebackend/factory", 10},
	{"k8s.io/apiserver/pkg/registry/generic/registry", 62},
}

type Test struct {
	Package, Name string
}

// The shared suites skip these cases whatever the backend: the lists are marked ignoreForWatchCache, for the cacher, and the watches have no expectation of a store without it.
var Skips = []Test{
	{"k8s.io/apiserver/pkg/storage/etcd3", "TestWatch/WatchResync/compact=0/allowWatchBookmarks=false,_sendInitialEvents=true,_RV=beforeResync"},
	{"k8s.io/apiserver/pkg/storage/etcd3", "TestWatch/WatchResync/compact=0/allowWatchBookmarks=true,_sendInitialEvents=true,_RV=beforeResync"},
	{"k8s.io/apiserver/pkg/storage/etcd3", "TestWatch/WatchResync/compact=0/indexed_field_selector,_allowWatchBookmarks=true,_sendInitialEvents=true,_RV=beforeResync"},
	{"k8s.io/apiserver/pkg/storage/cacher/delegator", "TestLists/ListFromCacheSnapshot=false/List/test_List_with_limit_at_resource_version_0"},
	{"k8s.io/apiserver/pkg/storage/cacher/delegator", "TestLists/ListFromCacheSnapshot=false/List/test_List_with_limit_at_resource_version_0_match=NotOlderThan"},
	{"k8s.io/apiserver/pkg/storage/cacher/delegator", "TestLists/ListFromCacheSnapshot=true/List/test_List_with_limit_at_resource_version_0"},
	{"k8s.io/apiserver/pkg/storage/cacher/delegator", "TestLists/ListFromCacheSnapshot=true/List/test_List_with_limit_at_resource_version_0_match=NotOlderThan"},
}
