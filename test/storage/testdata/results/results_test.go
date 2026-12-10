package results

import (
	"flag"
	"os"
	"strings"
	"testing"
)

func mode(name string) bool {
	return strings.Contains(","+os.Getenv("FIXTURE")+",", ","+name+",")
}

func TestMain(m *testing.M) {
	flag.Parse()
	if mode("partial") {
		_ = flag.Set("test.run", "^TestFirst$")
	}
	code := m.Run()
	if mode("exit-2") && code == 0 && flag.Lookup("test.list").Value.String() == "" {
		code = 2
	}
	os.Exit(code)
}

func TestFirst(t *testing.T) {}

func TestSkips(t *testing.T) {
	t.Run("skipped", func(t *testing.T) { t.Skip("skipped") })
	t.Run("ran", func(t *testing.T) {})
}

func TestLeaf(t *testing.T) {
	t.Run("fails", func(t *testing.T) {
		if mode("leaf") || mode("parent") {
			t.Error("the leaf fails")
		}
	})
	t.Run("ok", func(t *testing.T) {})
	if mode("parent") {
		t.Error("the parent fails")
	}
}

func TestCrash(t *testing.T) {
	if mode("crash") {
		panic("the test crashes")
	}
}

func TestLast(t *testing.T) {
	if mode("skip-top") {
		t.Skip("the whole test skips")
	}
}

func BenchmarkNever(b *testing.B) {}
