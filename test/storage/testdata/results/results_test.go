package results

import (
	"os"
	"testing"
)

func mode(name string) bool {
	return os.Getenv("FIXTURE") == name
}

func TestFirst(t *testing.T) {}

func TestSkips(t *testing.T) {
	t.Run("skipped", func(t *testing.T) { t.Skip("skipped") })
}

func TestFails(t *testing.T) {
	if mode("fail") {
		t.Error("the test fails")
	}
}

func BenchmarkNever(b *testing.B) {}
