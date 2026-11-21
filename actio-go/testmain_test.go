// TestMain: the temp-dir guard. Every test folder is a `t.TempDir()` (the framework removes it), so
// a folder that appears in the temp dir during the run and does not match the framework's own shape
// was made by hand and left behind. `go test` runs the packages in parallel processes sharing the
// temp dir: their `Test*` folders are the shape, so they are exempt, and a hand-made folder of
// theirs would be misattributed — which is why the tests make folders with `t.TempDir()` only
// ("Testing rules" in internals.md). A leftover is reported and fails the package.
package actio

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	before, _ := os.ReadDir(os.TempDir())
	seen := make(map[string]struct{}, len(before))
	for _, e := range before {
		seen[e.Name()] = struct{}{}
	}
	code := m.Run()
	after, _ := os.ReadDir(os.TempDir())
	var left []string
	for _, e := range after {
		name := e.Name()
		if _, ok := seen[name]; ok {
			continue // it was there before the run
		}
		if strings.HasPrefix(name, "Test") || strings.HasPrefix(name, ".") {
			continue // the framework's own t.TempDir folders, and dot files
		}
		left = append(left, name)
	}
	if len(left) > 0 {
		fmt.Fprintf(os.Stderr, "a test left folders in the temp dir: %v\n", left)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}
