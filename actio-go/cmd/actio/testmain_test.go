// TestMain: the temp-dir guard of the CLI tests, the same check the root package runs: every test
// folder is a `t.TempDir()` (the framework removes it), and a folder that appears during the run
// without the framework's shape was made by hand and left behind. A leftover is reported and fails
// the package.
package main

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
