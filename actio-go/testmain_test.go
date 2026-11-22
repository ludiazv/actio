// TestMain: the temp-dir guard. The run gets a private temp dir (TMPDIR/TMP/TEMP point at it
// before the tests start), so `t.TempDir()`, `os.MkdirTemp` and any child process all work inside
// it, and no other process's folders are in view to misattribute. After the tests, any entry left
// in the private dir is a leak: it is named and the package fails. The tests make their folders
// with `t.TempDir()` only ("Testing rules" in internals.md); a folder made by hand and left behind
// is exactly what this names.
package actio

import (
	"fmt"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "actio-go-test-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "testmain: the private temp dir: %v\n", err)
		os.Exit(1)
	}
	prevTMPDIR, prevTMP, prevTEMP := os.Getenv("TMPDIR"), os.Getenv("TMP"), os.Getenv("TEMP")
	_ = os.Setenv("TMPDIR", dir)
	_ = os.Setenv("TMP", dir)  // Windows
	_ = os.Setenv("TEMP", dir) // Windows
	code := m.Run()
	_ = os.Setenv("TMPDIR", prevTMPDIR)
	_ = os.Setenv("TMP", prevTMP)
	_ = os.Setenv("TEMP", prevTEMP)
	left, _ := os.ReadDir(dir)
	var names []string
	for _, e := range left {
		names = append(names, e.Name())
	}
	_ = os.RemoveAll(dir)
	if len(names) > 0 {
		fmt.Fprintf(os.Stderr, "a test left folders in the temp dir: %v\n", names)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}
