// The pin: the schemas embedded in this module must be byte-identical to ../doc/schemas, the source
// they are copied from (see ../actio-common/internals.md). The copy is committed, not generated, so
// this test is what keeps it honest; if the protocol changes, the copy changes with it in the same commit.
package actio

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"actio-go/internal/schema"
)

// The source of the copy, relative to this module, in the same repository.
const upstreamSchemas = "../doc/schemas"

func TestEmbeddedSchemasAreTheProtocolSchemas(t *testing.T) {
	upstream := readTree(t, upstreamSchemas)
	if len(upstream) != 11 {
		t.Fatalf("%s holds %d files, want 11", upstreamSchemas, len(upstream))
	}

	embedded, err := schema.Files.ReadDir(".")
	if err != nil {
		t.Fatalf("reading the embedded schemas: %v", err)
	}
	if len(embedded) != len(upstream) {
		t.Fatalf("%d embedded schemas, want %d", len(embedded), len(upstream))
	}

	for name, want := range upstream {
		got, err := schema.Files.ReadFile(name)
		if err != nil {
			t.Errorf("embedded %s: %v", name, err)
			continue
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s differs from %s/%s: the copy must be byte-identical (%d bytes here, %d there)",
				name, upstreamSchemas, name, len(got), len(want))
		}
	}
	for _, entry := range embedded {
		if _, ok := upstream[entry.Name()]; !ok {
			t.Errorf("embedded %s has no counterpart in %s", entry.Name(), upstreamSchemas)
		}
	}
}

// readTree maps every file path under root (relative to root) to its bytes.
func readTree(t *testing.T, root string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(rel)] = data
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", root, err)
	}
	return files
}
