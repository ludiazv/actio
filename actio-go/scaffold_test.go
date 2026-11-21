// The pin of the protocol contract at the level of the validator: a schema the validator cannot make
// sense of is refused at compile. A peer's malformed capability schema is found that way (D-19), so
// the refusal is pinned here rather than assumed.
package actio

import (
	"encoding/json"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// TestBadSchemaFailsAtCompile: a schema whose type is not a JSON Schema type must fail the compile,
// so an unknown type cannot silently accept everything.
func TestBadSchemaFailsAtCompile(t *testing.T) {
	compiler := jsonschema.NewCompiler()
	var doc any
	if err := json.Unmarshal([]byte(`{"type":"objekt"}`), &doc); err != nil {
		t.Fatalf("building the control schema: %v", err)
	}
	if err := compiler.AddResource("control.schema.json", doc); err != nil {
		return // refused when added: refused early, which is what we need
	}
	if _, err := compiler.Compile("control.schema.json"); err == nil {
		t.Errorf("a schema whose type is \"objekt\" compiled: an unknown type would silently accept everything")
	}
}
