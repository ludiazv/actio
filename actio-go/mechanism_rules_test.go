package actio

// Mechanism rules: the numbers of an exchange reach the handler byte-exact (D-19), a peer
// capability schema with an external $ref is refused at compile without any read (D-19), and an
// answer that was not written leaves the exchange unsettled with one log line naming the rid (D-22).

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// tMechanismBound is the named bound for the waits in this file: 5 s, a settle the rules meet in
// milliseconds.
const tMechanismBound = 5 * time.Second

// D-22: the receiver's own inbox is lost while a request is being handled, so the answer cannot
// be written. The exchange is left unsettled: one log line names the rid, and no inreq line is
// written, because the protocol has no `dropped` for a request. The log line is a diarium line,
// as the agent's logf writes it (no stream event). The loss is reported, not fatal, at this
// level: the failWatch hook is the harness's stream half only.
func TestRecvAnswerNotWrittenLeftUnsettled(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	release := make(chan struct{})
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		<-release // the handler outlives the inbox: the answer write is what fails
		return "done", nil
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)

	deadline := time.Now().Add(tMechanismBound)
	for tt.calls() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if tt.calls() < 1 {
		t.Fatalf("the handler never started within %s", tMechanismBound)
	}
	if err := os.RemoveAll(tt.st.folders.inbox); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := tt.r.stop(true, 0); err != nil {
		t.Fatalf("stop after the loss: %v", err)
	}
	// The diarium's log line names the unsettled request. The stop runs the archive before it
	// returns, so the line is there by now: no wait.
	found := false
	for _, l := range tt.logLines(t) {
		var msg string
		if json.Unmarshal(l.EventData, &msg) != nil {
			continue
		}
		if strings.HasPrefix(msg, "the answer for "+string(rid)+" was not written") {
			found = true
		}
	}
	if !found {
		t.Fatal("no diarium log line naming the unsettled request: the answer that was not written must be said, with the rid")
	}
	// Left unsettled: no inreq line was written for the rid.
	if tt.inreqHasRID(t, rid) {
		t.Fatal("an inreq line was written for the unsettled exchange: the protocol has no dropped for a request")
	}
}

// Numbers (D-19): a request whose parameters carry a 20-digit integer and a fractional number arrives at
// the handler's json.RawMessage with exactly those bytes: the parameters are stored as exchanged,
// and no decode re-codes a number to a float64.
func TestHandlerSeesBigNumbersByteExact(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	// The failure path stops the agent too: this cleanup is registered when the receiver is
	// created, so a t.Fatalf in the select's bound below runs it as well. It stops with force and
	// no grace — nothing this test's failure leaves behind is work worth draining — and the
	// harness's own cleanup (a stop with a 2 s grace and the 5 s done wait) stays as the backstop.
	// The forum and the watcher are the harness's handles: newRecvTest closes tt.watch in its own
	// cleanup, and this test holds no other handle into either.
	t.Cleanup(func() { _ = tt.r.stop(true, 0) })
	got := make(chan json.RawMessage, 1)
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		got <- append(json.RawMessage(nil), params...)
		return "ok", nil
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{"big":12345678901234567890,"frac":0.1}`), 0)

	select {
	case p := <-got:
		if !bytes.Contains(p, []byte(`12345678901234567890`)) {
			t.Fatalf("the handler's parameters lost the 20-digit integer: %s", p)
		}
		if !bytes.Contains(p, []byte(`0.1`)) {
			t.Fatalf("the handler's parameters lost 0.1: %s", p)
		}
	case <-time.After(tMechanismBound):
		t.Fatalf("the handler never ran within %s", tMechanismBound)
	}
	if err := tt.r.stop(true, 0); err != nil {
		t.Fatalf("stop: %v", err)
	}
}

// Numbers (D-19): a peer's status.json with a count too large for a float64 to carry exactly (2^53+1)
// passes validation, and the decoded count is the file's value, not a re-coded float.
func TestPeerStatusWithBigCountPassesValidation(t *testing.T) {
	root := t.TempDir()
	bigStatus := `{"id":"peer","status":"idle","datetime":"2026-10-24T09:00:00Z","capability_status":[{"name":"echo","running":9007199254740993,"queue":1}]}`
	writeAgent(t, root, "peer", peerSpecJSON, bigStatus)
	result, err := Scan(root)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(result.Ignored) != 0 {
		t.Fatalf("the peer with the big count was ignored: %+v", result.Ignored)
	}
	if len(result.Agents) != 1 {
		t.Fatalf("the peer with the big count was not discovered: %+v", result.Agents)
	}
	st, err := validateStatus([]byte(bigStatus))
	if err != nil {
		t.Fatalf("a peer status with a large count must pass validation: %v", err)
	}
	if st.CapabilityStatus[0].Running != 9007199254740993 {
		t.Fatalf("the decoded count is %d, want 9007199254740993: a float64 re-code lost the digits", st.CapabilityStatus[0].Running)
	}
}

// Numbers (D-19): a number in free content (the spec's `info`, a map[string]any) must keep the exact digits
// of the file: the decode carries it as a json.Number, not a float64. This is the leg a decode
// that drops UseNumber turns red on: without it, the number lands as a float64 and the digits
// beyond 2^53 are gone.
func TestBigNumberInFreeContentKeepsExactDigits(t *testing.T) {
	raw := []byte(`{"id":"peer","actio_version":"1.0","datetime":"2026-10-24T09:00:00Z","description":"A Peer","accepts_commands_from":[],"capabilities":[],"info":{"count":12345678901234567890},"security_support":[],"security_posture":"trusted"}`)
	spec, err := validateSpec(raw)
	if err != nil {
		t.Fatalf("a spec with a big number in info must pass validation: %v", err)
	}
	n, ok := spec.Info["count"].(json.Number)
	if !ok {
		t.Fatalf("info.count decoded as %T, want json.Number: the exact digits must survive the decode", spec.Info["count"])
	}
	if n.String() != "12345678901234567890" {
		t.Fatalf("info.count = %s, want the file's exact digits", n)
	}
}

// External $ref (D-19): a peer spec.json whose capability schema carries an external $ref is schema-valid (the
// spec does not compile the sub-schemas), and the compile of the capability refuses the
// reference: no file, no network. The loader's refusal reason is in the error, and the no-read
// half is proven by a sentinel: a file at a temp path that holds a valid schema document, which
// the loader would have to open for the compile to succeed against it.
func TestPeerSchemaExternalRefRefusedWithoutRead(t *testing.T) {
	writePeer := func(t *testing.T, root, name, ref string) Capability {
		t.Helper()
		dir := filepath.Join(root, name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		spec := `{"id":"` + name + `","actio_version":"1.0","datetime":"2026-10-24T09:00:00Z","description":"A Peer","accepts_commands_from":[],"capabilities":[{"name":"echo","description":"echo","parameters":{"$ref":"` + ref + `"},"actio":{"result":{"type":"object"}}}],"security_support":[],"security_posture":"trusted"}`
		if err := os.WriteFile(filepath.Join(dir, "spec.json"), []byte(spec), 0o644); err != nil {
			t.Fatal(err)
		}
		status := `{"id":"` + name + `","status":"idle","datetime":"2026-10-24T09:00:00Z","capability_status":[]}`
		if err := os.WriteFile(filepath.Join(dir, "status.json"), []byte(status), 0o644); err != nil {
			t.Fatal(err)
		}
		result, err := Scan(root)
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if len(result.Agents) != 1 {
			t.Fatalf("the peer with the external $ref was not discovered (the spec itself is valid): %+v / %+v", result.Agents, result.Ignored)
		}
		return result.Agents[0].Spec.Capabilities[0]
	}

	t.Run("file_uri", func(t *testing.T) {
		cap := writePeer(t, t.TempDir(), "peer", "file:///etc/hostname")
		_, err := compileCapability(&cap)
		if err == nil {
			t.Fatal("a capability schema with an external file $ref compiled: the loader must refuse it")
		}
		if !strings.Contains(err.Error(), `the reference "file:///etc/hostname" is refused`) {
			t.Fatalf("the refusal does not name the loader's reason: %v", err)
		}
	})

	t.Run("https_uri", func(t *testing.T) {
		cap := writePeer(t, t.TempDir(), "peer", "https://example.invalid/x.json")
		_, err := compileCapability(&cap)
		if err == nil {
			t.Fatal("a capability schema with an external https $ref compiled: the loader must refuse it")
		}
		if !strings.Contains(err.Error(), `the reference "https://example.invalid/x.json" is refused`) {
			t.Fatalf("the refusal does not name the loader's reason: %v", err)
		}
	})

	t.Run("sentinel_not_read", func(t *testing.T) {
		// The sentinel holds a valid schema document: had the loader read it, the compile would
		// have succeeded against it. The refusal is positive proof the read never happened.
		sentinel := filepath.Join(t.TempDir(), "sentinel.json")
		if err := os.WriteFile(sentinel, []byte(`{"type":"object","properties":{"in":{"type":"string"}}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		cap := writePeer(t, t.TempDir(), "peer", "file://"+sentinel)
		_, err := compileCapability(&cap)
		if err == nil {
			t.Fatal("the compile succeeded: the loader read the sentinel file")
		}
		if !strings.Contains(err.Error(), `is refused`) {
			t.Fatalf("the refusal does not name the loader's reason: %v", err)
		}
	})
}
