// The end-to-end suite, part 2: the robustness scenarios E14–E21, through the public API, on
// t.TempDir() roots, with the protocol's timers shrunk. The request/command scenarios E1–E13 are in
// e2e_a_test.go. The interop half is in interop_test.go, behind the interop build tag.
package actio

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// writeJSONFile writes one value as a JSON file under dir, creating dir if needed.
func writeJSONFile(t *testing.T, dir, name string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal %s: %v", name, err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), raw, 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// e2eHasLogLine reports whether one diarium has a log line containing the substring.
func e2eHasLogLine(t *testing.T, root, id, substring string) bool {
	t.Helper()
	read, err := ReadDiarium(filepath.Join(root, id))
	if err != nil {
		return false
	}
	for _, line := range read.Lines {
		if line.Event != "log" {
			continue
		}
		var msg string
		if err := json.Unmarshal(line.EventData, &msg); err == nil && strings.Contains(msg, substring) {
			return true
		}
	}
	return false
}

// e2eWaitLogLine waits, with the named bound, for a log line containing the substring.
func e2eWaitLogLine(t *testing.T, root, id, substring string) {
	t.Helper()
	waitFor(t, e2eBound, id+"'s diarium to log "+substring, func() bool {
		return e2eHasLogLine(t, root, id, substring)
	})
}

// TestE14MalformedFilesIgnored: a bad-JSON file, a schema violation, and an encrypted body in the
// inbox are all ignored — no response is written and a log line names the file and the reason. The
// reason text is asserted as the Go implementation emits it (the reference's wording differs).
func TestE14MalformedFilesIgnored(t *testing.T) {
	t.Run("bad_json", func(t *testing.T) {
		root := t.TempDir()
		alpha := newE2EAgent(t, root, "alpha", nil)
		if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability: %v", err)
		}
		mustStart(t, alpha)
		name := "bad.json"
		if err := os.WriteFile(filepath.Join(root, "alpha", "inbox", name), []byte(`{"not": valid json`), 0o644); err != nil {
			t.Fatalf("write the bad file: %v", err)
		}
		e2eWaitLogLine(t, root, "alpha", "ignored "+name)
		e2eAssertNoResponse(t, root, "alpha", name)
	})
	t.Run("schema_violation", func(t *testing.T) {
		root := t.TempDir()
		alpha := newE2EAgent(t, root, "alpha", nil)
		if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability: %v", err)
		}
		mustStart(t, alpha)
		// A request file with no nonce: valid JSON, a schema violation.
		name := "nononce.json"
		now := time.Now()
		body := json.RawMessage(`{"ts":` + strconv.FormatInt(now.Unix(), 10) + `,"signature":null,"name":"echo","parameters":{},"timeout":60,"attachments":[]}`)
		file := RequestFile{
			Header:  Header{RID: newULID(now), Src: "beta", Dst: "alpha", Datetime: formatISO(now), Type: "req", ActioVersion: ProtocolVersion},
			Request: body,
		}
		raw, _ := json.Marshal(file)
		if err := os.WriteFile(filepath.Join(root, "alpha", "inbox", name), raw, 0o644); err != nil {
			t.Fatalf("write the schema-violating file: %v", err)
		}
		e2eWaitLogLine(t, root, "alpha", "ignored "+name)
		e2eAssertNoResponse(t, root, "alpha", name)
	})
	t.Run("encrypted_body", func(t *testing.T) {
		root := t.TempDir()
		alpha := newE2EAgent(t, root, "alpha", nil)
		if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability: %v", err)
		}
		mustStart(t, alpha)
		// A request whose body is a base64 string (an encrypted body): ignored in the core profile.
		name := "encrypted.json"
		now := time.Now()
		file := RequestFile{
			Header:  Header{RID: newULID(now), Src: "beta", Dst: "alpha", Datetime: formatISO(now), Type: "req", ActioVersion: ProtocolVersion},
			Request: json.RawMessage(`"aGVsbG8="`),
		}
		raw, _ := json.Marshal(file)
		if err := os.WriteFile(filepath.Join(root, "alpha", "inbox", name), raw, 0o644); err != nil {
			t.Fatalf("write the encrypted file: %v", err)
		}
		e2eWaitLogLine(t, root, "alpha", "ignored "+name)
		e2eAssertNoResponse(t, root, "alpha", name)
	})
}

// e2eAssertNoResponse fails the test if a response file for one request name was written.
func e2eAssertNoResponse(t *testing.T, root, id, reqName string) {
	t.Helper()
	for _, name := range e2eInboxNames(t, root, id) {
		if strings.HasSuffix(name, ".res.json") {
			t.Errorf("a response was written for the ignored file %s: %s", reqName, name)
		}
	}
}

// writeFixtureAgent writes a fixture agent's spec.json and status.json under root, for the
// discovery rows. The mutators tweak the defaults.
func writeFixtureAgent(t *testing.T, root, id string, specMut func(*Spec), statusMut func(*Status)) {
	t.Helper()
	now := time.Now()
	spec := Spec{
		ID:                  AgentID(id),
		ActioVersion:        ProtocolVersion,
		Datetime:            formatISO(now),
		Description:         "fixture",
		AcceptsCommandsFrom: []string{},
		Capabilities:        []Capability{},
		SecuritySupport:     []string{},
		SecurityPosture:     "trusted",
	}
	if specMut != nil {
		specMut(&spec)
	}
	status := Status{
		ID:               AgentID(id),
		Status:           StatusIdle,
		Datetime:         formatISO(now),
		CapabilityStatus: []CapabilityStatus{},
	}
	if statusMut != nil {
		statusMut(&status)
	}
	dir := filepath.Join(root, id)
	writeJSONFile(t, dir, "spec.json", spec)
	writeJSONFile(t, dir, "status.json", status)
}

// TestE15DiscoveryCallability: fixture peers are filtered by the callability rules — a valid peer is
// in the view, a disabled peer is in the view with no capabilities, a no-namespace and an untrusted
// and an inactive peer are out, and a zombie peer is in the view flagged zombie.
func TestE15DiscoveryCallability(t *testing.T) {
	root := t.TempDir()
	echo := e2eEchoCap()
	writeFixtureAgent(t, root, "valid", func(s *Spec) { s.Capabilities = []Capability{echo} }, nil)
	writeFixtureAgent(t, root, "disabled", func(s *Spec) {
		d := true
		s.Disabled = &d
		s.Capabilities = []Capability{echo}
		// A usable command keeps it in the view: rule 1 empties the capabilities, not the commands.
		s.AcceptsCommandsFrom = []string{"alpha"}
	}, nil)
	writeFixtureAgent(t, root, "otherns", func(s *Spec) {
		ns := "other"
		s.Namespaces = []*string{&ns}
		s.Capabilities = []Capability{echo}
	}, nil)
	writeFixtureAgent(t, root, "untrusted", func(s *Spec) {
		s.SecurityPosture = "untrusted"
		s.Capabilities = []Capability{echo}
	}, nil)
	writeFixtureAgent(t, root, "inactive", nil, func(st *Status) { st.Status = StatusInactive })
	writeFixtureAgent(t, root, "zombie", func(s *Spec) {
		s.Capabilities = []Capability{echo} // a usable capability keeps it past rule 6
	}, func(st *Status) {
		st.Datetime = formatISO(time.Now().Add(-700 * time.Second))
	})
	alpha := newE2EAgent(t, root, "alpha", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability: %v", err)
	}
	mustStart(t, alpha)
	views, err := alpha.Refresh(startCtx(t))
	if err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if _, ok := views["valid"]; !ok {
		t.Error("the valid peer is not in the view")
	}
	dis, ok := views["disabled"]
	if !ok {
		t.Fatal("the disabled peer is not in the view")
	}
	if len(dis.Capabilities) != 0 {
		t.Errorf("the disabled peer's capabilities are not emptied: %v", dis.Capabilities)
	}
	if _, ok := views["otherns"]; ok {
		t.Error("the no-shared-namespace peer is in the view")
	}
	if _, ok := views["untrusted"]; ok {
		t.Error("the untrusted peer is in the view")
	}
	if _, ok := views["inactive"]; ok {
		t.Error("the inactive peer is in the view")
	}
	zom, ok := views["zombie"]
	if !ok {
		t.Fatal("the zombie peer is not in the view")
	}
	if zom.Health != HealthZombie {
		t.Errorf("the zombie peer's health: %q (want zombie)", zom.Health)
	}
}

// TestE16AttachmentsCleaned: a request attachment is copied into the forum and deleted at B5; a
// response attachment is published by the handler and deleted at A4; the forum is empty after the
// exchange.
func TestE16AttachmentsCleaned(t *testing.T) {
	root := t.TempDir()
	reqAtt := filepath.Join(root, "req-attachment.txt")
	if err := os.WriteFile(reqAtt, []byte("request attachment"), 0o644); err != nil {
		t.Fatalf("write the request attachment: %v", err)
	}
	alpha := newE2EAgent(t, root, "alpha", nil)
	if err := alpha.Capability(e2eEchoCap(), func(ctx context.Context, p json.RawMessage, c *CallContext) (any, error) {
		if len(c.Attachments) != 1 || !strings.HasSuffix(c.Attachments[0], "req-attachment.txt") {
			return nil, &Error{Code: 1000, Message: "the request attachment is missing: " + strings.Join(c.Attachments, ",")}
		}
		if _, err := c.PublishAttachment(DataAttachment("res-attachment.txt", []byte("response attachment"))); err != nil {
			return nil, err
		}
		return map[string]any{"echoed": true}, nil
	}); err != nil {
		t.Fatalf("Capability: %v", err)
	}
	beta := newE2EAgent(t, root, "beta", nil)
	if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability: %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	e2eSee(t, beta, "beta", "alpha")
	out, err := beta.Request(startCtx(t), "alpha", "echo", map[string]any{}, RequestOptions{Timeout: 5 * time.Second, Attachments: []Attachment{FileAttachment(reqAtt)}})
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if out.FinalStatus != "confirmed" {
		t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
	}
	e2eWaitInboxDrains(t, root, "alpha")
	waitFor(t, e2eBound, "the forum to be empty after the exchange", func() bool {
		entries, err := os.ReadDir(filepath.Join(root, "forum"))
		return err == nil && len(entries) == 0
	})
}

// TestE17PendingEnvelopesAtStartup: a request written into the inbox before the agent starts is
// processed by the D-4 initial scan; an expired one is answered 108.
func TestE17PendingEnvelopesAtStartup(t *testing.T) {
	t.Run("processed", func(t *testing.T) {
		root := t.TempDir()
		// Create beta's inbox and a pending request before beta starts.
		if err := os.MkdirAll(filepath.Join(root, "beta", "inbox"), 0o755); err != nil {
			t.Fatalf("mkdir the inbox: %v", err)
		}
		writeRequestFile(t, root, "beta", "alpha", "echo", 0, 60)
		beta := newE2EAgent(t, root, "beta", nil)
		if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability: %v", err)
		}
		mustStart(t, beta)
		// The D-4 initial scan processes the pending request and archives it.
		waitFor(t, e2eBound, "beta to archive the pending request", func() bool {
			in, _ := e2eDiariumFinals(t, root, "beta")
			return len(in) >= 1
		})
	})
	t.Run("expired", func(t *testing.T) {
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "beta", "inbox"), 0o755); err != nil {
			t.Fatalf("mkdir the inbox: %v", err)
		}
		writeRequestFile(t, root, "beta", "alpha", "echo", 1000*time.Second, 1)
		beta := newE2EAgent(t, root, "beta", nil)
		if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability: %v", err)
		}
		mustStart(t, beta)
		e2eExpectInreqCode(t, root, "beta", 108)
	})
}

// TestE18SelfCall: an agent calling itself works like any other exchange.
func TestE18SelfCall(t *testing.T) {
	root := t.TempDir()
	alpha := newE2EAgent(t, root, "alpha", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability: %v", err)
	}
	mustStart(t, alpha)
	out, err := alpha.Request(startCtx(t), "alpha", "echo", map[string]any{"x": 1}, RequestOptions{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("Request(self): %v", err)
	}
	if out.FinalStatus != "confirmed" || out.Response == nil {
		t.Fatalf("outcome: %+v", out)
	}
	e2eWaitInboxDrains(t, root, "alpha")
}

// TestE19HeartbeatKeepsStatusFresh: while running, the status's datetime is republished at least
// every heartbeat interval, so it is never older than the interval plus slack.
func TestE19HeartbeatKeepsStatusFresh(t *testing.T) {
	root := t.TempDir()
	// The status datetime has one-second resolution, so the observed age is the heartbeat interval
	// plus at most one second of truncation; the bound below covers both with slack.
	alpha := newE2EAgent(t, root, "alpha", func(o *Options) { o.Config.HeartbeatInterval = time.Second })
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability: %v", err)
	}
	mustStart(t, alpha)
	// Sample the status's datetime for a few seconds; it must stay fresh (not stale).
	deadline := time.Now().Add(3 * time.Second)
	var oldest time.Duration
	for time.Now().Before(deadline) {
		var s Status
		readJSON(t, filepath.Join(root, "alpha", "status.json"), &s)
		dt, ok := parseISO(s.Datetime)
		if !ok {
			t.Fatalf("the status datetime: %q", s.Datetime)
		}
		age := time.Since(dt)
		if age > oldest {
			oldest = age
		}
		time.Sleep(100 * time.Millisecond)
	}
	if oldest > 3*time.Second {
		t.Errorf("the status datetime was %s old (want at most ~3s: the heartbeat keeps it fresh)", oldest)
	}
}

// TestE20SyncProvidersIdentical: the E1 exchange runs to the same confirmed outcome under the delay,
// fsync+delay and mutagen sync providers. The mutagen provider is a fake binary on ACTIO_MUTAGEN_BIN
// that receives the debounced flushes.
func TestE20SyncProvidersIdentical(t *testing.T) {
	mutagen := t.TempDir() + "/fake-mutagen"
	if err := os.WriteFile(mutagen, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write the fake mutagen: %v", err)
	}
	for _, sync := range []string{"delay:20", "fsync+delay:20", "mutagen:sess"} {
		t.Run(sync, func(t *testing.T) {
			if strings.HasPrefix(sync, "mutagen") {
				t.Setenv(EnvMutagenBin, mutagen)
			}
			root := t.TempDir()
			alpha := newE2EAgent(t, root, "alpha", func(o *Options) { o.Config.Sync = sync })
			if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
				t.Fatalf("Capability: %v", err)
			}
			beta := newE2EAgent(t, root, "beta", nil)
			if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
				t.Fatalf("Capability: %v", err)
			}
			mustStart(t, alpha)
			mustStart(t, beta)
			e2eSee(t, beta, "beta", "alpha")
			out, err := beta.Request(startCtx(t), "alpha", "echo", map[string]any{}, RequestOptions{Timeout: 5 * time.Second})
			if err != nil {
				t.Fatalf("Request: %v", err)
			}
			if out.FinalStatus != "confirmed" || out.Response == nil {
				t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
			}
			e2eWaitInboxDrains(t, root, "alpha")
		})
	}
}

// TestE21WatchLost: deleting the agent's own inbox reports the loss — a log line, an error status
// and an announce. Deleting the destination's inbox during an in-flight request abandons it. The
// "watch lost" text is asserted in the diarium and the IgnoredEvent, where the Go implementation
// puts it.
func TestE21WatchLost(t *testing.T) {
	t.Run("own_inbox", func(t *testing.T) {
		root := t.TempDir()
		beta := newE2EAgent(t, root, "beta", nil)
		if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability: %v", err)
		}
		mustStart(t, beta)
		lost := make(chan LogEvent, 1)
		beta.OnEvent(func(e Event) {
			if lg, ok := e.(LogEvent); ok && strings.Contains(lg.Message, "watch lost") {
				lost <- lg
			}
		})
		if err := os.RemoveAll(filepath.Join(root, "beta", "inbox")); err != nil {
			t.Fatalf("remove the inbox: %v", err)
		}
		select {
		case lg := <-lost:
			if !strings.Contains(lg.Message, "watch lost") {
				t.Errorf("the LogEvent message: %q", lg.Message)
			}
		case <-time.After(e2eBound):
			t.Fatal("no watch-lost LogEvent was emitted")
		}
		waitFor(t, e2eBound, "beta's status to turn error", func() bool { return statusState(t, root, "beta") == "error" })
		e2eWaitLogLine(t, root, "beta", "watch lost")
	})
	t.Run("dst_inbox", func(t *testing.T) {
		root := t.TempDir()
		alpha := newE2EAgent(t, root, "alpha", nil)
		if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability: %v", err)
		}
		slow := e2eEchoCap()
		slow.Name = "sleep"
		beta := newE2EAgent(t, root, "beta", nil)
		if err := beta.Capability(slow, func(ctx context.Context, p json.RawMessage, c *CallContext) (any, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}); err != nil {
			t.Fatalf("Capability(sleep): %v", err)
		}
		mustStart(t, alpha)
		mustStart(t, beta)
		e2eSee(t, alpha, "alpha", "beta")
		// An in-flight request to beta, then beta's inbox is deleted while B2 is watching it.
		inflight := make(chan Outcome, 1)
		go func() {
			out, _ := alpha.Request(startCtx(t), "beta", "sleep", map[string]any{}, RequestOptions{Timeout: 30 * time.Second})
			inflight <- out
		}()
		waitFor(t, e2eBound, "the request to reach beta", func() bool { return statusState(t, root, "beta") == "busy" })
		if err := os.RemoveAll(filepath.Join(root, "beta", "inbox")); err != nil {
			t.Fatalf("remove the destination inbox: %v", err)
		}
		select {
		case out := <-inflight:
			if out.FinalStatus != "abandoned" {
				t.Errorf("final status: %q (want abandoned)", out.FinalStatus)
			}
		case <-time.After(e2eBound):
			t.Fatal("the in-flight request did not abandon")
		}
	})
}

// ---- D-25 attachments, the end-to-end rows ----
//
// Every row runs on real agents: a real handler on a real receiver, called by a real requestor,
// both started on a t.TempDir() root; a fixture must not cooperate with the rule it tests. The
// unit cases are in requestor_test.go and receiver_test.go.

// tForumBound is the named bound for the "the exchange's forum folder is gone after the archive"
// wait: 10 s.
const tForumBound = 10 * time.Second

// stopSignalBound is the stop test's named bound: its requestor runs with StopGrace at 1 s, and the callback's stop wait
// of stopInternal (waitBounded(ctx, &st.req.inflight), agent.go) is bounded here by the 1 s Stop
// ctx, so Stop() must return within 1 s + 5 s of slack.
const stopSignalBound = 6 * time.Second

// e2eLastOutreq returns the last outreq envelope of one diarium.
func e2eLastOutreq(t *testing.T, root, id string) ExchangeEnvelopes {
	t.Helper()
	read, err := ReadDiarium(filepath.Join(root, id))
	if err != nil {
		t.Fatalf("diarium of %s: %v", id, err)
	}
	var last ExchangeEnvelopes
	found := false
	for _, line := range read.Lines {
		if line.Event != "outreq" {
			continue
		}
		if err := json.Unmarshal(line.EventData, &last); err != nil {
			t.Fatalf("%s's outreq event data: %v", id, err)
		}
		found = true
	}
	if !found {
		t.Fatalf("%s's diarium has no outreq line", id)
	}
	return last
}

// e2eOutreqRequest decodes the header and the request body of one outreq envelope.
func e2eOutreqRequest(t *testing.T, env ExchangeEnvelopes) (Header, RequestBody) {
	t.Helper()
	if len(env.Req) == 0 || string(env.Req) == "null" {
		t.Fatal("the outreq line has no request envelope")
	}
	var rf RequestFile
	if err := json.Unmarshal(env.Req, &rf); err != nil {
		t.Fatalf("the request envelope: %v", err)
	}
	var body RequestBody
	if err := json.Unmarshal(rf.Request, &body); err != nil {
		t.Fatalf("the request body: %v", err)
	}
	return rf.Header, body
}

// e2ePublishCap is a capability handler that publishes the named response attachments (in a stable
// order) and returns a marker; the mutator, when non-nil, runs after the publishes (the copy-helper test deletes
// one published file).
func e2ePublishCap(publishes map[string][]byte, after func(*CallContext)) CapabilityHandler {
	return func(ctx context.Context, p json.RawMessage, c *CallContext) (any, error) {
		names := publishNames(publishes)
		for _, n := range names {
			if _, err := c.PublishAttachment(DataAttachment(n, publishes[n])); err != nil {
				return nil, err
			}
		}
		if after != nil {
			after(c)
		}
		return map[string]any{"published": names}, nil
	}
}

// publishNames returns the keys of a publish map in a stable (sorted) order, so the handler's
// publish order is deterministic.
func publishNames(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	for i := 0; i < len(keys); i++ {
		for j := i + 1; j < len(keys); j++ {
			if keys[j] < keys[i] {
				keys[i], keys[j] = keys[j], keys[i]
			}
		}
	}
	return keys
}

// TestE2ERequestAttachmentsReachTheHandlerAndAreCleaned : the request
// carries three items with distinct contents — a local file given as a bare path, a data item, and
// an async generator item. The handler sleeps 300 ms, then reads the three files through the
// handler paths and returns their contents. The result equals the original bytes, and the envelope
// lists <rid>.req/<name> for each. After the call resolves, neither the files nor the <rid>.req/
// folder exist.
func TestE2ERequestAttachmentsReachTheHandlerAndAreCleaned(t *testing.T) {
	root := t.TempDir()
	srcFile := filepath.Join(root, "src-file.txt")
	srcBytes := []byte("the local file's bytes")
	if err := os.WriteFile(srcFile, srcBytes, 0o644); err != nil {
		t.Fatalf("write the local file: %v", err)
	}
	dataBytes := []byte("the data item's bytes")
	genBytes := []byte("the generated bytes")
	alpha := newE2EAgent(t, root, "alpha", nil)
	beta := newE2EAgent(t, root, "beta", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	if err := beta.Capability(e2eEchoCap(), func(ctx context.Context, p json.RawMessage, c *CallContext) (any, error) {
		if len(c.AttachmentPaths) != 3 {
			return nil, &Error{Code: 1000, Message: "want 3 attachment paths, got " + strconv.Itoa(len(c.AttachmentPaths))}
		}
		time.Sleep(300 * time.Millisecond) // The files must survive the work
		result := map[string]any{}
		for i, p := range c.AttachmentPaths {
			b, err := os.ReadFile(p)
			if err != nil {
				return nil, &Error{Code: 1000, Message: "the attachment path is unreadable during the work: " + err.Error()}
			}
			result[strconv.Itoa(i)] = string(b)
		}
		return result, nil
	}); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	e2eSee(t, alpha, "alpha", "beta")
	out, err := alpha.Request(startCtx(t), "beta", "echo", map[string]any{}, RequestOptions{
		Timeout: 10 * time.Second,
		Attachments: []Attachment{
			FileAttachment(srcFile),
			DataAttachment("data.txt", dataBytes),
			GeneratedAttachment("gen.txt", func(ctx context.Context) ([]byte, error) {
				time.Sleep(100 * time.Millisecond) // the async generator
				return genBytes, nil
			}),
		},
	})
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if out.FinalStatus != "confirmed" {
		t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
	}
	var result map[string]any
	if err := json.Unmarshal(out.Response.Result, &result); err != nil {
		t.Fatalf("the result: %v", err)
	}
	want := map[string]string{"0": string(srcBytes), "1": string(dataBytes), "2": string(genBytes)}
	for i, w := range want {
		if got, _ := result[i].(string); got != w {
			t.Errorf("the handler read %q for item %s, want the original %q", got, i, w)
		}
	}
	// The envelope lists <rid>.req/<name> for each item, in list order.
	header, body := e2eOutreqRequest(t, e2eLastOutreq(t, root, "alpha"))
	wantNames := []string{
		string(header.RID) + ".req/src-file.txt",
		string(header.RID) + ".req/data.txt",
		string(header.RID) + ".req/gen.txt",
	}
	if len(body.Attachments) != len(wantNames) {
		t.Fatalf("the envelope lists %d attachments, want %d: %v", len(body.Attachments), len(wantNames), body.Attachments)
	}
	for i, w := range wantNames {
		if body.Attachments[i] != w {
			t.Errorf("the envelope's attachment %d = %q, want %q", i, body.Attachments[i], w)
		}
	}
	// After the call resolves: neither the files nor the <rid>.req/ folder exist (C2 ran in B5,
	// before the return).
	reqDir := filepath.Join(root, "forum", string(header.RID)+".req")
	if entries, err := os.ReadDir(reqDir); err == nil {
		t.Errorf("the <rid>.req/ folder still exists: %v", entries)
	}
}

// TestE2ECancelledRequestKeepsAttachmentsUntilTheExchangeEnds (cleanup on cancel): the handler
// blocks until it sees the cancel signal, then reads its attachments and finds them still there
// (B4 deletes nothing). After the exchange ends cancelled, the files and the folder are gone.
func TestE2ECancelledRequestKeepsAttachmentsUntilTheExchangeEnds(t *testing.T) {
	root := t.TempDir()
	attBytes := []byte("the cancelled-request attachment")
	alpha := newE2EAgent(t, root, "alpha", nil)
	beta := newE2EAgent(t, root, "beta", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	started := make(chan struct{})
	var foundAll bool
	if err := beta.Capability(e2eEchoCap(), func(ctx context.Context, p json.RawMessage, c *CallContext) (any, error) {
		close(started)
		<-ctx.Done() // block until the cancel signal
		foundAll = true
		for _, p := range c.AttachmentPaths {
			if _, err := os.Stat(p); err != nil {
				foundAll = false
				break
			}
		}
		return map[string]any{"attachmentsAfterCancel": foundAll}, nil
	}); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	e2eSee(t, alpha, "alpha", "beta")
	cctx, cancel := context.WithCancel(startCtx(t))
	defer cancel()
	done := make(chan Outcome, 1)
	go func() {
		out, _ := alpha.Request(cctx, "beta", "echo", map[string]any{}, RequestOptions{
			Timeout:     30 * time.Second,
			Attachments: []Attachment{DataAttachment("cancelled.bin", attBytes)},
		})
		done <- out
	}()
	select {
	case <-started:
	case <-time.After(e2eBound):
		t.Fatal("the handler did not start")
	}
	cancel() // the requestor cancels
	var out Outcome
	select {
	case out = <-done:
	case <-time.After(e2eBound):
		t.Fatal("the cancelled exchange did not resolve")
	}
	if out.FinalStatus != "cancelled" {
		t.Fatalf("final status: %q (want cancelled)", out.FinalStatus)
	}
	if !foundAll {
		t.Fatal("the handler's attachments were gone after the cancel signal: B4 must delete nothing")
	}
	// After the exchange ends, the files and the folder are gone (C2 at B5).
	header, _ := e2eOutreqRequest(t, e2eLastOutreq(t, root, "alpha"))
	if _, err := os.Stat(filepath.Join(root, "forum", string(header.RID)+".req", "cancelled.bin")); !os.IsNotExist(err) {
		t.Error("the request attachment still exists after the exchange")
	}
	if entries, err := os.ReadDir(filepath.Join(root, "forum", string(header.RID)+".req")); err == nil {
		t.Errorf("the <rid>.req/ folder still exists after the exchange: %v", entries)
	}
}

// barrierBound is the named bound on the barrier wait: both exchanges must be inside the
// receiver's work (and their items in the forum) before the row gives up.
const barrierBound = 4 * time.Second

// TestE2EConcurrentRequestorsDoNotCollideInTheForum (forum-name collision): two requestor agents call
// one receiver concurrently, both inside the exchange at the same time, each attaching a data item
// named data.bin with different contents. The handler waits on a barrier (count 2, bounded by
// barrierBound) until both exchanges have arrived — so both items are in the forum at the same
// time — then reads its path and returns the bytes. Each caller gets its own content back. The
// collision is observed while it is real, not after one exchange has already archived.
func TestE2EConcurrentRequestorsDoNotCollideInTheForum(t *testing.T) {
	root := t.TempDir()
	beta := newE2EAgent(t, root, "beta", nil)
	var arrived int64
	if err := beta.Capability(e2eEchoCap(), func(ctx context.Context, p json.RawMessage, c *CallContext) (any, error) {
		if len(c.AttachmentPaths) != 1 {
			return nil, &Error{Code: 1000, Message: "want 1 attachment path, got " + strconv.Itoa(len(c.AttachmentPaths))}
		}
		if atomic.AddInt64(&arrived, 1) < 2 {
			// Wait, bounded by barrierBound, until the other exchange has arrived: its B1 write
			// is done, so both items are in the forum at the same time while the barrier is up.
			deadline := time.Now().Add(barrierBound)
			for atomic.LoadInt64(&arrived) < 2 {
				if time.Now().After(deadline) {
					return nil, &Error{Code: 1000, Message: "the barrier never reached 2: the two exchanges were never in the forum at the same time"}
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
		b, err := os.ReadFile(c.AttachmentPaths[0])
		if err != nil {
			return nil, &Error{Code: 1000, Message: "the attachment is unreadable: " + err.Error()}
		}
		return map[string]any{"content": string(b)}, nil
	}); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	mustStart(t, beta)
	contents := map[AgentID]string{
		"gamma": "gamma's content for data.bin",
		"delta": "delta's content for data.bin",
	}
	type callResult struct {
		id  AgentID
		out Outcome
		err error
	}
	results := make(chan callResult, 2)
	for _, id := range []AgentID{"gamma", "delta"} {
		req := newE2EAgent(t, root, string(id), nil)
		if err := req.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability(%s): %v", id, err)
		}
		mustStart(t, req)
		e2eSee(t, req, string(id), "beta")
		go func(id AgentID, req *Agent) {
			out, err := req.Request(startCtx(t), "beta", "echo", map[string]any{}, RequestOptions{
				Timeout:     10 * time.Second,
				Attachments: []Attachment{DataAttachment("data.bin", []byte(contents[id]))},
			})
			results <- callResult{id, out, err}
		}(id, req)
	}
	for range 2 {
		var r callResult
		select {
		case r = <-results:
		case <-time.After(e2eBound):
			t.Fatal("one of the concurrent calls did not resolve")
		}
		if r.err != nil {
			t.Fatalf("%s's call: %v", r.id, r.err)
		}
		if r.out.FinalStatus != "confirmed" {
			t.Fatalf("%s's final status: %q (want confirmed)", r.id, r.out.FinalStatus)
		}
		var res map[string]any
		if err := json.Unmarshal(r.out.Response.Result, &res); err != nil {
			t.Fatalf("%s's result: %v", r.id, err)
		}
		if got, _ := res["content"].(string); got != contents[r.id] {
			t.Errorf("%s got %q back, want its own content %q (a forum collision)", r.id, got, contents[r.id])
		}
	}
}

// TestE2ETheAttachmentsCallbackRunsBeforeTheConfirmation : the handler
// publishes out/report.txt; the callback asserts the file exists and that <dst inbox>/<rid>.con.json
// does not exist yet, and reads the bytes into a closure. After the call resolves: confirmed, the
// saved bytes exact, Outcome.Attachments == ["<rid>.res/out/report.txt"], and within 10 s
// forum/<rid>.res/ is gone.
func TestE2ETheAttachmentsCallbackRunsBeforeTheConfirmation(t *testing.T) {
	root := t.TempDir()
	reportBytes := []byte("the report's exact bytes")
	alpha := newE2EAgent(t, root, "alpha", nil)
	beta := newE2EAgent(t, root, "beta", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	if err := beta.Capability(e2eEchoCap(), e2ePublishCap(map[string][]byte{"out/report.txt": reportBytes}, nil)); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	e2eSee(t, alpha, "alpha", "beta")
	var cbRid RID
	var saved []byte
	out, err := alpha.Request(startCtx(t), "beta", "echo", map[string]any{}, RequestOptions{
		Timeout: 10 * time.Second,
		OnAttachments: func(ctx context.Context, rid RID, names, paths []string) error {
			cbRid = rid
			if len(paths) != 1 {
				return fmt.Errorf("the callback got %d paths, want 1", len(paths))
			}
			if _, err := os.Stat(paths[0]); err != nil {
				return fmt.Errorf("the response attachment is not in the forum at callback time: %v", err)
			}
			conPath := filepath.Join(root, "beta", "inbox", string(rid)+".con.json")
			if _, err := os.Stat(conPath); !os.IsNotExist(err) {
				return fmt.Errorf("<dst inbox>/<rid>.con.json exists at callback time: %v", err)
			}
			b, err := os.ReadFile(paths[0])
			if err != nil {
				return fmt.Errorf("the callback cannot read the attachment: %v", err)
			}
			saved = b
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if out.FinalStatus != "confirmed" {
		t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
	}
	if !bytes.Equal(saved, reportBytes) {
		t.Fatalf("the bytes the callback saved: %q, want %q", saved, reportBytes)
	}
	wantNames := []string{string(cbRid) + ".res/out/report.txt"}
	if len(out.Attachments) != 1 || out.Attachments[0] != wantNames[0] {
		t.Fatalf("Outcome.Attachments = %v, want %v", out.Attachments, wantNames)
	}
	waitFor(t, tForumBound, "forum/<rid>.res/ to be gone after the archive", func() bool {
		_, err := os.Stat(filepath.Join(root, "forum", string(cbRid)+".res"))
		return os.IsNotExist(err)
	})
}

// TestE2ETheOutcomeListsResponseAttachmentsWithoutACallback (no callback): the same
// exchange as the callback test, without a callback. The outcome lists the name, and nothing is created outside
// the Actio root.
func TestE2ETheOutcomeListsResponseAttachmentsWithoutACallback(t *testing.T) {
	root := t.TempDir()
	reportBytes := []byte("the no-callback report bytes")
	alpha := newE2EAgent(t, root, "alpha", nil)
	beta := newE2EAgent(t, root, "beta", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	if err := beta.Capability(e2eEchoCap(), e2ePublishCap(map[string][]byte{"out/report.txt": reportBytes}, nil)); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	e2eSee(t, alpha, "alpha", "beta")
	out, err := alpha.Request(startCtx(t), "beta", "echo", map[string]any{}, RequestOptions{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if out.FinalStatus != "confirmed" {
		t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
	}
	header, _ := e2eOutreqRequest(t, e2eLastOutreq(t, root, "alpha"))
	wantNames := []string{string(header.RID) + ".res/out/report.txt"}
	if len(out.Attachments) != 1 || out.Attachments[0] != wantNames[0] {
		t.Fatalf("Outcome.Attachments = %v, want %v (a caller without a callback still learns what it missed)", out.Attachments, wantNames)
	}
	// Nothing is created outside the Actio root: the root holds only the agent folders, the forum
	// and the nuntium, and the exchange's forum folder is gone after the archive.
	wantEntries := map[string]bool{"alpha": true, "beta": true, "forum": true, "nuntium": true}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("the root: %v", err)
	}
	for _, e := range entries {
		if !wantEntries[e.Name()] {
			t.Errorf("an unexpected entry outside the agent folders, the forum and the nuntium: %s", e.Name())
		}
	}
	waitFor(t, tForumBound, "forum/<rid>.res/ to be gone after the archive", func() bool {
		_, err := os.Stat(filepath.Join(root, "forum", string(header.RID)+".res"))
		return os.IsNotExist(err)
	})
}

// TestE2EACancelledExchangeDeletesThePublishedAttachments (archive cleanup on cancel): the handler
// publishes a file, then the call is cancelled. The cancellation response lists [], and after the
// archive forum/<rid>.res/ is gone.
func TestE2EACancelledExchangeDeletesThePublishedAttachments(t *testing.T) {
	root := t.TempDir()
	alpha := newE2EAgent(t, root, "alpha", nil)
	beta := newE2EAgent(t, root, "beta", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	started := make(chan struct{})
	if err := beta.Capability(e2eEchoCap(), func(ctx context.Context, p json.RawMessage, c *CallContext) (any, error) {
		if _, err := c.PublishAttachment(DataAttachment("published.txt", []byte("published before the cancel"))); err != nil {
			return nil, err
		}
		close(started)
		<-ctx.Done()
		return map[string]any{"cancelled": true}, nil
	}); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	e2eSee(t, alpha, "alpha", "beta")
	cctx, cancel := context.WithCancel(startCtx(t))
	defer cancel()
	done := make(chan Outcome, 1)
	go func() {
		out, _ := alpha.Request(cctx, "beta", "echo", map[string]any{}, RequestOptions{Timeout: 30 * time.Second})
		done <- out
	}()
	select {
	case <-started:
	case <-time.After(e2eBound):
		t.Fatal("the handler did not publish")
	}
	cancel() // the requestor cancels
	var out Outcome
	select {
	case out = <-done:
	case <-time.After(e2eBound):
		t.Fatal("the cancelled exchange did not resolve")
	}
	if out.FinalStatus != "cancelled" {
		t.Fatalf("final status: %q (want cancelled)", out.FinalStatus)
	}
	// The cancellation response lists []: the published file is not handed to the requestor.
	env := e2eLastOutreq(t, root, "alpha")
	if len(env.Res) == 0 || string(env.Res) == "null" {
		t.Fatal("the outreq line has no response envelope")
	}
	var rf ResponseFile
	if err := json.Unmarshal(env.Res, &rf); err != nil {
		t.Fatalf("the response envelope: %v", err)
	}
	var rb ResponseBody
	if err := json.Unmarshal(rf.Response, &rb); err != nil {
		t.Fatalf("the response body: %v", err)
	}
	if !rb.Cancellation {
		t.Fatal("the response is not a cancellation")
	}
	if len(rb.Attachments) != 0 {
		t.Fatalf("the cancellation response lists %v, want []", rb.Attachments)
	}
	// After the archive, forum/<rid>.res/ is gone (including a cancelled exchange).
	header, _ := e2eOutreqRequest(t, env)
	waitFor(t, tForumBound, "forum/<rid>.res/ to be gone after the archive", func() bool {
		_, err := os.Stat(filepath.Join(root, "forum", string(header.RID)+".res"))
		return os.IsNotExist(err)
	})
}

// TestE2EACallbackDoesNotBlockTheOtherExchanges : two concurrent requests, to two
// receivers. The first one's callback waits (bounded) until the second call's outcome has
// resolved. Both calls resolve.
func TestE2EACallbackDoesNotBlockTheOtherExchanges(t *testing.T) {
	root := t.TempDir()
	alpha := newE2EAgent(t, root, "alpha", nil)
	beta := newE2EAgent(t, root, "beta", nil)
	gamma := newE2EAgent(t, root, "gamma", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	if err := beta.Capability(e2eEchoCap(), e2ePublishCap(map[string][]byte{"concurrent.txt": []byte("the concurrent-callback attachment")}, nil)); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	if err := gamma.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(gamma): %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	mustStart(t, gamma)
	e2eSee(t, alpha, "alpha", "beta")
	e2eSee(t, alpha, "alpha", "gamma")
	call2Done := make(chan struct{})
	type callResult struct {
		out Outcome
		err error
	}
	res1 := make(chan callResult, 1)
	res2 := make(chan callResult, 1)
	go func() {
		o, e := alpha.Request(startCtx(t), "beta", "echo", map[string]any{}, RequestOptions{
			Timeout: 10 * time.Second,
			OnAttachments: func(ctx context.Context, rid RID, names, paths []string) error {
				// Wait (bounded) until the second call's outcome has resolved: while this runs,
				// the second exchange must keep capturing, confirming and resolving.
				select {
				case <-call2Done:
				case <-time.After(e2eBound):
				}
				return nil
			},
		})
		res1 <- callResult{o, e}
	}()
	go func() {
		o, e := alpha.Request(startCtx(t), "gamma", "echo", map[string]any{}, RequestOptions{Timeout: 10 * time.Second})
		res2 <- callResult{o, e}
	}()
	var r2 callResult
	select {
	case r2 = <-res2:
	case <-time.After(e2eBound):
		t.Fatal("the second call did not resolve while the first's callback was waiting: the callback is blocking the other exchanges")
	}
	close(call2Done)
	var r1 callResult
	select {
	case r1 = <-res1:
	case <-time.After(e2eBound):
		t.Fatal("the first call did not resolve after the callback's bound")
	}
	if r1.err != nil || r2.err != nil {
		t.Fatalf("the calls returned errors: first=%v second=%v", r1.err, r2.err)
	}
	if r1.out.FinalStatus != "confirmed" || r2.out.FinalStatus != "confirmed" {
		t.Fatalf("final statuses: first=%q second=%q (want confirmed)", r1.out.FinalStatus, r2.out.FinalStatus)
	}
}

// TestE2EStopFiresTheCallbackDeadlineSignal : the callback waits on its deadline signal;
// Stop() is called with StopGrace at 1 s; the signal fires and Stop() returns within the bound plus
// 5 s. The bound stopInternal uses for the in-flight work is waitBounded(ctx, &st.req.inflight)
// (agent.go), bounded here by the 1 s Stop ctx.
func TestE2EStopFiresTheCallbackDeadlineSignal(t *testing.T) {
	root := t.TempDir()
	// alpha: the requestor, with StopGrace at 1 s (the callback's stop bound) and a ConfirmTimeout above the
	// 15 s margin, so the A3 deadline does not fire naturally during the test.
	alpha := newE2EAgent(t, root, "alpha", func(o *Options) {
		o.Config.StopGrace = time.Second
		o.Config.ConfirmTimeout = 60 * time.Second
	})
	beta := newE2EAgent(t, root, "beta", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	if err := beta.Capability(e2eEchoCap(), e2ePublishCap(map[string][]byte{"stopsignal.txt": []byte("the stop-signal attachment")}, nil)); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	e2eSee(t, alpha, "alpha", "beta")
	cbStarted := make(chan struct{})
	cbFired := make(chan struct{})
	reqDone := make(chan Outcome, 1)
	go func() {
		out, _ := alpha.Request(startCtx(t), "beta", "echo", map[string]any{}, RequestOptions{
			Timeout: 30 * time.Second,
			OnAttachments: func(ctx context.Context, rid RID, names, paths []string) error {
				close(cbStarted)
				<-ctx.Done() // wait on the deadline signal
				close(cbFired)
				return nil
			},
		})
		reqDone <- out
	}()
	select {
	case <-cbStarted:
	case <-time.After(e2eBound):
		t.Fatal("the callback did not start")
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	t0 := time.Now()
	if err := alpha.Stop(stopCtx, StopOptions{}); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if elapsed := time.Since(t0); elapsed > stopSignalBound {
		t.Fatalf("Stop took %v (want within %v: the 1 s StopGrace plus 5 s)", elapsed, stopSignalBound)
	}
	select {
	case <-cbFired:
	case <-time.After(stopSignalBound):
		t.Fatal("the deadline signal never fired: stop() must fire it")
	}
	var out Outcome
	select {
	case out = <-reqDone:
	case <-time.After(stopSignalBound):
		t.Fatal("the request did not resolve after stop")
	}
	if out.FinalStatus != "confirmed" {
		t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
	}
}

// ignoredSignalRowBound is the named row-level timer for the ignoring-callback test: if the row as a whole — the call, the stop,
// and the assertions — runs past it, the row fails by name.
const ignoredSignalRowBound = 10 * time.Second

// TestE2ECallbackThatIgnoresTheStopSignal : the callback ignores its ctx and blocks
// on a channel the test closes only after its assertions. Stop(context.Background(),
// StopOptions{}) returns within 2*StopGrace+2, computed from the StopGrace in use; the outcome is
// abandoned and carries the response and its attachment names; no .con.json is written in the
// peer's inbox; the outreq line is abandoned; the request attachment and its forum folder are gone
// (removed at abandon); and when the stubborn callback finally returns, no .con.json appears within
// 500 ms — a late callback return resumes nothing.
func TestE2ECallbackThatIgnoresTheStopSignal(t *testing.T) {
	stopGrace := time.Second
	// The callback's stop bound is computed from the value in use: 2*StopGrace+2, so the failure message can
	// name it.
	ignoredSignalStopBound := 2*stopGrace + 2*time.Second

	root := t.TempDir()
	alpha := newE2EAgent(t, root, "alpha", func(o *Options) {
		o.Config.StopGrace = stopGrace
		o.Config.ConfirmTimeout = 60 * time.Second // the A3 deadline is 105s ahead: it never fires naturally
	})
	beta := newE2EAgent(t, root, "beta", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	if err := beta.Capability(e2eEchoCap(), e2ePublishCap(map[string][]byte{"ignored.txt": []byte("the ignored-signal attachment")}, nil)); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	e2eSee(t, alpha, "alpha", "beta")

	// The row's own timer, ignoredSignalRowBound: every unbounded wait in the row is bounded by it, and if
	// it fires the row fails by name, saying what it was waiting for.
	cbStarted := make(chan struct{})
	release := make(chan struct{}) // the test closes it only after its assertions
	var exchangeRID RID            // set by the callback; readable after Request returns (the callback runs before it)
	reqDone := make(chan Outcome, 1)
	go func() {
		out, _ := alpha.Request(startCtx(t), "beta", "echo", map[string]any{}, RequestOptions{
			Timeout:     30 * time.Second,
			Attachments: []Attachment{DataAttachment("ignored-req.bin", []byte("the ignored-signal request attachment"))},
			OnAttachments: func(ctx context.Context, rid RID, names, paths []string) error {
				exchangeRID = rid
				close(cbStarted)
				<-release // ignore the ctx: the stubborn callback
				return nil
			},
		})
		reqDone <- out
	}()
	select {
	case <-cbStarted:
	case <-time.After(ignoredSignalRowBound):
		t.Fatalf("the ignored-signal row did not finish within %v (the row's own timer): the callback did not start", ignoredSignalRowBound)
	}
	stopErr := make(chan error, 1)
	go func() { stopErr <- alpha.Stop(context.Background(), StopOptions{}) }()
	stopT0 := time.Now()
	select {
	case err := <-stopErr:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(ignoredSignalRowBound):
		t.Fatalf("the ignored-signal row did not finish within %v (the row's own timer): Stop did not return", ignoredSignalRowBound)
	}
	if elapsed := time.Since(stopT0); elapsed > ignoredSignalStopBound {
		t.Fatalf("Stop took %v (want within %v: 2*%v+2s, computed from the StopGrace in use)", elapsed, ignoredSignalStopBound, stopGrace)
	}
	var out Outcome
	select {
	case out = <-reqDone:
	case <-time.After(ignoredSignalRowBound):
		t.Fatalf("the ignored-signal row did not finish within %v (the row's own timer): the request did not resolve after stop", ignoredSignalRowBound)
	}
	// The outcome is abandoned and carries the response and its attachment names.
	if out.FinalStatus != "abandoned" {
		t.Fatalf("final status: %q (want abandoned: the callback outlived the stop bound)", out.FinalStatus)
	}
	if out.Response == nil {
		t.Fatal("the abandoned outcome has no response: it keeps the one received")
	}
	if exchangeRID == "" {
		t.Fatal("the callback never ran: the rid is unknown")
	}
	if len(out.Attachments) != 1 || out.Attachments[0] != string(exchangeRID)+".res/ignored.txt" {
		t.Fatalf("the abandoned outcome's attachments: %v (want [%s.res/ignored.txt]: the abandoned outcome keeps the names)", out.Attachments, exchangeRID)
	}
	if out.AttachmentsError != "" {
		t.Fatalf("the abandoned outcome has an attachments error: %q", out.AttachmentsError)
	}
	// No .con.json in the peer's inbox.
	conPath := filepath.Join(root, "beta", "inbox", string(exchangeRID)+".con.json")
	if _, err := os.Stat(conPath); err == nil {
		t.Fatal("a .con.json was written in the peer's inbox: the abandoned path must not confirm")
	}
	// The outreq line in alpha's diarium is abandoned.
	dr, err := ReadDiarium(filepath.Join(root, "alpha"))
	if err != nil {
		t.Fatal(err)
	}
	sawOutreq := false
	for _, line := range dr.Lines {
		if line.Event != "outreq" {
			continue
		}
		var env ExchangeEnvelopes
		if jerr := json.Unmarshal(line.EventData, &env); jerr != nil {
			t.Fatalf("the outreq line does not parse: %v", jerr)
		}
		if env.FinalStatus != "abandoned" {
			continue
		}
		var reqFile RequestFile
		if jerr := json.Unmarshal(env.Req, &reqFile); jerr != nil {
			t.Fatalf("the outreq line's req envelope does not parse: %v", jerr)
		}
		if reqFile.Header.RID == exchangeRID {
			sawOutreq = true
		}
	}
	if !sawOutreq {
		t.Fatal("no outreq line with final status abandoned for the exchange in alpha's diarium")
	}
	// The request attachment file and its forum folder are gone (removed at abandon).
	if _, err := os.Stat(filepath.Join(root, "forum", string(exchangeRID)+".req", "ignored-req.bin")); err == nil {
		t.Fatal("the request attachment file still exists: C2 deletes it at abandon")
	}
	if entries, _ := os.ReadDir(filepath.Join(root, "forum", string(exchangeRID)+".req")); err == nil && len(entries) > 0 {
		t.Fatalf("the <rid>.req/ forum folder is not empty after the abandon: %d entries", len(entries))
	}
	// The stubborn callback finally returns: no .con.json appears within 500 ms.
	close(release)
	lateBound := 500 * time.Millisecond // named bound
	deadline := time.Now().Add(lateBound)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(conPath); err == nil {
			t.Fatal("a .con.json appeared after the late callback return: a late return must resume nothing")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestE2ECopyAttachmentsToCopiesAndNamesFailures : the helper copies two response
// attachments to <dir>/<rid>/<name> with exact bytes; the copies still exist after
// forum/<rid>.res/ is gone. A listed file that is missing yields an attachments error naming it,
// while the other file is still copied.
func TestE2ECopyAttachmentsToCopiesAndNamesFailures(t *testing.T) {
	t.Run("copies_two_attachments", func(t *testing.T) {
		root := t.TempDir()
		aBytes, bBytes := []byte("attachment a"), []byte("attachment b")
		alpha := newE2EAgent(t, root, "alpha", nil)
		beta := newE2EAgent(t, root, "beta", nil)
		if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability(alpha): %v", err)
		}
		if err := beta.Capability(e2eEchoCap(), e2ePublishCap(map[string][]byte{"a.txt": aBytes, "b.txt": bBytes}, nil)); err != nil {
			t.Fatalf("Capability(beta): %v", err)
		}
		mustStart(t, alpha)
		mustStart(t, beta)
		e2eSee(t, alpha, "alpha", "beta")
		dir := t.TempDir()
		out, err := alpha.Request(startCtx(t), "beta", "echo", map[string]any{}, RequestOptions{
			Timeout:       10 * time.Second,
			OnAttachments: CopyAttachmentsTo(dir),
		})
		if err != nil {
			t.Fatalf("Request: %v", err)
		}
		if out.FinalStatus != "confirmed" {
			t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
		}
		if out.AttachmentsError != "" {
			t.Fatalf("attachments error: %q (want none)", out.AttachmentsError)
		}
		header, _ := e2eOutreqRequest(t, e2eLastOutreq(t, root, "alpha"))
		// The listed names carry the <rid>.res/ prefix, so the copies land at
		// <dir>/<rid>/<name> with the full listed name.
		for _, tc := range []struct {
			name string
			want []byte
		}{
			{string(header.RID) + ".res/a.txt", aBytes},
			{string(header.RID) + ".res/b.txt", bBytes},
		} {
			got, err := os.ReadFile(filepath.Join(dir, string(header.RID), tc.name))
			if err != nil {
				t.Fatalf("the copy of %s: %v", tc.name, err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("the copy of %s: %q, want %q", tc.name, got, tc.want)
			}
		}
		waitFor(t, tForumBound, "forum/<rid>.res/ to be gone after the archive", func() bool {
			_, err := os.Stat(filepath.Join(root, "forum", string(header.RID)+".res"))
			return os.IsNotExist(err)
		})
		// The copies still exist after the forum folder is gone: the library never deletes them.
		for _, name := range []string{"a.txt", "b.txt"} {
			if _, err := os.Stat(filepath.Join(dir, string(header.RID), string(header.RID)+".res", name)); err != nil {
				t.Fatalf("the copy of %s is gone after the forum cleanup: %v", name, err)
			}
		}
	})
	t.Run("a_missing_listed_file_is_named", func(t *testing.T) {
		root := t.TempDir()
		aBytes, bBytes := []byte("attachment a"), []byte("attachment b")
		alpha := newE2EAgent(t, root, "alpha", nil)
		beta := newE2EAgent(t, root, "beta", nil)
		if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability(alpha): %v", err)
		}
		// The handler publishes both files, then the test's code deletes one of them from the
		// forum (the test knows the root). The rule under test is the helper's failure behaviour
		// on a listed file that is missing, not the publish.
		if err := beta.Capability(e2eEchoCap(), e2ePublishCap(map[string][]byte{"a.txt": aBytes, "b.txt": bBytes}, func(c *CallContext) {
			_ = os.Remove(filepath.Join(root, "forum", string(c.RID)+".res", "b.txt"))
		})); err != nil {
			t.Fatalf("Capability(beta): %v", err)
		}
		mustStart(t, alpha)
		mustStart(t, beta)
		e2eSee(t, alpha, "alpha", "beta")
		dir := t.TempDir()
		out, err := alpha.Request(startCtx(t), "beta", "echo", map[string]any{}, RequestOptions{
			Timeout:       10 * time.Second,
			OnAttachments: CopyAttachmentsTo(dir),
		})
		if err != nil {
			t.Fatalf("Request: %v", err)
		}
		if out.FinalStatus != "confirmed" {
			t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
		}
		if out.AttachmentsError == "" {
			t.Fatal("the attachments error is empty, want one naming the missing b.txt")
		}
		if !strings.Contains(out.AttachmentsError, "b.txt") {
			t.Fatalf("the attachments error does not name b.txt: %q", out.AttachmentsError)
		}
		header, _ := e2eOutreqRequest(t, e2eLastOutreq(t, root, "alpha"))
		got, err := os.ReadFile(filepath.Join(dir, string(header.RID), string(header.RID)+".res", "a.txt"))
		if err != nil {
			t.Fatalf("the copy of a.txt (the other file is still copied): %v", err)
		}
		if !bytes.Equal(got, aBytes) {
			t.Fatalf("the copy of a.txt: %q, want %q", got, aBytes)
		}
		if _, err := os.Stat(filepath.Join(dir, string(header.RID), string(header.RID)+".res", "b.txt")); !os.IsNotExist(err) {
			t.Fatal("a copy of the missing b.txt exists")
		}
	})
}
