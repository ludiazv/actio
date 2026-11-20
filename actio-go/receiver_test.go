// Tests for the receiver: lanes A and D. The harness is a real actio root (temp dir) with a real
// watcher, a real fileIO (no-op sync provider) and a controllable clock; the tests drive the inbox
// by writing envelope files and assert on the files, the diarium and the emitted events they leave
// behind. Everything is awaited with a deadline poll (a failure detector, never an ordering pause).
package actio

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// recvTest is the harness: a temp actio root, an agentState wired to it, and a receiver.
type recvTest struct {
	t     *testing.T
	root  string
	st    *agentState
	r     *receiver
	watch *watcher
	wg    sync.WaitGroup

	spec *Spec

	evMu         sync.Mutex
	events       []Event
	handlerCalls int

	nowMu  sync.Mutex
	nowVal time.Time
}

func newRecvTest(t *testing.T, confirmTimeout time.Duration) *recvTest {
	t.Helper()
	root := t.TempDir()
	tt := &recvTest{
		t:      t,
		root:   root,
		nowVal: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	agentFolder := filepath.Join(root, "agent")
	inbox := filepath.Join(agentFolder, "inbox")
	forward := filepath.Join(root, "forum")
	for _, d := range []string{agentFolder, inbox, forward} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	provider, err := newSyncProvider("none", nil)
	if err != nil {
		t.Fatal(err)
	}
	files := newFileIO(provider)
	watch, err := newWatcher()
	if err != nil {
		t.Fatal(err)
	}
	spec := Spec{
		ID:                  "agent",
		ActioVersion:        "1.0",
		Datetime:            formatISO(tt.nowVal),
		Description:         "a test agent",
		AcceptsCommandsFrom: []string{"peer"},
		Capabilities:        []Capability{echoCap()},
		SecuritySupport:     []string{},
		SecurityPosture:     "trusted",
	}
	if _, err := validateSpec(mustJSON(t, spec)); err != nil {
		t.Fatalf("the test spec is not valid: %v", err)
	}
	tt.spec = &spec
	emit := func(e Event) {
		tt.evMu.Lock()
		tt.events = append(tt.events, e)
		tt.evMu.Unlock()
	}
	tt.st = &agentState{
		id:      "agent",
		config:  Config{ConfirmTimeout: confirmTimeout},
		folders: agentFolders{root: root, agent: agentFolder, inbox: inbox, forum: forward, nuntium: filepath.Join(root, "nuntium")},
		files:   files,
		sync:    provider,
		diaria:  newDiaria(files, agentFolder, "agent"),
		watch:   watch,
		now:     tt.now,
		emit:    emit,
		// logf writes a diarium log line, as the agent's logf does (no stream event).
		logf: func(format string, args ...any) {
			_ = tt.st.diaria.append(logEvent(tt.st.id, tt.st.now(), fmt.Sprintf(format, args...)))
		},
		// The harness's failWatch mirrors the stream half of the agent's D-22 hook: the LogEvent.
		// The diarium line and the Fail are agent-level and tested there.
		failWatch: func(path string, err error) { emit(LogEvent{Message: "watch lost " + path + ": " + err.Error()}) },
		spec:      func() *Spec { return tt.spec },
		state:     func() StatusState { return StatusIdle },
	}
	tt.watch = watch
	tt.r = newReceiver(tt.st)
	t.Cleanup(func() {
		_ = tt.r.stop(false, 2*time.Second)
		// Bounded: a loop that never settled (a regression) must not hang the cleanup.
		select {
		case <-tt.r.done:
		case <-time.After(5 * time.Second):
		}
		watch.close()
	})
	return tt
}

func (tt *recvTest) now() time.Time {
	tt.nowMu.Lock()
	defer tt.nowMu.Unlock()
	return tt.nowVal
}

func (tt *recvTest) setNow(v time.Time) {
	tt.nowMu.Lock()
	tt.nowVal = v
	tt.nowMu.Unlock()
}

func (tt *recvTest) start() {
	if err := tt.r.start(&tt.wg); err != nil {
		tt.t.Fatal(err)
	}
}

// echoCap is the capability the harness registers: it echoes its parameters.
func echoCap() Capability {
	return Capability{
		Name:        "echo",
		Description: "echoes its parameters",
		Parameters:  json.RawMessage(`{"type":"object"}`),
		Actio:       CapabilityActio{Result: json.RawMessage(`{"type":"object"}`)},
	}
}

// registerCap registers one capability with the given handler, counting the handler's calls.
func (tt *recvTest) registerCap(cap Capability, handler CapabilityHandler) {
	wrapped := func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		tt.evMu.Lock()
		tt.handlerCalls++
		tt.evMu.Unlock()
		return handler(ctx, params, call)
	}
	if err := tt.r.register(cap, wrapped); err != nil {
		tt.t.Fatal(err)
	}
}

func (tt *recvTest) registerEcho() {
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		var v any
		_ = json.Unmarshal(params, &v)
		return v, nil
	})
}

// writeRequest writes a valid request envelope for the capability name into the inbox.
func (tt *recvTest) writeRequest(t *testing.T, rid RID, name string, params json.RawMessage, timeout float64) {
	t.Helper()
	now := tt.now()
	body := RequestBody{
		TS: now.Unix(), Nonce: newNonce(), Signature: nil,
		Name: name, Parameters: params, Timeout: timeout, Attachments: []string{},
	}
	raw, _ := marshalJSON(body)
	file := RequestFile{
		Header:  Header{RID: rid, Src: "peer", Dst: "agent", Datetime: formatISO(now), Type: TypeRequest, ActioVersion: "1.0"},
		Request: raw,
	}
	path := filepath.Join(tt.st.folders.inbox, string(rid)+".json")
	if err := tt.st.files.writeJSONAtomic(path, file, tt.st.folders.agent); err != nil {
		t.Fatal(err)
	}
}

// writeCommand writes a valid command envelope into the inbox.
func (tt *recvTest) writeCommand(t *testing.T, rid RID, name string, params json.RawMessage) {
	t.Helper()
	now := tt.now()
	body := RequestBody{
		TS: now.Unix(), Nonce: newNonce(), Signature: nil,
		Name: name, Parameters: params, Timeout: 0, Attachments: []string{},
	}
	raw, _ := marshalJSON(body)
	file := RequestFile{
		Header:  Header{RID: rid, Src: "peer", Dst: "agent", Datetime: formatISO(now), Type: TypeCommand, ActioVersion: "1.0"},
		Request: raw,
	}
	path := filepath.Join(tt.st.folders.inbox, string(rid)+".json")
	if err := tt.st.files.writeJSONAtomic(path, file, tt.st.folders.agent); err != nil {
		t.Fatal(err)
	}
}

// writeConfirmation writes a valid confirmation for the rid (same header as the request).
func (tt *recvTest) writeConfirmation(t *testing.T, rid RID) {
	t.Helper()
	now := tt.now()
	body := ConfirmationBody{TS: now.Unix(), Nonce: newNonce(), Signature: nil}
	raw, _ := marshalJSON(body)
	file := ConfirmationFile{
		Header:       Header{RID: rid, Src: "peer", Dst: "agent", Datetime: formatISO(now), Type: TypeRequest, ActioVersion: "1.0"},
		Confirmation: raw,
	}
	path := filepath.Join(tt.st.folders.inbox, string(rid)+".con.json")
	if err := tt.st.files.writeJSONAtomic(path, file, tt.st.folders.agent); err != nil {
		t.Fatal(err)
	}
}

func (tt *recvTest) waitForFile(t *testing.T, path string, timeout time.Duration) []byte {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if raw, err := os.ReadFile(path); err == nil {
			return raw
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
	return nil
}

func (tt *recvTest) resPath(rid RID) string {
	return filepath.Join(tt.st.folders.inbox, string(rid)+".res.json")
}

func (tt *recvTest) readResponse(t *testing.T, rid RID) ResponseBody {
	t.Helper()
	raw := tt.waitForFile(t, tt.resPath(rid), 3*time.Second)
	var f ResponseFile
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatalf("the response is not valid JSON: %v", err)
	}
	var b ResponseBody
	if err := json.Unmarshal(f.Response, &b); err != nil {
		t.Fatalf("the response body is not valid JSON: %v", err)
	}
	return b
}

func (tt *recvTest) errorResult(t *testing.T, b ResponseBody) ErrorResult {
	t.Helper()
	var er ErrorResult
	if err := json.Unmarshal(b.Result, &er); err != nil {
		t.Fatalf("the error result is not valid JSON: %v", err)
	}
	return er
}

func (tt *recvTest) waitForBusy(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if tt.r.busy() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the receiver is not busy after the timeout")
}

func (tt *recvTest) inreqLines(t *testing.T) []DiariumLine {
	t.Helper()
	read, err := ReadDiarium(tt.st.folders.agent)
	if err != nil {
		t.Fatal(err)
	}
	var out []DiariumLine
	for _, l := range read.Lines {
		if l.Event == EventInreq {
			out = append(out, l)
		}
	}
	return out
}

// waitForInreqLines blocks until the diarium holds at least n inreq lines, or the timeout: the
// archive has landed. It observes the condition the test asserts (the line), not an earlier side
// effect (the inbox becoming empty). archive removes the inbox files before it writes the line, so
// waiting on the empty inbox can read the diarium in the gap and see 0 lines under load.
func (tt *recvTest) waitForInreqLines(t *testing.T, n int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if len(tt.inreqLines(t)) >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("the diarium has %d inreq lines, want at least %d, after %v", len(tt.inreqLines(t)), n, timeout)
}

// logLines is the diarium's log lines (the `log` event), in order.
func (tt *recvTest) logLines(t *testing.T) []DiariumLine {
	t.Helper()
	read, err := ReadDiarium(tt.st.folders.agent)
	if err != nil {
		t.Fatal(err)
	}
	var out []DiariumLine
	for _, l := range read.Lines {
		if l.Event == EventLog {
			out = append(out, l)
		}
	}
	return out
}

// countLogLinesNaming counts the diarium log lines whose message names the rid.
func countLogLinesNaming(t *testing.T, tt *recvTest, rid RID) int {
	t.Helper()
	n := 0
	for _, l := range tt.logLines(t) {
		if strings.Contains(string(l.EventData), string(rid)) {
			n++
		}
	}
	return n
}

func (tt *recvTest) hasEvent(t *testing.T, timeout time.Duration, check func(Event) bool) Event {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		tt.evMu.Lock()
		for _, e := range tt.events {
			if check(e) {
				tt.evMu.Unlock()
				return e
			}
		}
		tt.evMu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the expected event was not emitted")
	return nil
}

// waitForSettled bounds the wait for the receiver's loop to end after a stop, so a regression that
// leaves the loop un-settled (performStop never ran) fails with a named message, not a hang. The
// loop closes r.done as it ends, so a closed r.done is the settle.
func (tt *recvTest) waitForSettled(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-tt.r.done:
	case <-time.After(timeout):
		t.Fatalf("the receiver loop did not settle within %v after the stop: performStop did not run", timeout)
	}
}

func (tt *recvTest) newRID() RID { return newULID(tt.now()) }

// calls is the number of times the registered capability's handler ran, read under the events lock.
func (tt *recvTest) calls() int {
	tt.evMu.Lock()
	defer tt.evMu.Unlock()
	return tt.handlerCalls
}

func strp(v string) *string { return &v }
func boolp(v bool) *bool    { return &v }

// isJSONNull reports whether a raw envelope slot is JSON null (absent in the diarium).
func isJSONNull(raw json.RawMessage) bool { return len(raw) == 0 || string(raw) == "null" }

// --- acceptance codes -----------------------------------------------------------

func TestRecvCode100AgentDisabled(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.spec.Disabled = boolp(true)
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	b := tt.readResponse(t, rid)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeAgentDisabled {
		t.Fatalf("want code 100, got %+v", er)
	}
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0", tt.calls())
	}
}

func TestRecvCode101UnknownCapability(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "nope", json.RawMessage(`{}`), 0)
	b := tt.readResponse(t, rid)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeUnknownCapability {
		t.Fatalf("want code 101, got %+v", er)
	}
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0", tt.calls())
	}
}

func TestRecvCode102CapabilityDisabled(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	cap := echoCap()
	cap.Actio.Disabled = boolp(true)
	tt.registerCap(cap, nilHandler())
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	b := tt.readResponse(t, rid)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeCapabilityDisabled {
		t.Fatalf("want code 102, got %+v", er)
	}
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0", tt.calls())
	}
}

func TestRecvCode103RequestorNotAllowed(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	cap := echoCap()
	cap.Actio.AcceptsFrom = []string{"other"}
	tt.registerCap(cap, nilHandler())
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	b := tt.readResponse(t, rid)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeRequestorNotAllowed {
		t.Fatalf("want code 103, got %+v", er)
	}
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0", tt.calls())
	}
}

func TestRecvCode105InvalidParameters(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	cap := echoCap()
	cap.Parameters = json.RawMessage(`{"type":"object","required":["text"]}`)
	tt.registerCap(cap, nilHandler())
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0) // missing "text"
	b := tt.readResponse(t, rid)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeInvalidParameters {
		t.Fatalf("want code 105, got %+v", er)
	}
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0", tt.calls())
	}
}

func TestRecvCode106NamespaceMismatch(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.spec.Namespaces = []*string{strp("ns1")}
	peer := &Spec{ID: "peer", Namespaces: []*string{strp("ns2")}}
	tt.r.setPeerSpec(func(id AgentID) *Spec { return peer })
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	b := tt.readResponse(t, rid)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeNamespaceMismatch {
		t.Fatalf("want code 106, got %+v", er)
	}
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0", tt.calls())
	}
}

// 7.7 (the namespace item, D-7): code 106 is computed against the requestor's spec as
// DISCOVERED by the last
// scan — the unfiltered map the agent keeps for the setPeerSpec hook — and not against the
// callable view. Both peers below fail callability rule 6 as seen from us (no usable capability:
// its accepts_from excludes us; no commands for us), so both are absent from Agmen() while their
// discovered specs are present. With a shared namespace the request is not refused with 106 — the
// next check after 106 (capacity, expiry) passes, so the work runs and the answer is a success —
// and without one it is refused with 106. A hook that read the callable view would see no spec for
// either peer, and the second answer would no longer be 106.
func TestRecvNamespaceMismatchUsesTheDiscoveredSpec(t *testing.T) {
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	a := newTestAgent(t, root, "agent", func(o *Options) { o.Namespaces = []*string{strp("lab")} })
	if err := a.Capability(echoCap(), nilHandler()); err != nil {
		t.Fatal(err)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// The two rule-6-dropped peers: ghost shares our namespace, stranger does not.
	peer := func(id, ns string) *Agent {
		p := newTestAgent(t, root, id, func(o *Options) { o.Namespaces = []*string{strp(ns)} })
		c := echoCap()
		c.Name = id + "cap"
		c.Actio.AcceptsFrom = []string{"nobody"} // not usable for us: rule 6 drops the peer
		if err := p.Capability(c, nilHandler()); err != nil {
			t.Fatal(err)
		}
		if err := p.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return p
	}
	ghost := peer("ghost", "lab")
	_ = peer("stranger", "other")
	// One scan each: ours sees both peers (discovered, view-dropped); ghost sees us.
	if _, err := a.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := ghost.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range []AgentID{"ghost", "stranger"} {
		if _, in := a.Agmen()[id]; in {
			t.Fatalf("%s is in the view, but rule 6 must drop it (no usable capability, no commands)", id)
		}
	}

	t.Run("a rule-6-dropped peer with a shared namespace is not refused with 106", func(t *testing.T) {
		out, err := ghost.Request(ctx, "agent", "echo", map[string]any{"x": 1}, RequestOptions{})
		if err != nil {
			t.Fatalf("the request from the rule-6-dropped peer: %v", err)
		}
		if out.Response == nil {
			t.Fatalf("no response: %+v", out)
		}
		if out.Response.Error {
			var er ErrorResult
			_ = json.Unmarshal(out.Response.Result, &er)
			t.Fatalf("the request was refused (106 must pass for a shared namespace): %+v", er)
		}
		// Named outcome: the next check after 106 passes, so the work runs and the answer is a
		// success — not 106, not any other code.
	})

	t.Run("a rule-6-dropped peer without a shared namespace is refused with 106", func(t *testing.T) {
		// Stranger cannot Request us (we are not in its view: no shared namespace), so the
		// request lands the way the protocol says: a file in our inbox.
		rid := newULID(time.Now())
		now := time.Now()
		body := RequestBody{TS: now.Unix(), Nonce: newNonce(), Signature: nil, Name: "echo", Parameters: json.RawMessage(`{}`), Timeout: 0, Attachments: []string{}}
		rawBody, _ := marshalJSON(body)
		reqFile := RequestFile{
			Header:  Header{RID: rid, Src: "stranger", Dst: "agent", Datetime: formatISO(now), Type: TypeRequest, ActioVersion: "1.0"},
			Request: rawBody,
		}
		rawFile, _ := marshalJSON(reqFile)
		reqPath := filepath.Join(root, "agent", "inbox", string(rid)+".json")
		if err := os.WriteFile(reqPath, rawFile, 0o644); err != nil {
			t.Fatal(err)
		}
		resPath := filepath.Join(root, "agent", "inbox", string(rid)+".res.json")
		deadline := time.Now().Add(5 * time.Second) // named bound: the 106 answer is written at A0
		var raw []byte
		var err error
		for {
			raw, err = os.ReadFile(resPath)
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("no response for the stranger's request within 5s: %v", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		var f ResponseFile
		if err := json.Unmarshal(raw, &f); err != nil {
			t.Fatal(err)
		}
		var b ResponseBody
		if err := json.Unmarshal(f.Response, &b); err != nil {
			t.Fatal(err)
		}
		if !b.Error {
			t.Fatal("the request was accepted: with the callable view the peer has no spec and 106 is not made — the hook must read the discovered spec")
		}
		var er ErrorResult
		if err := json.Unmarshal(b.Result, &er); err != nil {
			t.Fatal(err)
		}
		if er.Code == nil || *er.Code != CodeNamespaceMismatch {
			t.Fatalf("want code 106 (namespace_mismatch against the discovered spec), got %+v", er)
		}
		if !strings.Contains(er.Msg, "namespace_mismatch") {
			t.Fatalf("the 106 message is not namespace_mismatch: %q", er.Msg)
		}
	})
}

func TestRecvCode107CapacityExceeded(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	cap := echoCap()
	cap.Actio.MaxParallel = 1
	release := make(chan struct{})
	tt.registerCap(cap, func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		<-release // hold the single slot
		return map[string]any{}, nil
	})
	tt.start()
	first := tt.newRID()
	tt.writeRequest(t, first, "echo", json.RawMessage(`{}`), 0)
	tt.waitForBusy(t, 3*time.Second) // the first work is running
	second := tt.newRID()
	tt.writeRequest(t, second, "echo", json.RawMessage(`{}`), 0)
	b := tt.readResponse(t, second)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeCapacityExceeded {
		t.Fatalf("want code 107, got %+v", er)
	}
	if tt.calls() != 1 {
		t.Fatalf("the handler ran %d times, want 1 (only the first request)", tt.calls())
	}
	close(release)
}

func TestRecvCode108RequestExpired(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	rid := tt.newRID()
	// ts + timeout is already in the past when the receiver picks it up.
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 10)
	tt.setNow(tt.now().Add(11 * time.Second))
	b := tt.readResponse(t, rid)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeRequestExpired {
		t.Fatalf("want code 108, got %+v", er)
	}
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0", tt.calls())
	}
}

func nilHandler() CapabilityHandler {
	return func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		return map[string]any{}, nil
	}
}

// writeRequestWithAttachments writes a valid request envelope for the capability name into the inbox,
// listing the given forum-relative attachment names. It is the raw-envelope shape the 109 tests need: a fixture
// that must not cooperate with the 109 rule it tests (the requestor is not involved).
func (tt *recvTest) writeRequestWithAttachments(t *testing.T, rid RID, name string, params json.RawMessage, attachments []string) {
	t.Helper()
	now := tt.now()
	body := RequestBody{
		TS: now.Unix(), Nonce: newNonce(), Signature: nil,
		Name: name, Parameters: params, Timeout: 0, Attachments: attachments,
	}
	raw, _ := marshalJSON(body)
	file := RequestFile{
		Header:  Header{RID: rid, Src: "peer", Dst: "agent", Datetime: formatISO(now), Type: TypeRequest, ActioVersion: "1.0"},
		Request: raw,
	}
	path := filepath.Join(tt.st.folders.inbox, string(rid)+".json")
	if err := tt.st.files.writeJSONAtomic(path, file, tt.st.folders.agent); err != nil {
		t.Fatal(err)
	}
}

// TestRecvCode109MissingAttachment (D-25): a raw request envelope that lists a request
// attachment which does not exist is rejected with code 109 before any work starts, and the handler is
// never called. The fixture is a raw envelope (the requestor is not involved): it must not cooperate
// with the rule it tests.
func TestRecvCode109MissingAttachment(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	rid := tt.newRID()
	tt.writeRequestWithAttachments(t, rid, "echo", json.RawMessage(`{}`), []string{string(rid) + ".req/missing.bin"})
	b := tt.readResponse(t, rid)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeAttachmentUnavailable {
		t.Fatalf("want code 109, got %+v", er)
	}
	if !strings.HasPrefix(er.Msg, "attachment_unavailable:") {
		t.Fatalf("want msg starting attachment_unavailable:, got %q", er.Msg)
	}
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0", tt.calls())
	}
}

// TestRecvCode109AttachmentEscapesForum (D-25, the containment rule): for each of the escape names, with a real
// file at the escaped target, and for a name that is a directory in the forum, the request is rejected
// with 109, the handler is not called, and nothing outside the forum is read or deleted (the escaped
// target still exists).
func TestRecvCode109AttachmentEscapesForum(t *testing.T) {
	escapes := []string{"../outside.txt", "a/../../x", "a//b", `a\b`}
	for _, name := range escapes {
		t.Run(name, func(t *testing.T) {
			tt := newRecvTest(t, 5*time.Second)
			tt.registerEcho()
			// A real file at the escaped target: proves the 109 is the C1 rejection, not a missing file.
			target := filepath.Join(tt.st.folders.forum, filepath.FromSlash(name))
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(target, []byte("outside"), 0o644); err != nil {
				t.Fatal(err)
			}
			tt.start()
			rid := tt.newRID()
			tt.writeRequestWithAttachments(t, rid, "echo", json.RawMessage(`{}`), []string{name})
			b := tt.readResponse(t, rid)
			er := tt.errorResult(t, b)
			if !b.Error || er.Code == nil || *er.Code != CodeAttachmentUnavailable {
				t.Fatalf("want code 109 for %q, got %+v", name, er)
			}
			if tt.calls() != 0 {
				t.Fatalf("the handler ran %d times for %q, want 0", tt.calls(), name)
			}
			// Nothing outside the forum is read or deleted: the escaped target still exists.
			if _, err := os.Stat(target); err != nil {
				t.Fatalf("the escaped target %q was read or deleted: %v", target, err)
			}
		})
	}
	// A name that is a directory in the forum: C1 passes, the file check rejects it (a directory is not
	// a regular file).
	t.Run("directory in forum", func(t *testing.T) {
		tt := newRecvTest(t, 5*time.Second)
		tt.registerEcho()
		dirName := "somedir"
		if err := os.MkdirAll(filepath.Join(tt.st.folders.forum, dirName), 0o755); err != nil {
			t.Fatal(err)
		}
		tt.start()
		rid := tt.newRID()
		tt.writeRequestWithAttachments(t, rid, "echo", json.RawMessage(`{}`), []string{dirName})
		b := tt.readResponse(t, rid)
		er := tt.errorResult(t, b)
		if !b.Error || er.Code == nil || *er.Code != CodeAttachmentUnavailable {
			t.Fatalf("want code 109 for a directory, got %+v", er)
		}
		if tt.calls() != 0 {
			t.Fatalf("the handler ran %d times for a directory, want 0", tt.calls())
		}
	})
}

// TestRecvCode109PendingRequestAfterRequestorGaveUp (the 109 check and the containment rule, the pending path): a <rid>.json
// that lists <rid>.req/gone.bin is already in the inbox when the receiver starts, and there is no
// forum folder. The requestor has already given up — the fixture is a raw envelope written
// directly, with no requestor involved. The receiver picks the request up at start and rejects it
// with 109; the handler is never called.
func TestRecvCode109PendingRequestAfterRequestorGaveUp(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	rid := tt.newRID()
	tt.writeRequestWithAttachments(t, rid, "echo", json.RawMessage(`{}`), []string{string(rid) + ".req/gone.bin"})
	// The requestor that gave up deleted its forum folder: remove the (empty) harness one so the
	// fixture matches the scenario — the file is gone and so is the folder that held it.
	if err := os.Remove(tt.st.folders.forum); err != nil {
		t.Fatal(err)
	}
	tt.start()
	b := tt.readResponse(t, rid)
	er := tt.errorResult(t, b)
	if !b.Error || er.Code == nil || *er.Code != CodeAttachmentUnavailable {
		t.Fatalf("want code 109 for the pending request, got %+v", er)
	}
	if !strings.HasPrefix(er.Msg, "attachment_unavailable:") {
		t.Fatalf("want msg starting attachment_unavailable:, got %q", er.Msg)
	}
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0", tt.calls())
	}
}

// --- the normal exchange and the response-once rules ---------------------------

func TestRecvNormalExchangeConfirmed(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{"x":1}`), 0)
	b := tt.readResponse(t, rid)
	if b.Error || b.Cancellation {
		t.Fatalf("the response is an error/cancellation: %+v", b)
	}
	var result map[string]any
	if err := json.Unmarshal(b.Result, &result); err != nil || result["x"] != float64(1) {
		t.Fatalf("the result is not the echoed parameters: %v", b.Result)
	}
	tt.writeConfirmation(t, rid)
	tt.waitForInreqLines(t, 1, 3*time.Second)
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("want one inreq line, got %d", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	if env.FinalStatus != FinalConfirmed {
		t.Fatalf("final status = %q, want %q", env.FinalStatus, FinalConfirmed)
	}
	if isJSONNull(env.Req) || isJSONNull(env.Res) || isJSONNull(env.Con) || !isJSONNull(env.Can) {
		t.Fatalf("the envelopes are wrong: %+v", env)
	}
}

func TestRecvNoDoubleAnswerHeaderMismatch(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	first := tt.readResponse(t, rid) // the receiver's own response (written once)
	// A .res whose rid matches but whose header does not (a different src): D-11, ignored.
	now := tt.now()
	body := ResponseBody{TS: now.Unix(), Nonce: newNonce(), Signature: nil, Error: false, Result: json.RawMessage(`{}`), Attachments: []string{}}
	rawBody, _ := marshalJSON(body)
	intruder := ResponseFile{
		Header:   Header{RID: rid, Src: "someone-else", Dst: "agent", Datetime: formatISO(now), Type: TypeRequest, ActioVersion: "1.0"},
		Response: rawBody,
	}
	rawFile, _ := marshalJSON(intruder)
	if err := tt.st.files.writeBytesAtomic(tt.resPath(rid), rawFile, tt.st.folders.agent); err != nil {
		t.Fatal(err)
	}
	// The intruder is ignored (D-11); the exchange archives on the confirmation with its OWN
	// response (the first one), not the intruder's.
	tt.writeConfirmation(t, rid)
	tt.waitForInreqLines(t, 1, 3*time.Second)
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("want one inreq line, got %d", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	var res ResponseFile
	if err := json.Unmarshal(env.Res, &res); err != nil {
		t.Fatal(err)
	}
	var resBody ResponseBody
	if err := json.Unmarshal(res.Response, &resBody); err != nil {
		t.Fatal(err)
	}
	if resBody.Nonce != first.Nonce {
		t.Fatalf("the intruder response was used (nonce %q -> %q): the header-mismatched .res was not ignored", first.Nonce, resBody.Nonce)
	}
}

func TestRecvSecondResponseNotWritten(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	rid := tt.newRID()
	hdr := Header{RID: rid, Src: "peer", Dst: "agent", Datetime: formatISO(tt.now()), Type: TypeRequest, ActioVersion: "1.0"}
	// A response already present: a second writeResponse for the same exchange is a no-op.
	ex := &exchange{rid: rid, header: hdr, phase: phaseResponded, res: &ResponseFile{Header: hdr}}
	tt.r.exchanges[rid] = ex
	before := []byte("the single response")
	if err := os.WriteFile(tt.resPath(rid), before, 0o644); err != nil {
		t.Fatal(err)
	}
	tt.r.writeResponse(ex, responseOpts{result: json.RawMessage(`{"x":2}`), attachments: []string{}})
	after, _ := os.ReadFile(tt.resPath(rid))
	if string(after) != string(before) {
		t.Fatalf("a second response was written: %q", after)
	}
}

// --- the confirmation wait ------------------------------------------------------

func TestRecvConfirmationTimeoutCompletes(t *testing.T) {
	tt := newRecvTest(t, 200*time.Millisecond) // a short confirmation timeout
	tt.registerEcho()
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	tt.readResponse(t, rid)
	// No confirmation: the archive happens on the timeout, as completed.
	tt.waitForInreqLines(t, 1, 3*time.Second)
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("want one inreq line, got %d", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	if env.FinalStatus != FinalCompleted {
		t.Fatalf("final status = %q, want %q", env.FinalStatus, FinalCompleted)
	}
	if !isJSONNull(env.Con) {
		t.Fatalf("the confirmation was recorded though it never arrived: %+v", env.Con)
	}
}

// --- cancellation and panic -----------------------------------------------------

func TestRecvCancellationDuringWork(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			return map[string]any{}, nil
		}
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	tt.waitForBusy(t, 3*time.Second) // the work is running
	now := tt.now()
	canBody := CancellationBody{TS: now.Unix(), Nonce: newNonce(), Signature: nil, Name: "echo", Force: false}
	rawCan, _ := marshalJSON(canBody)
	canFile := CancellationFile{
		Header:       Header{RID: rid, Src: "peer", Dst: "agent", Datetime: formatISO(now), Type: TypeRequest, ActioVersion: "1.0"},
		Cancellation: rawCan,
	}
	canPath := filepath.Join(tt.st.folders.inbox, string(rid)+".can.json")
	if err := tt.st.files.writeJSONAtomic(canPath, canFile, tt.st.folders.agent); err != nil {
		t.Fatal(err)
	}
	b := tt.readResponse(t, rid)
	if !b.Cancellation || b.Error {
		t.Fatalf("want a cancellation response, got %+v", b)
	}
	tt.writeConfirmation(t, rid)
	tt.waitForInreqLines(t, 1, 3*time.Second)
	var env ExchangeEnvelopes
	if err := json.Unmarshal(tt.inreqLines(t)[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	if env.FinalStatus != FinalCancelled {
		t.Fatalf("final status = %q, want %q", env.FinalStatus, FinalCancelled)
	}
}

func TestRecvHandlerPanicAnsweredAsFailure(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		panic("the handler exploded")
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	b := tt.readResponse(t, rid)
	if !b.Error {
		t.Fatalf("want an error response, got %+v", b)
	}
	er := tt.errorResult(t, b)
	if er.Code != nil {
		t.Fatalf("a panic has no protocol code, got %d", *er.Code)
	}
	if er.Msg == "" {
		t.Fatal("the error message is empty")
	}
	// The loop survived: a later request for a second, healthy capability is still served.
	rid2 := tt.newRID()
	second := echoCap()
	second.Name = "ok"
	tt.registerCap(second, nilHandler())
	tt.writeRequest(t, rid2, "ok", json.RawMessage(`{"ok":true}`), 0)
	if b2 := tt.readResponse(t, rid2); b2.Error {
		t.Fatalf("the loop did not survive the panic: %+v", b2)
	}
}

// --- stop ----------------------------------------------------------------------

func TestRecvStopAnswers300WithinGrace(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	release := make(chan struct{})
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		select {
		case <-release:
			return map[string]any{"done": true}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	tt.waitForBusy(t, 3*time.Second)
	// The work is released from a state (closed right away), not the wall clock: it settles on
	// the normal path or in the stop's grace drain; both answer it with its real result, not 300.
	close(release)
	if err := tt.r.stop(false, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	// The stop archives the exchange: the response is in the diarium, not on disk.
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("want one inreq line, got %d", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	var res ResponseFile
	if err := json.Unmarshal(env.Res, &res); err != nil {
		t.Fatal(err)
	}
	var resBody ResponseBody
	if err := json.Unmarshal(res.Response, &resBody); err != nil {
		t.Fatal(err)
	}
	if resBody.Error {
		t.Fatalf("the work finished in the grace, want its result, got an error: %+v", resBody)
	}
	var result map[string]any
	_ = json.Unmarshal(resBody.Result, &result)
	if result["done"] != true {
		t.Fatalf("the response is not the work's result: %v", resBody.Result)
	}
}

func TestRecvStopForceAnswers300(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		<-ctx.Done() // never finishes on its own
		return nil, ctx.Err()
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	tt.waitForBusy(t, 3*time.Second)
	if err := tt.r.stop(true, 0); err != nil {
		t.Fatal(err)
	}
	tt.waitForInreqLines(t, 1, 3*time.Second) // the stop archives the exchange
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("want one inreq line, got %d", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	var res ResponseFile
	if err := json.Unmarshal(env.Res, &res); err != nil {
		t.Fatal(err)
	}
	var resBody ResponseBody
	if err := json.Unmarshal(res.Response, &resBody); err != nil {
		t.Fatal(err)
	}
	var er ErrorResult
	if err := json.Unmarshal(resBody.Result, &er); err != nil {
		t.Fatal(err)
	}
	if !resBody.Error || er.Code == nil || *er.Code != CodeAgentStopping {
		t.Fatalf("want code 300, got %+v", er)
	}
}

// --- the counters under a concurrent read --------------------------------------

func TestRecvBusyAndCapabilityStatusConcurrent(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	started := make(chan struct{})
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		close(started)
		<-ctx.Done() // hold the slot until the test stops
		return nil, ctx.Err()
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatalf("the handler never started within 5s (bound: the test's own cooperation)")
	}
	// Read busy() and capabilityStatus() from this goroutine while the loop runs the work.
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Go(func() {
			_ = tt.r.busy()
			_ = tt.r.capabilityStatus()
		})
	}
	wg.Wait()
	if !tt.r.busy() {
		t.Fatal("busy() is false while a request is running")
	}
	st := tt.r.capabilityStatus()
	if len(st) != 1 || st[0].Name != "echo" || st[0].Running != 1 {
		t.Fatalf("capabilityStatus = %+v, want echo running=1", st)
	}
	_ = tt.r.stop(true, 0)
}

// --- malformed files and the folder loss ---------------------------------------

func TestRecvMalformedInboxFileIgnored(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	badPath := filepath.Join(tt.st.folders.inbox, "not-a-rid.json")
	if err := os.WriteFile(badPath, []byte(`{ "this": "is not an envelope" }`), 0o644); err != nil {
		t.Fatal(err)
	}
	tt.hasEvent(t, 3*time.Second, func(e Event) bool {
		ig, ok := e.(IgnoredEvent)
		return ok && ig.Path == badPath && ig.Reason != ""
	})
	// The loop kept going: a real request is still served.
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	if b := tt.readResponse(t, rid); b.Error {
		t.Fatalf("the loop did not keep going: %+v", b)
	}
}

// --- lost inbox: the loop stays, the stop settles ---------------------------------

// A lost empty inbox must not crash the loop: 60 runs, no panic, the loss is a LogEvent (D-22),
// and the stop still settles.
func TestRecvInboxRemovedEmptyNoCrash(t *testing.T) {
	for i := 0; i < 60; i++ {
		tt := newRecvTest(t, 5*time.Second)
		tt.registerEcho()
		tt.start()
		inbox := tt.st.folders.inbox
		if err := os.Rename(inbox, inbox+".gone"); err != nil {
			t.Fatal(err)
		}
		// The loss is a LogEvent, and the loop is still up (it does not end on a loss).
		tt.hasEvent(t, 3*time.Second, func(e Event) bool {
			le, ok := e.(LogEvent)
			return ok && strings.HasPrefix(le.Message, "watch lost "+inbox+":")
		})
		// The loop is alive: a stop runs the settle path and returns.
		if err := tt.r.stop(true, 0); err != nil {
			t.Fatalf("run %d: stop after an empty-inbox loss: %v", i, err)
		}
		tt.waitForSettled(t, 5*time.Second)
	}
}

// A lost inbox with files in it must not crash the loop. The scan's failure can win the race with the
// loss, which once ended in a nil dereference in the loop; a bounded number of runs, a named bound,
// no dependence on the scheduler.
const inboxLossFileRuns = 200

func TestRecvInboxRemovedWithFilesNoCrash(t *testing.T) {
	for i := 0; i < inboxLossFileRuns; i++ {
		tt := newRecvTest(t, 5*time.Second)
		tt.registerEcho()
		tt.start()
		inbox := tt.st.folders.inbox
		// Junk that is not an envelope: the loss must not trip on it.
		if err := os.WriteFile(filepath.Join(inbox, "junk.json"), []byte("not json"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(inbox, inbox+".gone"); err != nil {
			t.Fatal(err)
		}
		tt.hasEvent(t, 3*time.Second, func(e Event) bool {
			le, ok := e.(LogEvent)
			return ok && strings.HasPrefix(le.Message, "watch lost "+inbox+":")
		})
		if err := tt.r.stop(true, 0); err != nil {
			t.Fatalf("run %d: stop after a with-files-inbox loss: %v", i, err)
		}
		tt.waitForSettled(t, 5*time.Second)
	}
}

// After a loss, a Stop(Force) cancels the running handler and settles the exchange: the work is
// cancelled, and the exchange is left unsettled (the 300 answer cannot be written to a lost inbox,
// and the protocol has no `dropped` for a request).
func TestRecvInboxLostStopForceSettles(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		<-ctx.Done() // the handler blocks until the stop cancels it
		return nil, ctx.Err()
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	tt.waitForBusy(t, 3*time.Second)
	inbox := tt.st.folders.inbox
	if err := os.Rename(inbox, inbox+".gone"); err != nil {
		t.Fatal(err)
	}
	tt.hasEvent(t, 3*time.Second, func(e Event) bool {
		le, ok := e.(LogEvent)
		return ok && strings.HasPrefix(le.Message, "watch lost "+inbox+":")
	})
	// The loss does not stop the agent: a Stop(Force) is what settles the work.
	if err := tt.r.stop(true, 0); err != nil {
		t.Fatalf("stop after the loss: %v", err)
	}
	// The loop is observably settled (a bounded wait, not an unbounded signal): performStop ran and
	// the loop ended. If it never ran, this fails fast with a named message, not a hang.
	tt.waitForSettled(t, 5*time.Second)
	// Unsettled must not mean leaked: the exchange left the working set (it is no longer tracked),
	// and no goroutine keeps waiting on it (the loop ended, so the cancelled handler has returned).
	if len(tt.r.exchanges) != 0 {
		t.Fatalf("the unsettled exchange is still in the working set: %d tracked", len(tt.r.exchanges))
	}
	// The exchange is left unsettled: the protocol has no `dropped` for a request, so the diarium
	// holds no final_status line for the rid, and no inreq event carries `dropped`.
	ins := tt.inreqLines(t)
	if len(ins) != 0 {
		t.Fatalf("the inreq diarium has %d lines, want 0: a request whose answer was not written stays out of the archive", len(ins))
	}
	for _, l := range ins {
		var env ExchangeEnvelopes
		if err := json.Unmarshal(l.EventData, &env); err != nil {
			t.Fatalf("unmarshal the inreq event_data: %v", err)
		}
		if env.FinalStatus == FinalDropped {
			t.Fatalf("an inreq event carries final_status %q: a request is never dropped", env.FinalStatus)
		}
	}
	// Exactly one log line, naming the rid and why it has no answer.
	if n := countLogLinesNaming(t, tt, rid); n != 1 {
		t.Fatalf("the diarium has %d log lines naming the rid %s, want exactly 1", n, rid)
	}
}

// A second stop that enters during the first stop's drain must not race and must not settle
// anything twice. The race: stop() read r.inbox while performStop() wrote
// r.inbox = nil. The started flag removes the read; this pins that two concurrent stops settle the
// exchange once. Run under -race.
func TestRecvStopAfterLossSettlesOnce(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	tt.waitForBusy(t, 3*time.Second)
	inbox := tt.st.folders.inbox
	if err := os.Rename(inbox, inbox+".gone"); err != nil {
		t.Fatal(err)
	}
	// Two concurrent stops: the first runs the settle path, the second takes the done branch.
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Go(func() { errs <- tt.r.stop(true, 0) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("a concurrent stop errored: %v", err)
		}
	}
	tt.waitForSettled(t, 5*time.Second)
	// Settled exactly once: no inreq line (a request is never dropped), and exactly one log line
	// naming the rid (the D-5 guard writes it once, not per stop).
	ins := tt.inreqLines(t)
	if len(ins) != 0 {
		t.Fatalf("the inreq diarium has %d lines, want 0: a request whose answer was not written stays out of the archive", len(ins))
	}
	if n := countLogLinesNaming(t, tt, rid); n != 1 {
		t.Fatalf("the diarium has %d log lines naming the rid %s, want exactly 1 (settled once)", n, rid)
	}
}

// A command that is not accepted (D4) is archived as `dropped`: that is the one legal use of the
// status. A request is never dropped (it stays unsettled), but a command is.
func TestRecvDroppedCommandArchivesDropped(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.start()
	rid := tt.newRID()
	// An unknown command from the listed source: dropped at D4.
	tt.writeCommand(t, rid, "nosuchcmd", json.RawMessage(`{}`))
	// The command is archived: its file is deleted and the diarium holds an inreq line.
	tt.waitForInreqLines(t, 1, 3*time.Second)
	ins := tt.inreqLines(t)
	if len(ins) != 1 {
		t.Fatalf("the inreq diarium has %d lines, want 1 (the dropped command)", len(ins))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(ins[0].EventData, &env); err != nil {
		t.Fatalf("unmarshal the inreq event_data: %v", err)
	}
	if env.FinalStatus != FinalDropped {
		t.Fatalf("the dropped command has final_status %q, want %q", env.FinalStatus, FinalDropped)
	}
}

// 6.11 (protocol: "Commands (type=\"cmd\") only use the request file and cannot be
// cancelled"): a .can.json with a running custom command's rid changes nothing. The command's rid
// is not a tracked exchange, so the cancellation is parked as a deferred envelope and never
// applied: no .res.json is written (a command is never answered), the handler's ctx is not
// cancelled, and the command archives completed with its request envelope alone.
func TestRecvCommandCannotBeCancelled(t *testing.T) {
	const workDuration = time.Second // the handler's run, measured when the ctx stays uncancelled
	tt := newRecvTest(t, 5*time.Second)
	started := make(chan struct{})
	finished := make(chan struct{})
	var ctxErrAtFinish atomic.Value // string: the handler's ctx.Err() at finish; "" = never cancelled
	if err := tt.r.registerCommand("slowcmd", func(ctx context.Context, params json.RawMessage, cmd *CommandContext) error {
		close(started)
		select {
		case <-ctx.Done():
		case <-time.After(workDuration):
		}
		if e := ctx.Err(); e == nil {
			ctxErrAtFinish.Store("")
		} else {
			ctxErrAtFinish.Store(e.Error())
		}
		close(finished)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	tt.start()
	rid := tt.newRID()
	tt.writeCommand(t, rid, "slowcmd", json.RawMessage(`{}`))
	select {
	case <-started:
	case <-time.After(3 * time.Second): // named bound: the handler is running
		t.Fatal("the command handler did not start")
	}
	now := tt.now()
	canBody := CancellationBody{TS: now.Unix(), Nonce: newNonce(), Signature: nil, Name: "slowcmd", Force: false}
	rawCan, _ := marshalJSON(canBody)
	canFile := CancellationFile{
		Header:       Header{RID: rid, Src: "peer", Dst: "agent", Datetime: formatISO(now), Type: TypeRequest, ActioVersion: "1.0"},
		Cancellation: rawCan,
	}
	if err := tt.st.files.writeJSONAtomic(filepath.Join(tt.st.folders.inbox, string(rid)+".can.json"), canFile, tt.st.folders.agent); err != nil {
		t.Fatal(err)
	}
	// (c) the command archives completed: one inreq line, the command envelope alone.
	tt.waitForInreqLines(t, 1, 5*time.Second)
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("the inreq diarium has %d lines, want 1 (the command)", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	if env.FinalStatus != FinalCompleted {
		t.Fatalf("final_status = %q, want %q (a command cannot be cancelled)", env.FinalStatus, FinalCompleted)
	}
	if len(env.Req) == 0 || string(env.Req) == "null" {
		t.Fatal("the inreq line has no request envelope")
	}
	if !isJSONNull(env.Can) || !isJSONNull(env.Res) || !isJSONNull(env.Con) {
		t.Fatalf("the command archive carries envelopes it must not: can=%v res=%v con=%v", env.Can, env.Res, env.Con)
	}
	// (b) the handler ran to the end of its work, and its ctx was never cancelled.
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the command handler did not finish")
	}
	if got, _ := ctxErrAtFinish.Load().(string); got != "" {
		t.Fatalf("the command handler's ctx was cancelled by the .can.json: %v", got)
	}
	// (a) no .res.json ever appeared: a command is never answered.
	if _, err := os.Stat(tt.resPath(rid)); !os.IsNotExist(err) {
		t.Fatalf("a .res.json exists for the command: a command cannot be cancelled, and is never answered")
	}
}

// An inbox file whose bytes are not JSON uses the "malformed JSON: <parser error>" reason, not a
// schema message about a schema the file never reached. A JSON object that is not an envelope keeps
// the schema's words (E14).
func TestRecvMalformedJSONPrefix(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	inbox := tt.st.folders.inbox
	// Not JSON at all: the malformed JSON prefix.
	bad := filepath.Join(inbox, "01MALFORMED000000000000000001.json")
	if err := os.WriteFile(bad, []byte("this is not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	tt.hasEvent(t, 3*time.Second, func(e Event) bool {
		ig, ok := e.(IgnoredEvent)
		return ok && ig.Path == bad && strings.HasPrefix(ig.Reason, "malformed JSON:")
	})
	// A JSON object that is not an envelope: the schema's words, not the malformed JSON prefix.
	obj := filepath.Join(inbox, "01NOTENVELOPE000000000000000001.json")
	if err := os.WriteFile(obj, []byte(`{ "this": "is a json object, not an envelope" }`), 0o644); err != nil {
		t.Fatal(err)
	}
	tt.hasEvent(t, 3*time.Second, func(e Event) bool {
		ig, ok := e.(IgnoredEvent)
		return ok && ig.Path == obj && !strings.HasPrefix(ig.Reason, "malformed JSON:")
	})
}

// --- the diarium envelopes as exchanged, and the start state -------------------

// writeRawEnvelope writes one pre-built envelope file: the bytes land exactly as given.
func (tt *recvTest) writeRawEnvelope(t *testing.T, name string, raw []byte) {
	t.Helper()
	path := filepath.Join(tt.st.folders.inbox, name)
	if err := tt.st.files.writeBytesAtomic(path, raw, tt.st.folders.agent); err != nil {
		t.Fatal(err)
	}
}

// craftEnvelope builds one envelope file whose key order differs from the Go struct order (the
// body key first, the body keys reversed): a re-marshal of the decoded struct would not produce
// these bytes, so a diarium slot that equals them is the file's bytes as exchanged.
func craftEnvelope(rid RID, now time.Time, bodyKey, body string) []byte {
	return []byte(`{"` + bodyKey + `":` + body + `,"rid":"` + string(rid) + `","src":"peer","dst":"agent","datetime":"` + formatISO(now) + `","type":"req","actio_version":"1.0"}`)
}

func craftedRes(rid RID, now time.Time) []byte {
	return craftEnvelope(rid, now, "response", `{"attachments":[],"cancellation":false,"error":false,"nonce":"`+newNonce()+`","result":{},"signature":null,"ts":`+fmt.Sprint(now.Unix())+`}`)
}

func craftedCan(rid RID, now time.Time) []byte {
	return craftEnvelope(rid, now, "cancellation", `{"force":false,"name":"echo","nonce":"`+newNonce()+`","signature":null,"ts":`+fmt.Sprint(now.Unix())+`}`)
}

func craftedCon(rid RID, now time.Time) []byte {
	return craftEnvelope(rid, now, "confirmation", `{"nonce":"`+newNonce()+`","signature":null,"ts":`+fmt.Sprint(now.Unix())+`}`)
}

// TestRecvDiariumEnvelopesAsExchanged pins the as-exchanged rule on the normal path: the .con is
// delivered after the response, and the diarium must carry the confirmation and the response with
// the file's exact bytes (key order and all), not a re-marshal of the decoded structs.
func TestRecvDiariumEnvelopesAsExchanged(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	resRaw := tt.waitForFile(t, tt.resPath(rid), 3*time.Second) // the receiver's own response, as written
	conRaw := craftedCon(rid, tt.now())
	tt.writeRawEnvelope(t, string(rid)+".con.json", conRaw)
	tt.waitForInreqLines(t, 1, 3*time.Second)
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("want one inreq line, got %d", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	if env.FinalStatus != FinalConfirmed {
		t.Fatalf("final status = %q, want %q", env.FinalStatus, FinalConfirmed)
	}
	if !bytes.Equal(env.Con, conRaw) {
		t.Fatalf("the diarium con is not the file's bytes as exchanged:\n file: %s\n diarium: %s", conRaw, env.Con)
	}
	if !bytes.Equal(env.Res, resRaw) {
		t.Fatalf("the diarium res is not the file's bytes as exchanged:\n file: %s\n diarium: %s", resRaw, env.Res)
	}
	if !isJSONNull(env.Can) {
		t.Fatalf("the cancellation was recorded though it never arrived: %s", env.Can)
	}
}

// TestRecvArchiveInreqBeforeFileRemoval pins the A4 order (protocol *Archive*): by the moment the
// request file is removed from the inbox, the diarium already holds the rid's inreq line. A folder
// watch on the inbox observes the removal; at that moment the diarium is read and the line is
// required. A test that waits for the line and then checks the file is gone proves nothing: the
// assertion is about which comes first, so the diarium read happens when the removal is observed.
func TestRecvArchiveInreqBeforeFileRemoval(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()

	sub, err := tt.watch.subscribe(tt.st.folders.inbox)
	if err != nil {
		t.Fatal(err)
	}
	defer tt.watch.unsubscribe(sub)

	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	path := filepath.Join(tt.st.folders.inbox, string(rid)+".json")
	tt.waitForFile(t, tt.resPath(rid), 3*time.Second) // the receiver answered
	tt.writeConfirmation(t, rid)                      // triggers the archive

	// Observe the removal of <rid>.json and, at that moment, require the inreq line to be present.
	timeout := time.After(5 * time.Second)
	for {
		select {
		case <-sub.changed():
			// Look again: has the request file been removed?
			if _, err := os.Stat(path); err == nil {
				continue // still present
			} else if !os.IsNotExist(err) {
				t.Fatal(err)
			}
			// The removal is observed. The diarium must already hold the inreq line for this rid.
			if !tt.inreqHasRID(t, rid) {
				t.Fatalf("the inbox no longer holds %s.json, but the diarium has no inreq line for it: the inreq line must be appended before the files are removed", rid)
			}
			return
		case <-timeout:
			t.Fatalf("the request file %s.json was never removed within 5s", rid)
		}
	}
}

// inreqHasRID reports whether the diarium already holds an inreq line whose req envelope names rid.
func (tt *recvTest) inreqHasRID(t *testing.T, rid RID) bool {
	t.Helper()
	for _, l := range tt.inreqLines(t) {
		var env ExchangeEnvelopes
		if err := json.Unmarshal(l.EventData, &env); err != nil {
			continue
		}
		var req RequestFile
		if err := json.Unmarshal(env.Req, &req); err != nil {
			continue
		}
		if req.RID == rid {
			return true
		}
	}
	return false
}

// TestRecvRetrackKeepsEnvelopes is the D-4 retrack at start: a previous run left the response and
// the cancellation (no request file). The retracked exchange must archive with the files' bytes
// as exchanged — "null" in the diarium means the file was never written, not that we lost it.
func TestRecvRetrackKeepsEnvelopes(t *testing.T) {
	tt := newRecvTest(t, 300*time.Millisecond) // the archive lands on the confirmation timeout
	tt.registerEcho()
	rid := tt.newRID()
	resRaw := craftedRes(rid, tt.now())
	canRaw := craftedCan(rid, tt.now())
	tt.writeRawEnvelope(t, string(rid)+".res.json", resRaw)
	tt.writeRawEnvelope(t, string(rid)+".can.json", canRaw)
	tt.start()
	tt.waitForInreqLines(t, 1, 3*time.Second)
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("want one inreq line, got %d", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	if env.FinalStatus != FinalCancelled {
		t.Fatalf("final status = %q, want %q", env.FinalStatus, FinalCancelled)
	}
	if !bytes.Equal(env.Res, resRaw) {
		t.Fatalf("the diarium res is not the file's bytes as exchanged:\n file: %s\n diarium: %s", resRaw, env.Res)
	}
	if !bytes.Equal(env.Can, canRaw) {
		t.Fatalf("the diarium can is null or re-marshalled, want the file's bytes:\n file: %s\n diarium: %s", canRaw, env.Can)
	}
	if !isJSONNull(env.Req) || !isJSONNull(env.Con) {
		t.Fatalf("the absent envelopes must be null: req=%s con=%s", env.Req, env.Con)
	}
}

// TestRecvStaleResponseAtStartDoesNotRunWork is the start state a previous run can leave: the
// response of the rid and its request are both in the inbox. The work must not run (the exchange
// is already answered); the stale response is applied, the exchange archives, and nothing leaks.
func TestRecvStaleResponseAtStartDoesNotRunWork(t *testing.T) {
	tt := newRecvTest(t, 300*time.Millisecond) // the archive lands on the confirmation timeout
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		if _, err := call.PublishAttachment(DataAttachment("leak.bin", []byte("leak"))); err != nil {
			return nil, err
		}
		return map[string]any{}, nil
	})
	rid := tt.newRID()
	resRaw := craftedRes(rid, tt.now())
	tt.writeRawEnvelope(t, string(rid)+".res.json", resRaw)   // the previous run's answer
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0) // and its request
	tt.start()
	tt.waitForInreqLines(t, 1, 3*time.Second)
	if tt.calls() != 0 {
		t.Fatalf("the handler ran %d times, want 0: the exchange was already answered", tt.calls())
	}
	entries, err := os.ReadDir(tt.st.folders.forum)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("the work's attachments leaked in the forum: %d entries", len(entries))
	}
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("want one inreq line, got %d", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	if env.FinalStatus != FinalCompleted {
		t.Fatalf("final status = %q, want %q", env.FinalStatus, FinalCompleted)
	}
	if !bytes.Equal(env.Res, resRaw) {
		t.Fatalf("the diarium res is not the file's bytes as exchanged:\n file: %s\n diarium: %s", resRaw, env.Res)
	}
}

// TestRecvDeferredEnvelopeKeepsRaw pins the deferred path white-box: an envelope parked before its
// request is tracked must hand its file bytes (not a re-marshal) to the exchange.
func TestRecvDeferredEnvelopeKeepsRaw(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	rid := tt.newRID()
	hdr := Header{RID: rid, Src: "peer", Dst: "agent", Datetime: formatISO(tt.now()), Type: TypeRequest, ActioVersion: "1.0"}
	ex := &exchange{rid: rid, header: hdr, phase: phaseAccepting}
	tt.r.exchanges[rid] = ex
	canRaw := craftedCan(rid, tt.now())
	resRaw := craftedRes(rid, tt.now())
	can, err := validateCancellationFile(canRaw)
	if err != nil {
		t.Fatalf("the crafted cancellation is not valid: %v", err)
	}
	res, err := validateResponseFile(resRaw)
	if err != nil {
		t.Fatalf("the crafted response is not valid: %v", err)
	}
	tt.r.parkDeferred(rid, deferredEnv{kind: BodyCancellation, can: can, raw: canRaw})
	tt.r.parkDeferred(rid, deferredEnv{kind: BodyResponse, res: res, raw: resRaw})
	tt.r.drainDeferred(ex)
	if !bytes.Equal(ex.canRaw, canRaw) {
		t.Fatalf("the deferred can is not the file's bytes as exchanged:\n file: %s\n exchange: %s", canRaw, ex.canRaw)
	}
	if !bytes.Equal(ex.resRaw, resRaw) {
		t.Fatalf("the deferred res is not the file's bytes as exchanged:\n file: %s\n exchange: %s", resRaw, ex.resRaw)
	}
}

// Row 15.4: a request file that is ignored (it fails the schema) drops the envelopes deferred
// for its rid (D-15). A deferred .can is parked before the malformed .json arrives; when the
// .json is ignored, the deferred envelope is dropped — no working set, no answer written, a
// diarium line naming the drop — and a later file for the same rid starts fresh (it does not
// resurrect the dropped envelope). The neighbour TestRecvDeferredEnvelopeKeepsRaw pins the keep
// half (a tracked request drains its deferred envelopes); this pins the drop half.
func TestRecvIgnoredRequestDropsDeferred(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	rid := tt.newRID()
	// Park a deferred cancellation for the rid (it arrived before the request, lexical order).
	canRaw := craftedCan(rid, tt.now())
	can, err := validateCancellationFile(canRaw)
	if err != nil {
		t.Fatalf("the crafted cancellation is not valid: %v", err)
	}
	tt.r.parkDeferred(rid, deferredEnv{kind: BodyCancellation, can: can, raw: canRaw})
	if len(tt.r.deferred[rid]) != 1 {
		t.Fatalf("the deferred envelope was not parked: %d", len(tt.r.deferred[rid]))
	}
	// The malformed request file: a "request" body key, but the body's name fails the schema
	// (a space is not in the capabilityName pattern).
	bad := `{"request":{"ts":1,"nonce":"` + newNonce() + `","signature":null,"name":"my capability","parameters":null,"timeout":0,"attachments":[]},"rid":"` + string(rid) + `","src":"peer","dst":"agent","datetime":"` + formatISO(tt.now()) + `","type":"req","actio_version":"1.0"}`
	tt.writeRawEnvelope(t, string(rid)+".json", []byte(bad))
	// The ignore of the request file is the observable effect: wait for it with a named bound.
	tt.hasEvent(t, 5*time.Second, func(e Event) bool {
		ig, ok := e.(IgnoredEvent)
		return ok && strings.HasSuffix(ig.Path, string(rid)+".json") && ig.Reason != ""
	})
	// The deferred envelope is dropped: no longer in the deferred table.
	if got := len(tt.r.deferred[rid]); got != 0 {
		t.Errorf("the deferred envelope survived the ignore, want it dropped: %d left", got)
	}
	// No working set: the rid is not tracked as an exchange.
	if _, tracked := tt.r.exchanges[rid]; tracked {
		t.Errorf("the ignored request was tracked as an exchange, want no working set")
	}
	// No answer written: no .res.json in the inbox.
	if tt.st.files.exists(tt.resPath(rid)) {
		t.Errorf("an answer was written for an ignored request: %s", tt.resPath(rid))
	}
	// The diarium names the drop: an "ignored" line for the request file and a "deferred" line
	// for the dropped envelope, both naming the rid.
	lines := tt.logLines(t)
	var ignoredReq, deferredDrop bool
	for _, l := range lines {
		msg := string(l.EventData)
		if strings.Contains(msg, string(rid)+".json") && strings.Contains(msg, "ignored") {
			ignoredReq = true
		}
		if strings.Contains(msg, string(rid)) && strings.Contains(msg, "deferred") && strings.Contains(msg, "D-15") {
			deferredDrop = true
		}
	}
	if !ignoredReq {
		t.Errorf("the diarium has no \"ignored\" line naming the request file: %v", lines)
	}
	if !deferredDrop {
		t.Errorf("the diarium has no \"deferred\" drop line naming the rid: %v", lines)
	}
	// A later file for the same rid starts fresh: a valid request is tracked and answered without
	// the dropped .can (it is not resurrected).
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	if b := tt.readResponse(t, rid); b.Error {
		t.Fatalf("the later request for the same rid was not served: %+v", b)
	}
	ex, ok := tt.r.exchanges[rid]
	if !ok {
		t.Fatalf("the later request was not tracked")
	}
	if ex.can != nil {
		t.Errorf("the dropped deferred .can was resurrected onto the later exchange")
	}
}

// The response-side publish. Publishing ../x fails and writes nothing; the same name
// twice fails the second time and leaves the first file unchanged; a failing generator writes
// nothing; a local-file item publishes its bytes.
func TestRecvPublishAttachmentRules(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(tt *recvTest, t *testing.T)
	}{
		{
			name: "publishing ../x fails and writes nothing",
			run: func(tt *recvTest, t *testing.T) {
				tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
					if _, err := call.PublishAttachment(DataAttachment("../x", []byte("x"))); err == nil {
						t.Error("publishing ../x should have failed")
					}
					return map[string]any{}, nil
				})
				tt.writeRequest(t, tt.newRID(), "echo", json.RawMessage(`{}`), 0)
				tt.start()
				tt.waitForInreqLines(t, 1, 3*time.Second)
				entries, _ := os.ReadDir(tt.st.folders.forum)
				if len(entries) != 0 {
					t.Errorf("publishing ../x wrote to the forum: %v", entries)
				}
			},
		},
		{
			name: "the same name twice fails the second time and leaves the first file unchanged",
			run: func(tt *recvTest, t *testing.T) {
				tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
					published, err := call.PublishAttachment(DataAttachment("a.txt", []byte("first")))
					if err != nil {
						t.Errorf("first publish: %v", err)
						return map[string]any{}, nil
					}
					data, err := os.ReadFile(filepath.Join(tt.st.folders.forum, filepath.FromSlash(published)))
					if err != nil {
						t.Errorf("reading the first file: %v", err)
					} else if string(data) != "first" {
						t.Errorf("the first file has the wrong bytes: %q", string(data))
					}
					if _, err := call.PublishAttachment(DataAttachment("a.txt", []byte("second"))); err == nil {
						t.Error("second publish should have failed")
					}
					data, err = os.ReadFile(filepath.Join(tt.st.folders.forum, filepath.FromSlash(published)))
					if err != nil {
						t.Errorf("reading the first file after the second publish: %v", err)
					} else if string(data) != "first" {
						t.Errorf("the first file was changed by the second publish: %q", string(data))
					}
					return map[string]any{}, nil
				})
				tt.writeRequest(t, tt.newRID(), "echo", json.RawMessage(`{}`), 0)
				tt.start()
				tt.waitForInreqLines(t, 1, 3*time.Second)
			},
		},
		{
			name: "a failing generator writes nothing",
			run: func(tt *recvTest, t *testing.T) {
				tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
					if _, err := call.PublishAttachment(GeneratedAttachment("gen.txt", func(ctx context.Context) ([]byte, error) {
						return nil, errors.New("gen failed")
					})); err == nil {
						t.Error("the failing generator should have failed")
					}
					return map[string]any{}, nil
				})
				tt.writeRequest(t, tt.newRID(), "echo", json.RawMessage(`{}`), 0)
				tt.start()
				tt.waitForInreqLines(t, 1, 3*time.Second)
				entries, _ := os.ReadDir(tt.st.folders.forum)
				if len(entries) != 0 {
					t.Errorf("the failing generator wrote to the forum: %v", entries)
				}
			},
		},
		{
			name: "a local-file item publishes its bytes",
			run: func(tt *recvTest, t *testing.T) {
				src := filepath.Join(t.TempDir(), "local.txt")
				if err := os.WriteFile(src, []byte("local data"), 0o644); err != nil {
					t.Fatal(err)
				}
				tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
					published, err := call.PublishAttachment(FileAttachment(src))
					if err != nil {
						t.Errorf("publishing the local file: %v", err)
						return map[string]any{}, nil
					}
					data, err := os.ReadFile(filepath.Join(tt.st.folders.forum, filepath.FromSlash(published)))
					if err != nil {
						t.Errorf("reading the published file: %v", err)
					} else if string(data) != "local data" {
						t.Errorf("the published file has the wrong bytes: %q", string(data))
					}
					return map[string]any{}, nil
				})
				tt.writeRequest(t, tt.newRID(), "echo", json.RawMessage(`{}`), 0)
				tt.start()
				tt.waitForInreqLines(t, 1, 3*time.Second)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tt := newRecvTest(t, 300*time.Millisecond)
			tc.run(tt, t)
		})
	}
}

// TestRecvPublishAttachmentConcurrent: a handler that publishes from its own goroutines is a
// shape a user writes. Leg (a): eight names from eight goroutines — all eight publishes succeed and the
// response lists all eight (the list is what the unsynchronised append breaks). Leg (b): one name from
// two goroutines — exactly one publish succeeds and the other is refused (no silent overwrite), and the
// file keeps the winner's bytes.
func TestRecvPublishAttachmentConcurrent(t *testing.T) {
	// Leg (a): eight names from eight goroutines. All eight publishes succeed and the response lists all
	// eight. The response's attachment list is what (a) breaks, so assert it, not only the forum's count.
	t.Run("eight names from eight goroutines", func(t *testing.T) {
		tt := newRecvTest(t, 5*time.Second)
		tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					name := fmt.Sprintf("g%d.bin", i)
					if _, err := call.PublishAttachment(DataAttachment(name, []byte("payload-"+name))); err != nil {
						t.Errorf("publish %s: %v", name, err) // t.Errorf, not t.Fatalf, from the handler goroutine
					}
				}(i)
			}
			wg.Wait()
			return map[string]any{}, nil
		})
		tt.start()
		rid := tt.newRID()
		tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
		b := tt.readResponse(t, rid)
		if len(b.Attachments) != 8 {
			t.Fatalf("the response lists %d attachments, want 8: %v", len(b.Attachments), b.Attachments)
		}
		for i := 0; i < 8; i++ {
			want := string(rid) + ".res/g" + fmt.Sprintf("%d", i) + ".bin"
			if !slices.Contains(b.Attachments, want) {
				t.Fatalf("the response does not list %s: %v", want, b.Attachments)
			}
		}
	})
	// Leg (b): one name from two goroutines. Exactly one publish succeeds and the other is refused, and
	// the file keeps the winner's bytes. The successes are counted in the handler under a mutex and
	// asserted from the test goroutine.
	t.Run("one name from two goroutines", func(t *testing.T) {
		tt := newRecvTest(t, 5*time.Second)
		var successMu sync.Mutex
		successes := 0
		winner := -1 // the generator index of the publish that succeeded, recorded with the count
		tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
			var wg sync.WaitGroup
			for i := 0; i < 2; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					// A generator that takes 50 ms, so the two publishes overlap in the write phase.
					gen := GeneratedAttachment("shared.bin", func(ctx context.Context) ([]byte, error) {
						time.Sleep(50 * time.Millisecond)
						return []byte(fmt.Sprintf("writer-%d", i)), nil
					})
					if _, err := call.PublishAttachment(gen); err != nil {
						return // the refusal is expected for one of the two
					}
					successMu.Lock()
					successes++
					winner = i
					successMu.Unlock()
				}(i)
			}
			wg.Wait()
			return map[string]any{}, nil
		})
		tt.start()
		rid := tt.newRID()
		tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
		b := tt.readResponse(t, rid)
		if len(b.Attachments) != 1 {
			t.Fatalf("the response lists %d attachments for the shared name, want 1: %v", len(b.Attachments), b.Attachments)
		}
		successMu.Lock()
		defer successMu.Unlock()
		if successes != 1 {
			t.Fatalf("exactly one publish of the shared name should succeed, got %d (a silent overwrite)", successes)
		}
		// The file keeps the bytes of the writer whose publish succeeded — not merely one of the two
		// payloads. A refusal that still wrote its bytes would pass "writer-0 or writer-1"; it cannot
		// pass this.
		filePath := filepath.Join(tt.st.folders.forum, string(rid)+".res", "shared.bin")
		raw, err := os.ReadFile(filePath)
		if err != nil {
			t.Fatalf("the shared attachment file is missing: %v", err)
		}
		if want := fmt.Sprintf("writer-%d", winner); string(raw) != want {
			t.Fatalf("the file holds %q, want %q: the surviving bytes must be the succeeding writer's", string(raw), want)
		}
	})
}

// --- the envelope-file duty and the cancellation-response duty (no-row rules) ---

// Each envelope file is written once and never modified afterwards (the envelope file table's closing
// sentence). This row pins the response file: it is written by the receiver, then read by the requestor
// (picking up the answer), then the inbox is touched again (a second file lands and the watcher scans),
// then the confirmation arrives and the archive runs. None of those touches may change the bytes. The
// assertion is on content (a hash), not mtime: mtime is a scheduler/OS detail, content is the protocol's
// claim. Control: a mutant that rewrites the response path a second time with different bytes at the
// archive is caught by name here.
func TestRecvEnvelopeWrittenOnceNeverModified(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerEcho()
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{"x":1}`), 0)

	// The response is written: capture its bytes (the hash is the content's identity) and verify it
	// is a valid response (the control's mutant writes non-response bytes, which this catches).
	first := tt.waitForFile(t, tt.resPath(rid), 3*time.Second)
	var firstRes ResponseFile
	if err := json.Unmarshal(first, &firstRes); err != nil || firstRes.RID != rid {
		t.Fatalf("the response is not a valid ResponseFile for %s: %v", rid, err)
	}
	h1 := sha256.Sum256(first)

	// The requestor picks up the response (reads it): the bytes must be unchanged and still valid.
	second, err := os.ReadFile(tt.resPath(rid))
	if err != nil {
		t.Fatalf("the requestor cannot read the response: %v", err)
	}
	var secondRes ResponseFile
	if err := json.Unmarshal(second, &secondRes); err != nil || secondRes.RID != rid {
		t.Fatalf("the response is no longer a valid ResponseFile for %s after the requestor read it: %v", rid, err)
	}
	if h2 := sha256.Sum256(second); h1 != h2 {
		t.Fatalf("the response bytes changed when the requestor read them: written once, never modified")
	}

	// The folder is scanned for real: a second exchange is driven to its own response, which cannot
	// happen unless the watcher read this inbox after the first response was written. The wait observes
	// the condition the assertion is about (a scan of this folder happened), not an earlier side effect
	// of the same operation; a poll that exits on the first successful read would not have seen a scan
	// at all.
	rid2 := tt.newRID()
	tt.writeRequest(t, rid2, "echo", json.RawMessage(`{"x":2}`), 0)
	tt.readResponse(t, rid2)
	third, rerr := os.ReadFile(tt.resPath(rid))
	if rerr != nil {
		t.Fatalf("the response is gone after the folder was scanned: it must persist until the archive: %v", rerr)
	}
	var thirdRes ResponseFile
	if err := json.Unmarshal(third, &thirdRes); err != nil || thirdRes.RID != rid {
		t.Fatalf("the response is no longer a valid ResponseFile for %s after a scan: %v", rid, err)
	}
	if h3 := sha256.Sum256(third); h1 != h3 {
		t.Fatalf("the response bytes changed after a scan of the folder: written once, never modified")
	}

	// The confirmation arrives: the response bytes must be unchanged.
	tt.writeConfirmation(t, rid)
	fourth, err := os.ReadFile(tt.resPath(rid))
	if err != nil {
		t.Fatalf("the response is gone after the confirmation: %v", err)
	}
	var fourthRes ResponseFile
	if err := json.Unmarshal(fourth, &fourthRes); err != nil || fourthRes.RID != rid {
		t.Fatalf("the response is no longer a valid ResponseFile for %s after the confirmation: %v", rid, err)
	}
	if h4 := sha256.Sum256(fourth); h1 != h4 {
		t.Fatalf("the response bytes changed after the confirmation: written once, never modified")
	}

	// The archive runs: the files are deleted (not rewritten).
	tt.waitForInreqLines(t, 1, 3*time.Second)
	if _, err := os.Stat(tt.resPath(rid)); !os.IsNotExist(err) {
		t.Fatalf("the response file survived the archive: it must be deleted, not rewritten")
	}
}

// A cancellation response is only an acknowledgement of a requestor's cancellation: a receiver never
// sends one on its own (the stopping section). This row pins that a receiver which stops while a request
// it accepted is still being worked answers with the 300 error (agent_stopping), and that no envelope with
// "cancellation": true appears for that exchange (no .can.json was present). The absence is the rule: the
// 300 presence alone does not carry it. Control: a mutant that makes the stop path emit a cancellation
// response without a .can.json is caught by name here.
func TestRecvStopNeverSendsCancellationOnItsOwn(t *testing.T) {
	tt := newRecvTest(t, 5*time.Second)
	tt.registerCap(echoCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		<-ctx.Done() // never finishes on its own: the request is still being worked when the stop arrives
		return nil, ctx.Err()
	})
	tt.start()
	rid := tt.newRID()
	tt.writeRequest(t, rid, "echo", json.RawMessage(`{}`), 0)
	tt.waitForBusy(t, 3*time.Second)
	if err := tt.r.stop(true, 0); err != nil {
		t.Fatal(err)
	}
	tt.waitForInreqLines(t, 1, 3*time.Second) // the stop archives the exchange
	lines := tt.inreqLines(t)
	if len(lines) != 1 {
		t.Fatalf("want one inreq line, got %d", len(lines))
	}
	var env ExchangeEnvelopes
	if err := json.Unmarshal(lines[0].EventData, &env); err != nil {
		t.Fatal(err)
	}
	var res ResponseFile
	if err := json.Unmarshal(env.Res, &res); err != nil {
		t.Fatal(err)
	}
	var resBody ResponseBody
	if err := json.Unmarshal(res.Response, &resBody); err != nil {
		t.Fatal(err)
	}
	// Presence: the stop answers with the 300 error (agent_stopping).
	var er ErrorResult
	if err := json.Unmarshal(resBody.Result, &er); err != nil {
		t.Fatal(err)
	}
	if !resBody.Error || er.Code == nil || *er.Code != CodeAgentStopping {
		t.Fatalf("the stop must answer with the 300 error, got %+v", er)
	}
	// Absence (the rule): no cancellation response on its own. The receiver never sends one without a
	// .can.json, and no .can.json was present.
	if resBody.Cancellation {
		t.Fatalf("the stop emitted a cancellation response on its own: a receiver never sends one without a .can.json")
	}
	// No .can.json appeared for this exchange (no cancellation was requested by the requestor).
	if tt.st.files.exists(filepath.Join(tt.st.folders.inbox, string(rid)+".can.json")) {
		t.Fatalf("a .can.json appeared for this exchange: no cancellation was requested")
	}
}

// TestRecvCode109SymlinkEscapesForum (T17, D-25 revision 3, C4): a symlink inside forum that points
// outside forum is refused with 109. (a) leaf link out, (b) <rid>.req folder link out, (c) link
// inside forum (accepted), (e) `forum` itself is a symlink and a regular file under it is accepted:
// containment is measured against the resolved forum, not against the root. (d), the requestor's
// callback half, is TestRequestCallbackSkipsSymlinkOutOfForum. After every leg of (a)-(c),
// outside.txt still exists with SECRET. Controls: C-absent (the rule removed) reddens (a), (b) and
// (d) and leaves (c) and (e) green; M13 (a symlink refused at the leaf, the folders above never
// resolved) reddens (b) and (c) alone; M14 (`resolvedForum := forum`) reddens (e) alone.
func TestRecvCode109SymlinkEscapesForum(t *testing.T) {
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "outside.txt")
	os.WriteFile(outsideFile, []byte("SECRET"), 0o644)
	// (a) forum/<rid>.req/x.txt symlink to outside.txt: 109 naming x.txt, handler never called.
	t.Run("leaf link out", func(t *testing.T) {
		tt := newRecvTest(t, 5*time.Second)
		tt.registerEcho()
		rid := tt.newRID()
		reqDir := filepath.Join(tt.st.folders.forum, string(rid)+".req")
		os.MkdirAll(reqDir, 0o755)
		os.Symlink(outsideFile, filepath.Join(reqDir, "x.txt"))
		tt.start()
		tt.writeRequestWithAttachments(t, rid, "echo", json.RawMessage(`{}`), []string{string(rid) + ".req/x.txt"})
		b := tt.readResponse(t, rid)
		er := tt.errorResult(t, b)
		if !b.Error || er.Code == nil || *er.Code != CodeAttachmentUnavailable {
			t.Fatalf("want 109, got %+v", er)
		}
		if !strings.Contains(er.Msg, "x.txt") || tt.calls() != 0 {
			t.Fatalf("want msg naming x.txt and 0 calls, got %q and %d", er.Msg, tt.calls())
		}
		if d, e := os.ReadFile(outsideFile); e != nil || string(d) != "SECRET" {
			t.Fatalf("outside.txt modified: %v %q", e, d)
		}
	})
	// (b) forum/<rid>.req itself is a symlink to the outside folder holding x.txt: 109.
	t.Run("rid.req folder link out", func(t *testing.T) {
		tt := newRecvTest(t, 5*time.Second)
		tt.registerEcho()
		rid := tt.newRID()
		os.WriteFile(filepath.Join(outsideDir, "x.txt"), []byte("X"), 0o644)
		os.Symlink(outsideDir, filepath.Join(tt.st.folders.forum, string(rid)+".req"))
		tt.start()
		tt.writeRequestWithAttachments(t, rid, "echo", json.RawMessage(`{}`), []string{string(rid) + ".req/x.txt"})
		b := tt.readResponse(t, rid)
		er := tt.errorResult(t, b)
		if !b.Error || er.Code == nil || *er.Code != CodeAttachmentUnavailable || tt.calls() != 0 {
			t.Fatalf("want 109 and 0 calls, got %+v and %d", er, tt.calls())
		}
		if d, e := os.ReadFile(outsideFile); e != nil || string(d) != "SECRET" {
			t.Fatalf("outside.txt modified: %v %q", e, d)
		}
	})
	// (c) link points at forum/other/y.txt (inside forum): accepted, handler reads y.txt's bytes.
	t.Run("link inside forum accepted", func(t *testing.T) {
		tt := newRecvTest(t, 5*time.Second)
		tt.registerCap(echoCap(), func(_ context.Context, _ json.RawMessage, c *CallContext) (any, error) {
			if len(c.AttachmentPaths) != 1 {
				return nil, fmt.Errorf("want 1 path, got %d", len(c.AttachmentPaths))
			}
			d, e := os.ReadFile(c.AttachmentPaths[0])
			return string(d), e
		})
		rid := tt.newRID()
		otherDir := filepath.Join(tt.st.folders.forum, "other")
		os.MkdirAll(otherDir, 0o755)
		y := []byte("Y-CONTENT")
		os.WriteFile(filepath.Join(otherDir, "y.txt"), y, 0o644)
		reqDir := filepath.Join(tt.st.folders.forum, string(rid)+".req")
		os.MkdirAll(reqDir, 0o755)
		os.Symlink(filepath.Join(otherDir, "y.txt"), filepath.Join(reqDir, "x.txt"))
		tt.start()
		tt.writeRequestWithAttachments(t, rid, "echo", json.RawMessage(`{}`), []string{string(rid) + ".req/x.txt"})
		b := tt.readResponse(t, rid)
		if b.Error || tt.calls() != 1 {
			t.Fatalf("want accepted with 1 call, got %+v and %d", b, tt.calls())
		}
		var result string
		json.Unmarshal(b.Result, &result)
		if result != string(y) {
			t.Fatalf("want %q, got %q", y, result)
		}
		if d, e := os.ReadFile(outsideFile); e != nil || string(d) != "SECRET" {
			t.Fatalf("outside.txt modified: %v %q", e, d)
		}
	})
	// (e) forum itself is a symlink to a folder elsewhere, and <rid>.req/x.txt is a regular file
	// inside it: accepted. The link is not the thing under judgment; where the name leads is.
	t.Run("forum itself is a symlink", func(t *testing.T) {
		tt := newRecvTest(t, 5*time.Second)
		tt.registerCap(echoCap(), func(_ context.Context, _ json.RawMessage, c *CallContext) (any, error) {
			if len(c.AttachmentPaths) != 1 {
				return nil, fmt.Errorf("want 1 path, got %d", len(c.AttachmentPaths))
			}
			d, e := os.ReadFile(c.AttachmentPaths[0])
			return string(d), e
		})
		rid := tt.newRID()
		x := []byte("X-CONTENT")
		realDir := filepath.Join(t.TempDir(), "realforum")
		if err := os.MkdirAll(realDir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", realDir, err)
		}
		if err := os.RemoveAll(tt.st.folders.forum); err != nil {
			t.Fatalf("clear %s: %v", tt.st.folders.forum, err)
		}
		if err := os.Symlink(realDir, tt.st.folders.forum); err != nil {
			t.Fatalf("symlink %s: %v", tt.st.folders.forum, err)
		}
		reqDir := filepath.Join(realDir, string(rid)+".req")
		if err := os.MkdirAll(reqDir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", reqDir, err)
		}
		if err := os.WriteFile(filepath.Join(reqDir, "x.txt"), x, 0o644); err != nil {
			t.Fatalf("write x.txt: %v", err)
		}
		tt.start()
		tt.writeRequestWithAttachments(t, rid, "echo", json.RawMessage(`{}`), []string{string(rid) + ".req/x.txt"})
		b := tt.readResponse(t, rid)
		if b.Error || tt.calls() != 1 {
			t.Fatalf("want accepted with 1 call, got %+v and %d", b, tt.calls())
		}
		var result string
		json.Unmarshal(b.Result, &result)
		if result != string(x) {
			t.Fatalf("want %q, got %q", x, result)
		}
		if _, err := os.ReadFile(filepath.Join(realDir, string(rid)+".req", "x.txt")); err != nil {
			t.Fatalf("the file under the linked forum is gone: %v", err)
		}
	})
	// (g) link to a sibling forum folder: <root>/forumX/secret exists, and <rid>.req/x.txt links to
	// it. This is the difference between filepath.Rel and a string prefix: <root>/forumX starts with
	// <root>/forum, so a HasPrefix check would pass it, but filepath.Rel says it is outside.
	t.Run("link_to_sibling_forum_folder", func(t *testing.T) {
		tt := newRecvTest(t, 5*time.Second)
		tt.registerEcho()
		rid := tt.newRID()
		// Build the sibling shape: forum is <root>/forum; create <root>/forumX/secret.
		root := tt.st.folders.root
		siblingDir := filepath.Join(root, "forumX")
		os.MkdirAll(siblingDir, 0o755)
		secretBytes := []byte("SIBLING-SECRET")
		os.WriteFile(filepath.Join(siblingDir, "secret"), secretBytes, 0o644)
		// <rid>.req/x.txt is a symlink to <root>/forumX/secret.
		reqDir := filepath.Join(tt.st.folders.forum, string(rid)+".req")
		os.MkdirAll(reqDir, 0o755)
		os.Symlink(filepath.Join(siblingDir, "secret"), filepath.Join(reqDir, "x.txt"))
		tt.start()
		tt.writeRequestWithAttachments(t, rid, "echo", json.RawMessage(`{}`), []string{string(rid) + ".req/x.txt"})
		b := tt.readResponse(t, rid)
		er := tt.errorResult(t, b)
		if !b.Error || er.Code == nil || *er.Code != CodeAttachmentUnavailable {
			t.Fatalf("want 109 (filepath.Rel, not string prefix), got %+v", er)
		}
		if !strings.Contains(er.Msg, "x.txt") {
			t.Fatalf("want msg naming x.txt, got %q", er.Msg)
		}
		if tt.calls() != 0 {
			t.Fatalf("the handler ran %d times, want 0 (filepath.Rel says outside, HasPrefix would say inside)", tt.calls())
		}
		// <root>/forumX/secret survives byte-exact (the refused file is not the receiver's to delete).
		if d, e := os.ReadFile(filepath.Join(siblingDir, "secret")); e != nil || !bytes.Equal(d, secretBytes) {
			t.Fatalf("forumX/secret modified: %v %q", e, d)
		}
	})
}
