package actio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// answerBound is the named bound on a leg whose only bound is the test's own cooperation (its
// x.answer, or a test action like deleting the destination folder): if a change breaks the answer
// path, the leg fails at this bound with a message instead of hanging the suite.
// One constant for the whole family of answer-bounded legs, named again in the message.
const answerBound = 5 * time.Second

// testCapability is the one capability the fake peers offer; its result schema is what the
// result-check tests run against.
func testCapability() Capability {
	return Capability{
		Name:        "cap",
		Description: "test capability",
		Parameters:  json.RawMessage(`{}`),
		Actio: CapabilityActio{
			Result: json.RawMessage(`{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"]}`),
		},
	}
}

// reqTest is one requestor wired on a real watcher and a fake discovery, over a temp root.
type reqTest struct {
	t        *testing.T
	root     string
	src      AgentID
	dst      AgentID
	r        *requestor
	events   chan Event
	inbox    string
	agentDir string
	logs     *logSink
}

// logSink is the harness's capture of the agent's log path, for the log assertions.
type logSink struct {
	mu sync.Mutex
	ls []string
}

func (s *logSink) logf(format string, a ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ls = append(s.ls, fmt.Sprintf(format, a...))
}

func (s *logSink) lines() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.ls))
	copy(out, s.ls)
	return out
}

func (s *logSink) count(fragment string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, l := range s.ls {
		if strings.Contains(l, fragment) {
			n++
		}
	}
	return n
}

func newReqTest(t *testing.T, src, dst AgentID, events chan Event) *reqTest {
	t.Helper()
	root := t.TempDir()
	agentDir := filepath.Join(root, string(src))
	inbox := filepath.Join(root, string(dst), FolderInbox)
	for _, dir := range []string{agentDir, inbox, filepath.Join(root, FolderForum)} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	w, err := newWatcher()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	files := newFileIO(&nopProvider{})
	peer := Spec{
		ID:                  dst,
		ActioVersion:        ProtocolVersion,
		Datetime:            formatISO(time.Now()),
		Description:         "test peer",
		AcceptsCommandsFrom: []string{"*"},
		Capabilities:        []Capability{testCapability()},
		SecurityPosture:     "trusted",
	}
	logs := &logSink{}
	cfg := Config{Root: root, Sync: "none", CancelWaitTimeout: 300 * time.Millisecond, Clock: time.Now}
	st := &agentState{
		id:     src,
		config: cfg,
		folders: agentFolders{
			root:    root,
			agent:   agentDir,
			inbox:   filepath.Join(agentDir, FolderInbox),
			forum:   filepath.Join(root, FolderForum),
			nuntium: filepath.Join(root, FolderNuntium),
		},
		files:  files,
		sync:   &nopProvider{},
		diaria: newDiaria(files, agentDir, src),
		watch:  w,
		emit:   func(e Event) { events <- e },
		logf:   logs.logf,
		spec:   func() *Spec { return &Spec{ID: src, ActioVersion: ProtocolVersion, SecurityPosture: "trusted"} },
		state:  func() StatusState { return StatusIdle },
	}
	// The clock goes through the config's Clock field, as in agent.go: a test that pushes
	// Config.Clock pushes the requestor's time. It reads the field at call time, so a push made
	// after the harness is built is honoured.
	st.now = func() time.Time { return st.config.Clock() }
	r := newRequestor(st)
	// The discovery seams, faked: the tests pin the requestor's behavior, not the scan's.
	r.scanFn = func(root string) (ScanResult, error) {
		return ScanResult{Agents: []DiscoveredAgent{{
			Folder: filepath.Join(root, string(dst)),
			Spec:   peer,
			Status: Status{ID: dst, Status: StatusIdle, Datetime: formatISO(time.Now()), CapabilityStatus: []CapabilityStatus{}},
		}}}, nil
	}
	r.callableFn = func(self *Spec, p DiscoveredAgent, now time.Time) *AgentView {
		caps := make(map[string]Capability, len(p.Spec.Capabilities))
		for _, c := range p.Spec.Capabilities {
			caps[c.Name] = c
		}
		return &AgentView{
			ID: p.Spec.ID, Folder: p.Folder, Spec: p.Spec, Status: p.Status,
			Health: HealthHealthy, Commands: true, Capabilities: caps,
		}
	}
	return &reqTest{t: t, root: root, src: src, dst: dst, r: r, events: events, inbox: inbox, agentDir: agentDir, logs: logs}
}

// answer writes a valid response file for rid into the destination inbox.
func (x *reqTest) answer(rid RID, body ResponseBody) {
	x.t.Helper()
	bodyRaw, err := json.Marshal(body)
	if err != nil {
		x.t.Fatal(err)
	}
	file := ResponseFile{
		Header:   Header{RID: rid, Src: x.src, Dst: x.dst, Datetime: formatISO(time.Now()), Type: TypeRequest, ActioVersion: ProtocolVersion},
		Response: bodyRaw,
	}
	raw, err := json.Marshal(file)
	if err != nil {
		x.t.Fatal(err)
	}
	writeFileAtomic(x.t, filepath.Join(x.inbox, string(rid)+".res.json"), raw)
}

func okBody() ResponseBody {
	return ResponseBody{TS: time.Now().Unix(), Nonce: newNonce(), Error: false, Cancellation: false, Result: json.RawMessage(`{"ok":true}`), Attachments: []string{}}
}

func cancelBody() ResponseBody {
	return ResponseBody{TS: time.Now().Unix(), Nonce: newNonce(), Error: false, Cancellation: true, Result: nil, Attachments: []string{}}
}

// okBodyWithAttachment is a normal (non-error, non-cancellation) response that lists one attachment,
// so the requestor's attachments callback is invoked.
func okBodyWithAttachment(name string) ResponseBody {
	return ResponseBody{TS: time.Now().Unix(), Nonce: newNonce(), Error: false, Cancellation: false, Result: json.RawMessage(`{"ok":true}`), Attachments: []string{name}}
}

func errorBody(code int, msg string) ResponseBody {
	return ResponseBody{TS: time.Now().Unix(), Nonce: newNonce(), Error: true, Cancellation: false, Result: json.RawMessage(`{"code":` + itoa(code) + `,"msg":"` + msg + `"}`), Attachments: []string{}}
}

func itoa(n int) string { return strconv.Itoa(n) }

// writeFileAtomic writes data to path through a dot-file temp and a rename, as the protocol's
// writes are.
func writeFileAtomic(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".tmp")
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// listRequestRids names the request files (not the other envelopes) in inbox.
func listRequestRids(inbox string) []RID {
	entries, err := os.ReadDir(inbox)
	if err != nil {
		return nil
	}
	var rids []RID
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, ".") && strings.HasSuffix(name, ".json") &&
			!strings.Contains(name, ".res.") && !strings.Contains(name, ".can.") && !strings.Contains(name, ".con.") {
			rids = append(rids, RID(strings.TrimSuffix(name, ".json")))
		}
	}
	return rids
}

// waitForRequests blocks until n request files are in inbox.
func waitForRequests(t *testing.T, inbox string, n int) []RID {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if rids := listRequestRids(inbox); len(rids) >= n {
			return rids
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("only some of the %d request files appeared in %s", n, inbox)
	return nil
}

func waitForRequest(t *testing.T, inbox string) RID {
	t.Helper()
	return waitForRequests(t, inbox, 1)[0]
}

// waitForNewRequest blocks until a request file appears in inbox that is not in seen.
func waitForNewRequest(t *testing.T, inbox string, seen map[RID]bool) RID {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, rid := range listRequestRids(inbox) {
			if !seen[rid] {
				return rid
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no new request file appeared in " + inbox)
	return ""
}

// waitForFile blocks until path exists.
func waitForFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no file at " + path)
}

// settleGoroutines waits until the goroutine count is back at before.
func settleGoroutines(t *testing.T, before int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutines left: %d, want at most %d", runtime.NumGoroutine(), before)
}

// waitInotify blocks until the inotify instance count reaches want.
func waitInotify(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if inotifyCount(t) == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("inotify instances: %d, want %d", inotifyCount(t), want)
}

// runRequest starts one request on its own goroutine with a cancellable ctx: if the test fails
// early, the cleanup cancels it, so the exchange ends through B4 instead of running forever.
func runRequest(t *testing.T, r *requestor, dst AgentID, name string, params any, opts RequestOptions) <-chan struct{} {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan struct{})
	go func() {
		_, _ = r.request(ctx, dst, name, params, opts)
		close(done)
	}()
	return done
}

// ---- the pinned tests ----

// Two requests to the same destination, one after the other and two at once: both answered, no
// deadlock, and one inotify instance for the whole agent.
func TestRequestSequentialAndConcurrentSameDestination(t *testing.T) {
	events := make(chan Event, 64)
	base := inotifyCount(t)
	x := newReqTest(t, "me", "peer", events)
	before := runtime.NumGoroutine()

	seen := map[RID]bool{}
	// One after the other.
	for i := 0; i < 2; i++ {
		done := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{})
		rid := waitForNewRequest(t, x.inbox, seen)
		seen[rid] = true
		x.answer(rid, okBody())
		select {
		case <-done:
		case <-time.After(answerBound):
			t.Fatalf("the exchange never came back within %s: the leg's own bound, not the scheduler", answerBound)
		}
	}
	// Two at once to the same inbox: the two request files of this phase, not the earlier ones.
	doneA := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{})
	doneB := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{})
	deadline := time.Now().Add(10 * time.Second)
	var fresh []RID
	for time.Now().Before(deadline) && len(fresh) < 2 {
		for _, rid := range listRequestRids(x.inbox) {
			if !seen[rid] {
				seen[rid] = true
				fresh = append(fresh, rid)
			}
		}
		if len(fresh) < 2 {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if len(fresh) < 2 {
		t.Fatal("the concurrent requests never both reached the inbox")
	}
	x.answer(fresh[0], okBody())
	x.answer(fresh[1], okBody())
	select {
	case <-doneA:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock: the first concurrent request never ended")
	}
	select {
	case <-doneB:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock: the second concurrent request never ended")
	}
	if got := inotifyCount(t); got != base+1 {
		t.Fatalf("inotify instances: %d, want one (the agent's watcher)", got)
	}
	settleGoroutines(t, before)
}

// The destination folder deleted mid-exchange: the loss path, an abandoned exchange, a LogEvent
// (D-22 names only the own inbox and nuntium for the fail, so the agent stays up), and no
// goroutine left.
func TestRequestDestinationFolderDeleted(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	before := runtime.NumGoroutine()

	done := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{})
	waitForRequest(t, x.inbox)
	if err := os.RemoveAll(x.inbox); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s: the leg's own bound, not the scheduler", answerBound)
	}
	// The log report for the folder we can no longer watch (not an IgnoredEvent, and no fail).
	found := false
	deadline := time.Now().Add(2 * time.Second)
	for !found && time.Now().Before(deadline) {
		select {
		case ev := <-events:
			if le, ok := ev.(LogEvent); ok && strings.HasPrefix(le.Message, "watch lost "+x.inbox+":") {
				found = true
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if !found {
		t.Fatal("no LogEvent for the deleted destination inbox")
	}
	settleGoroutines(t, before)
}

// A timeout with no response: B4 writes the cancellation, the bounded wait is up, the exchange is
// abandoned, and the error is nil.
func TestRequestTimeoutAbandons(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)

	done := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{Timeout: 400 * time.Millisecond})
	rid := waitForRequest(t, x.inbox)
	waitForFile(t, filepath.Join(x.inbox, string(rid)+".can.json"))
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s (bound: answerBound)", answerBound)
	}
	if _, err := os.Stat(filepath.Join(x.inbox, string(rid)+".con.json")); err == nil {
		t.Fatal("a confirmation was written for an abandoned exchange")
	}
	x.assertDiariumStatus(t, rid, FinalAbandoned)
}

// A cancelled ctx ends in a confirmation: the cancellation file is written, the cancellation
// response is captured, the confirmation goes out, and the Outcome says cancelled with a nil error.
func TestRequestCancelWaitsForConfirmation(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		_, _ = x.r.request(ctx, "peer", "cap", nil, RequestOptions{})
		close(done)
	}()
	rid := waitForRequest(t, x.inbox)
	cancel()
	waitForFile(t, filepath.Join(x.inbox, string(rid)+".can.json"))
	x.answer(rid, cancelBody())
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s (bound: answerBound)", answerBound)
	}
	if _, err := os.Stat(filepath.Join(x.inbox, string(rid)+".con.json")); err != nil {
		t.Fatalf("no confirmation after the cancellation response: %v", err)
	}
	x.assertDiariumStatus(t, rid, FinalCancelled)
}

// A cancelled ctx with no response: the cancellation is written and the exchange is abandoned when
// the wait gives up. The confirmation half of the wait — a response in the window is captured — is
// TestRequestCancelWaitsForConfirmation's.
func TestRequestCancelWaitsThenTimesOut(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		_, _ = x.r.request(ctx, "peer", "cap", nil, RequestOptions{})
		close(done)
	}()
	rid := waitForRequest(t, x.inbox)
	cancel()
	waitForFile(t, filepath.Join(x.inbox, string(rid)+".can.json"))
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s (bound: answerBound)", answerBound)
	}
	if _, err := os.Stat(filepath.Join(x.inbox, string(rid)+".con.json")); err == nil {
		t.Fatal("a confirmation was written for an abandoned exchange")
	}
	x.assertDiariumStatus(t, rid, FinalAbandoned)
}

// A peer's error answer is not a Go error: 103 and any other code come back as a nil error with
// Outcome.Response.Error set.
func TestRequestPeerErrorAnswerIsNotAGoError(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)

	done := make(chan struct{})
	var out Outcome
	var err error
	go func() {
		out, err = x.r.request(context.Background(), "peer", "cap", nil, RequestOptions{})
		close(done)
	}()
	rid := waitForRequest(t, x.inbox)
	x.answer(rid, errorBody(CodeRequestorNotAllowed, "requestor_not_allowed: not listed in accepts_from"))
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s: the leg's own bound, not the scheduler", answerBound)
	}
	if err != nil {
		t.Fatalf("a peer's error answer is a Go error: %v", err)
	}
	if out.Response == nil || !out.Response.Error {
		t.Fatalf("the error answer is not in the outcome: %+v", out)
	}
	var er ErrorResult
	if jerr := json.Unmarshal(out.Response.Result, &er); jerr != nil {
		t.Fatal(jerr)
	}
	if er.Code == nil || *er.Code != CodeRequestorNotAllowed {
		t.Fatalf("the error code: %v, want %d", er.Code, CodeRequestorNotAllowed)
	}
	if out.FinalStatus != FinalConfirmed {
		t.Fatalf("final status: %s, want %s", out.FinalStatus, FinalConfirmed)
	}
}

// A result that violates the capability's result schema is a *ResultError.
func TestRequestResultSchemaViolationIsResultError(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)

	done := make(chan struct{})
	var err error
	go func() {
		_, err = x.r.request(context.Background(), "peer", "cap", nil, RequestOptions{})
		close(done)
	}()
	rid := waitForRequest(t, x.inbox)
	x.answer(rid, ResponseBody{TS: time.Now().Unix(), Nonce: newNonce(), Error: false, Cancellation: false, Result: json.RawMessage(`{"ok":"not a boolean"}`), Attachments: []string{}})
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s: the leg's own bound, not the scheduler", answerBound)
	}
	if err == nil {
		t.Fatal("no error for a result that violates the schema")
	}
	var re *ResultError
	if !errors.As(err, &re) {
		t.Fatalf("the error is not a *ResultError: %v", err)
	}
	if re.Response == nil || re.Response.Error {
		t.Fatalf("the ResultError lost the response: %+v", re)
	}
}

// The callability refusals are *CallError, and nothing is written.
func TestRequestCallabilityRefusals(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	ctx := context.Background()

	// A peer the rules discard.
	x.r.callableFn = func(*Spec, DiscoveredAgent, time.Time) *AgentView { return nil }
	if _, err := x.r.request(ctx, "peer", "cap", nil, RequestOptions{}); err == nil {
		t.Fatal("no error for a not-callable peer")
	} else {
		var ce *CallError
		if !errors.As(err, &ce) {
			t.Fatalf("the refusal is not a *CallError: %v", err)
		}
	}
	// A peer with no usable capability of that name.
	x.r.callableFn = func(*Spec, DiscoveredAgent, time.Time) *AgentView {
		return &AgentView{ID: "peer", Commands: true, Capabilities: map[string]Capability{}}
	}
	if _, err := x.r.request(ctx, "peer", "cap", nil, RequestOptions{}); err == nil {
		t.Fatal("no error for a capability that is not usable")
	} else {
		var ce *CallError
		if !errors.As(err, &ce) {
			t.Fatalf("the refusal is not a *CallError: %v", err)
		}
	}
	// A destination the scan does not find.
	x.r.scanFn = func(string) (ScanResult, error) { return ScanResult{}, nil }
	if _, err := x.r.request(ctx, "peer", "cap", nil, RequestOptions{}); err == nil {
		t.Fatal("no error for an unknown destination")
	} else {
		var ce *CallError
		if !errors.As(err, &ce) {
			t.Fatalf("the refusal is not a *CallError: %v", err)
		}
	}
	entries, _ := os.ReadDir(x.inbox)
	if len(entries) != 0 {
		t.Fatalf("a refusal left files in the inbox: %v", entries)
	}
}

// The requestor validates its own file before it writes it. An outbound request
// whose built file would not conform to request.schema.json is refused — the error is ours, and
// nothing is written: no <rid>.json in the destination inbox, no outreq diarium line. The
// injection point is from the public surface: a capability name with a space, which the schema's
// capabilityName pattern forbids and which the builder does not reject earlier (the capability
// registration validates the schemas, not the name).
func TestRequestSelfValidationRefusesNonconformingFile(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	// The destination peer has a capability with an invalid name (a space): the schema's
	// capabilityName pattern forbids it, and the builder does not reject it earlier.
	badName := "my capability"
	peer := Spec{
		ID:                  x.dst,
		ActioVersion:        ProtocolVersion,
		Datetime:            formatISO(time.Now()),
		Description:         "test peer",
		AcceptsCommandsFrom: []string{"*"},
		Capabilities:        []Capability{{Name: badName, Description: "bad", Parameters: json.RawMessage(`{}`), Actio: CapabilityActio{Result: json.RawMessage(`{"type":"object"}`)}}},
		SecurityPosture:     "trusted",
	}
	x.r.scanFn = func(root string) (ScanResult, error) {
		return ScanResult{Agents: []DiscoveredAgent{{
			Folder: filepath.Join(root, string(x.dst)),
			Spec:   peer,
			Status: Status{ID: x.dst, Status: StatusIdle, Datetime: formatISO(time.Now()), CapabilityStatus: []CapabilityStatus{}},
		}}}, nil
	}
	x.r.callableFn = func(self *Spec, p DiscoveredAgent, now time.Time) *AgentView {
		caps := make(map[string]Capability, len(p.Spec.Capabilities))
		for _, c := range p.Spec.Capabilities {
			caps[c.Name] = c
		}
		return &AgentView{
			ID: p.Spec.ID, Folder: p.Folder, Spec: p.Spec, Status: p.Status,
			Health: HealthHealthy, Commands: true, Capabilities: caps,
		}
	}
	// Make the request with the invalid name. The self-validation refuses it before the write.
	// A bounded context: if the self-validation is skipped (the check is missing), the request
	// would proceed to the B2 loop and wait for a response that never comes; the timeout ends it.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := x.r.request(ctx, x.dst, badName, nil, RequestOptions{})
	if err == nil {
		t.Fatal("the nonconforming request was not refused")
	}
	// The error is ours (the schema's words), not a callability refusal.
	var ce *CallError
	if errors.As(err, &ce) {
		t.Errorf("the refusal is a *CallError, want the schema's words: %v", err)
	}
	if !strings.Contains(err.Error(), "name") && !strings.Contains(err.Error(), "capability") && !strings.Contains(err.Error(), "pattern") {
		t.Errorf("the error does not name the reason: %v", err)
	}
	// Nothing is written: no <rid>.json in the destination inbox.
	entries, _ := os.ReadDir(x.inbox)
	if len(entries) != 0 {
		t.Fatalf("the refused request left files in the inbox: %v", entries)
	}
	// No outreq diarium line: the write (and its diarium line) never happened. The self-validation
	// comes before the write, so a refusal leaves no diarium trace.
	di, err2 := os.ReadFile(filepath.Join(x.agentDir, "diarium.jsonl"))
	if err2 == nil && strings.Contains(string(di), "outreq") {
		t.Errorf("the refused request wrote an outreq diarium line: %s", di)
	}
}

// Call refuses a timeout of zero or less, and builds nothing.
func TestCallRefusesZeroTimeout(t *testing.T) {
	root := t.TempDir()
	for _, timeout := range []time.Duration{0, -time.Second} {
		_, err := Call(context.Background(), Config{Root: root}, "me", "peer", "cap", nil, RequestOptions{Timeout: timeout})
		if err == nil || !strings.Contains(err.Error(), "timeout") {
			t.Fatalf("Call with timeout %v: %v, want a timeout refusal", timeout, err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "me")); err == nil {
		t.Fatal("a refused Call built the source folder")
	}
}

// Call and SendCommand close their watcher: one inotify instance per call, back to baseline after,
// on every exit path.
func TestCallClosesItsWatcher(t *testing.T) {
	base := inotifyCount(t)
	root := t.TempDir()
	peerInbox := filepath.Join(root, "peer", FolderInbox)
	if err := os.MkdirAll(peerInbox, 0o755); err != nil {
		t.Fatal(err)
	}
	before := runtime.NumGoroutine()

	type callResult struct {
		outcome Outcome
		err     error
	}
	res := make(chan callResult, 1)
	go func() {
		o, e := Call(context.Background(), Config{Root: root}, "me", "peer", "cap", nil, RequestOptions{Timeout: 10 * time.Second})
		res <- callResult{o, e}
	}()
	waitInotify(t, base+1)
	rid := waitForRequest(t, peerInbox)
	bodyRaw, _ := json.Marshal(okBody())
	file := ResponseFile{
		Header:   Header{RID: rid, Src: "me", Dst: "peer", Datetime: formatISO(time.Now()), Type: TypeRequest, ActioVersion: ProtocolVersion},
		Response: bodyRaw,
	}
	raw, _ := json.Marshal(file)
	writeFileAtomic(t, filepath.Join(peerInbox, string(rid)+".res.json"), raw)
	got := <-res
	if got.err != nil {
		t.Fatalf("Call: %v", got.err)
	}
	if got.outcome.FinalStatus != FinalConfirmed {
		t.Fatalf("Call final status: %s", got.outcome.FinalStatus)
	}

	cmdRid, err := SendCommand(context.Background(), Config{Root: root}, "me", "peer", "ping", nil)
	if err != nil {
		t.Fatalf("SendCommand: %v", err)
	}
	if cmdRid == "" {
		t.Fatal("SendCommand returned no rid")
	}
	if _, err := os.Stat(filepath.Join(peerInbox, string(cmdRid)+".json")); err != nil {
		t.Fatalf("the command file is missing: %v", err)
	}
	settleGoroutines(t, before)
	if got := inotifyCount(t); got != base {
		t.Fatalf("inotify instances after Call/SendCommand: %d, want %d", got, base)
	}
}

// 200 concurrent requests to one destination, half of them cancelled: every one ends, with the
// right final status, one inotify instance throughout, and no goroutine left.
func TestRequestTwoHundredConcurrentHalfCancel(t *testing.T) {
	const n = 200
	events := make(chan Event, 1024)
	base := inotifyCount(t)
	x := newReqTest(t, "me", "peer", events)
	x.r.st.config.CancelWaitTimeout = 60 * time.Second // the protocol's: this test's answers come after all the cancellations
	before := runtime.NumGoroutine()

	ctxs := make([]context.CancelFunc, n)
	outcomes := make([]Outcome, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		ctxs[i] = cancel
		wg.Go(func() {
			outcomes[i], errs[i] = x.r.request(ctx, "peer", "cap", nil, RequestOptions{Timeout: 60 * time.Second})
		})
	}
	rids := waitForRequests(t, x.inbox, n)
	for i := 0; i < n/2; i++ {
		ctxs[i]()
	}
	// Every cancelled exchange writes its cancellation file; the hundred may not be done at once.
	deadline := time.Now().Add(60 * time.Second)
	for {
		cancelled := 0
		for _, rid := range rids {
			if _, statErr := os.Stat(filepath.Join(x.inbox, string(rid)+".can.json")); statErr == nil {
				cancelled++
			}
		}
		if cancelled == n/2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cancellation files: %d, want %d", cancelled, n/2)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := inotifyCount(t); got != base+1 {
		t.Fatalf("inotify instances under load: %d, want one", got)
	}
	for _, rid := range rids {
		if _, statErr := os.Stat(filepath.Join(x.inbox, string(rid)+".can.json")); statErr == nil {
			x.answer(rid, cancelBody())
		} else {
			x.answer(rid, okBody())
		}
	}
	wg.Wait()
	seenCancelled, seenConfirmed := 0, 0
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("request %d: %v", i, errs[i])
		}
		switch outcomes[i].FinalStatus {
		case FinalCancelled:
			seenCancelled++
		case FinalConfirmed:
			seenConfirmed++
		default:
			t.Fatalf("request %d: final status %q", i, outcomes[i].FinalStatus)
		}
	}
	if seenCancelled != n/2 || seenConfirmed != n/2 {
		t.Fatalf("final statuses: %d cancelled, %d confirmed; want %d of each", seenCancelled, seenConfirmed, n/2)
	}
	if got := x.r.outboundCount(); got != 0 {
		t.Fatalf("outbound count after the load: %d, want 0", got)
	}
	settleGoroutines(t, before)
	if got := inotifyCount(t); got != base+1 {
		t.Fatalf("inotify instances after the load: %d, want one (the agent's watcher)", got)
	}
}

// A command is delivered, not executed: the envelope, the outreq "sent", no watcher, no count.
func TestCommandWritesEnvelopeAndReportsSent(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	base := inotifyCount(t)

	rid, err := x.r.command(context.Background(), "peer", "ping", nil)
	if err != nil {
		t.Fatal(err)
	}
	if rid == "" {
		t.Fatal("no rid for the command")
	}
	raw, err := os.ReadFile(filepath.Join(x.inbox, string(rid)+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var file RequestFile
	if jerr := json.Unmarshal(raw, &file); jerr != nil {
		t.Fatal(jerr)
	}
	if file.Type != TypeCommand {
		t.Fatalf("command envelope type: %s", file.Type)
	}
	var body RequestBody
	if jerr := json.Unmarshal(file.Request, &body); jerr != nil {
		t.Fatal(jerr)
	}
	// A command carries no attachments, and the key is present as [] — never null, never absent.
	if body.Attachments == nil || len(body.Attachments) != 0 {
		t.Fatalf("the command's attachments list is not the empty list: %v (a command carries no attachments, written as [])", body.Attachments)
	}
	x.assertDiariumStatus(t, rid, FinalSent)
	if got := inotifyCount(t); got != base {
		t.Fatalf("a command armed a watcher: %d, want %d", got, base)
	}
	if got := x.r.outboundCount(); got != 0 {
		t.Fatalf("a command counted as outbound: %d", got)
	}
}

// Attachments are copied into forum at B1 and deleted at B5, and the envelope lists them.
func TestRequestAttachmentsPublishedAndDeleted(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	src := filepath.Join(t.TempDir(), "a.txt")
	if err := os.WriteFile(src, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	done := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{Attachments: []Attachment{FileAttachment(src)}})
	rid := waitForRequest(t, x.inbox)
	forumFile := filepath.Join(x.root, FolderForum, string(rid)+".req", "a.txt") // Forum/<rid>.req/<name>
	waitForFile(t, forumFile)
	x.answer(rid, okBody())
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s: the leg's own bound, not the scheduler", answerBound)
	}
	if _, err := os.Stat(filepath.Join(x.root, FolderForum, string(rid)+".req")); !os.IsNotExist(err) {
		t.Fatal("the <rid>.req/ folder survived the exchange")
	}
	raw, err := os.ReadFile(filepath.Join(x.inbox, string(rid)+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var file RequestFile
	if jerr := json.Unmarshal(raw, &file); jerr != nil {
		t.Fatal(jerr)
	}
	var body RequestBody
	if jerr := json.Unmarshal(file.Request, &body); jerr != nil {
		t.Fatal(jerr)
	}
	want := string(rid) + ".req/a.txt"
	if len(body.Attachments) != 1 || body.Attachments[0] != want {
		t.Fatalf("the envelope's attachments: %v (want %q)", body.Attachments, want)
	}
}

// The diarium keeps the envelopes as exchanged: the outreq line carries the exact bytes of the
// request, the response and the confirmation.
func TestRequestDiariumKeepsEnvelopesAsExchanged(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)

	done := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{})
	rid := waitForRequest(t, x.inbox)
	x.answer(rid, okBody())
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s: the leg's own bound, not the scheduler", answerBound)
	}

	// The raw file, not ReadDiarium: the reader re-validates each line and its decode reorders the
	// keys, so only the file proves the bytes as exchanged.
	raw, err := os.ReadFile(filepath.Join(x.agentDir, "diarium.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for name, suffix := range map[string]string{"req": ".json", "res": ".res.json", "con": ".con.json"} {
		onDisk, err := os.ReadFile(filepath.Join(x.inbox, string(rid)+suffix))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), string(onDisk)) {
			t.Fatalf("the diarium does not keep the %s envelope as exchanged", name)
		}
	}
}

// A malformed response file is not a response: the exchange stays in B2 until the give-up paths.
func TestRequestMalformedResponseIgnoredUntilTimeout(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)

	done := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{Timeout: 400 * time.Millisecond})
	rid := waitForRequest(t, x.inbox)
	writeFileAtomic(t, filepath.Join(x.inbox, string(rid)+".res.json"), []byte("not json"))
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s (bound: answerBound)", answerBound)
	}
	if _, err := os.Stat(filepath.Join(x.inbox, string(rid)+".con.json")); err == nil {
		t.Fatal("a malformed response was confirmed")
	}
	x.assertDiariumStatus(t, rid, FinalAbandoned)
}

// A malformed response file does not end the exchange: it is not a response, the exchange keeps
// looking in B2, and a valid response that follows is captured and confirmed.
func TestRequestMalformedResponseThenValidIsConfirmed(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	before := runtime.NumGoroutine()

	done := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{Timeout: 5 * time.Second})
	rid := waitForRequest(t, x.inbox)
	writeFileAtomic(t, filepath.Join(x.inbox, string(rid)+".res.json"), []byte("not json"))
	// The malformed file must not end the exchange: give it a beat so a look takes it in, then
	// answer for real.
	time.Sleep(150 * time.Millisecond)
	x.answer(rid, okBody())
	select {
	case <-done:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s (bound: answerBound)", answerBound)
	}
	x.assertDiariumStatus(t, rid, FinalConfirmed)
	if _, err := os.Stat(filepath.Join(x.inbox, string(rid)+".con.json")); err != nil {
		t.Fatalf("the confirmation file is missing: %v", err)
	}
	settleGoroutines(t, before)
}

// D-14: a schema-valid response whose body is a base64 string (an encrypted body) is a received
// answer with no body: the exchange confirms well inside its timeout, the outcome has no
// response and no attachments, and the attachments callback is not run.
func TestRequestBase64ResponseIsReceived(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	before := runtime.NumGoroutine()

	called := make(chan struct{}, 1)
	type result struct {
		out Outcome
		err error
	}
	res := make(chan result, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		out, err := x.r.request(ctx, "peer", "cap", nil, RequestOptions{
			Timeout: 30 * time.Second,
			OnAttachments: func(context.Context, RID, []string, []string) error {
				called <- struct{}{}
				return nil
			},
		})
		res <- result{out, err}
	}()
	rid := waitForRequest(t, x.inbox)
	file := ResponseFile{
		Header:   Header{RID: rid, Src: x.src, Dst: x.dst, Datetime: formatISO(time.Now()), Type: TypeRequest, ActioVersion: ProtocolVersion},
		Response: json.RawMessage(`"ZW5jcnlwdGVkIGJvZHk="`),
	}
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	writeFileAtomic(t, filepath.Join(x.inbox, string(rid)+".res.json"), raw)

	var got result
	select {
	case got = <-res:
	case <-time.After(answerBound):
		t.Fatalf("the exchange never came back within %s (bound: answerBound)", answerBound)
	}
	if got.err != nil {
		t.Fatalf("request returned an error: %v", got.err)
	}
	if got.out.FinalStatus != FinalConfirmed {
		t.Fatalf("final status: %s, want %s", got.out.FinalStatus, FinalConfirmed)
	}
	if got.out.Response != nil {
		t.Fatalf("outcome response: %+v, want nil", got.out.Response)
	}
	if got.out.Attachments == nil || len(got.out.Attachments) != 0 {
		t.Fatalf("outcome attachments: %#v, want an empty non-nil list", got.out.Attachments)
	}
	select {
	case <-called:
		t.Fatal("the attachments callback ran for a response with no body")
	default:
	}
	x.assertDiariumStatus(t, rid, FinalConfirmed)
	if _, err := os.Stat(filepath.Join(x.inbox, string(rid)+".con.json")); err != nil {
		t.Fatalf("the confirmation file is missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(x.inbox, string(rid)+".can.json")); err == nil {
		t.Fatal("a cancellation was written for an answered exchange")
	}
	settleGoroutines(t, before)
}

// assertDiariumStatus finds the exchange's outreq line and checks its final status.
func (x *reqTest) assertDiariumStatus(t *testing.T, rid RID, want string) {
	t.Helper()
	read, err := ReadDiarium(x.agentDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range read.Lines {
		if line.Event != EventOutreq {
			continue
		}
		var env ExchangeEnvelopes
		if jerr := json.Unmarshal(line.EventData, &env); jerr != nil {
			continue
		}
		if string(env.Req) == "" {
			continue
		}
		var req RequestFile
		if jerr := json.Unmarshal(env.Req, &req); jerr != nil || req.RID != rid {
			continue
		}
		if env.FinalStatus != want {
			t.Fatalf("outreq final status: %s, want %s", env.FinalStatus, want)
		}
		return
	}
	t.Fatalf("no outreq line for %s in the diarium", rid)
}

// mismatchFile builds a schema-valid response for rid whose header names a different
// destination: it validates, but the D-11 header match fails, so the capture reports it as
// ignored. The body and datetime are fixed, so two calls with the same dst are byte-identical.
func (x *reqTest) mismatchFile(rid RID, dst AgentID) []byte {
	x.t.Helper()
	bodyRaw, err := json.Marshal(ResponseBody{
		TS: 1767323045, Nonce: "b1468606ed4e34f887287403c4dfd506", Error: false, Cancellation: false,
		Result: json.RawMessage(`{"ok":true}`), Attachments: []string{},
	})
	if err != nil {
		x.t.Fatal(err)
	}
	h := Header{RID: rid, Src: x.src, Dst: dst, Datetime: "2026-01-02T03:04:05Z", Type: TypeRequest, ActioVersion: ProtocolVersion}
	raw, err := json.Marshal(ResponseFile{Header: h, Response: bodyRaw})
	if err != nil {
		x.t.Fatal(err)
	}
	return raw
}

// waitForLogCount blocks until at least n log lines contain fragment.
func waitForLogCount(t *testing.T, sink *logSink, fragment string, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if sink.count(fragment) >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("only %d log lines with %q, want %d", sink.count(fragment), fragment, n)
}

func waitForLog(t *testing.T, sink *logSink, fragment string) {
	t.Helper()
	waitForLogCount(t, sink, fragment, 1)
}

// A failed B5 deletion on the abandon path is logged on the agent's log path (the same one the
// receiver's housekeeping uses); the exchange still ends abandoned with its diarium line.
func TestRequestAbandonLogsAttachmentDeletionFailure(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	before := runtime.NumGoroutine()

	src := filepath.Join(t.TempDir(), "att.bin")
	if err := os.WriteFile(src, []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan struct{})
	var out Outcome
	go func() {
		out, _ = x.r.request(ctx, "peer", "cap", nil, RequestOptions{Attachments: []Attachment{FileAttachment(src)}})
		close(done)
	}()
	rid := waitForRequest(t, x.inbox)
	forum := filepath.Join(x.root, FolderForum)
	waitForFile(t, filepath.Join(forum, string(rid)+".req", "att.bin")) // Forum/<rid>.req/<name>
	// The attachment is published: make the forum read-only so B5's deletion fails with a real
	// error (a removed forum would not do: removePath treats a missing file as success).
	if err := os.Chmod(forum, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(forum, 0o755) })
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the exchange never ended after the cancellation")
	}
	if out.FinalStatus != FinalAbandoned {
		t.Fatalf("final status: %s, want abandoned", out.FinalStatus)
	}
	found := false
	for _, l := range x.logs.lines() {
		if strings.Contains(l, string(rid)) && strings.Contains(l, "attachment deletion failed") {
			found = true
		}
	}
	if !found {
		t.Fatalf("the failed attachment deletion was not logged; log lines: %v", x.logs.lines())
	}
	x.assertDiariumStatus(t, rid, FinalAbandoned)
	settleGoroutines(t, before)
}

// D-11 dedup is per file state, not per path: a broken response rewritten is reported again, and
// a byte-identical re-send is not. (The reference keys on (path, mtime); the Go file primitives
// expose no mtime, so the key is (path, content) — reportIgnored.)
func TestRequestIgnoredRewriteReportedAgain(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	before := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan struct{})
	go func() {
		_, _ = x.r.request(ctx, "peer", "cap", nil, RequestOptions{})
		close(done)
	}()
	rid := waitForRequest(t, x.inbox)
	path := filepath.Join(x.inbox, string(rid)+".res.json")
	fragment := "ignored " + path

	// v1: schema-valid, header mismatched: reported once, though the loop looks at it many times.
	writeFileAtomic(t, path, x.mismatchFile(rid, "someone-else"))
	waitForLog(t, x.logs, fragment)
	// v2: the same path rewritten with different content: reported again.
	writeFileAtomic(t, path, x.mismatchFile(rid, "someone-else-2"))
	waitForLogCount(t, x.logs, fragment, 2)
	// v3: the same bytes re-sent (new mtime, identical content): not reported again.
	writeFileAtomic(t, path, x.mismatchFile(rid, "someone-else-2"))
	time.Sleep(150 * time.Millisecond) // let v3's wake pace a look
	if n := x.logs.count(fragment); n != 2 {
		t.Fatalf("the ignored report for the re-sent file: %d lines, want 2", n)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the exchange never ended after the cancellation")
	}
	settleGoroutines(t, before)
}

// The D-13 guard, archived variant: the peer answered and archived the request (the request file
// is gone) before we confirmed. The guard sees no request file: no confirmation is written, and
// the diarium line carries con: null — the final status is still confirmed.
func TestRequestD13ArchivedBeforeConfirm(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	before := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan struct{})
	var out Outcome
	go func() {
		out, _ = x.r.request(ctx, "peer", "cap", nil, RequestOptions{})
		close(done)
	}()
	rid := waitForRequest(t, x.inbox)
	// The archive deletes the request file; the answer follows. Deleting before writing is
	// deterministic and puts the guard in the same state a between-capture-and-confirm archive
	// does: the answer is present, the request is gone.
	if err := os.Remove(filepath.Join(x.inbox, string(rid)+".json")); err != nil {
		t.Fatal(err)
	}
	x.answer(rid, okBody())
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the exchange never ended")
	}
	if out.FinalStatus != FinalConfirmed {
		t.Fatalf("final status: %s, want confirmed", out.FinalStatus)
	}
	if _, err := os.Stat(filepath.Join(x.inbox, string(rid)+".con.json")); err == nil {
		t.Fatal("a confirmation was written although the peer had archived the request")
	}
	raw, err := os.ReadFile(filepath.Join(x.agentDir, "diarium.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"con":null`) {
		t.Fatal("the diarium line does not carry con: null")
	}
	settleGoroutines(t, before)
}

// A refusal on the request side leaves nothing behind. Four refusals — two items with the
// same name, a path that names no file, a generator that fails after a valid item, and a call
// cancelled while a generator waits — each one leaves the peer's inbox without an envelope and the
// forum without anything from that call.
func TestRequestAttachmentRefusalLeavesNothing(t *testing.T) {
	// A real directory that a FileAttachment names; the path branch must refuse it, not copy it.
	dirItem := t.TempDir()
	// The names that break the containment rule and the directory item are refused
	// before anything is written. The path-branch legs (the missing file, the escaping names and the
	// directory) run with a bounded ctx (refuseBound, named): if an item gets through, the request proceeds as a live
	// call with no answerer, and the bound turns the hang into a fast, named failure.
	refuseBound := 2 * time.Second
	refuseCtx, refuseCancel := context.WithTimeout(context.Background(), refuseBound)
	defer refuseCancel()
	for _, tc := range []struct {
		name   string
		items  []Attachment
		ctx    context.Context
		cancel func()
	}{
		{
			name:  "two items with the same name",
			items: []Attachment{FileAttachment("/tmp/same.txt"), FileAttachment("/tmp/other/same.txt")},
		},
		{
			name:  "a path that names no file",
			items: []Attachment{FileAttachment("/tmp/does-not-exist-xyz.txt")},
			ctx:   refuseCtx,
		},
		{
			name: "a generator that fails after a valid item",
			items: []Attachment{
				GeneratedAttachment("valid.txt", func(ctx context.Context) ([]byte, error) { return []byte("ok"), nil }),
				GeneratedAttachment("fail.txt", func(ctx context.Context) ([]byte, error) { return nil, errors.New("the generator failed") }),
			},
		},
		// Names that break the containment rule are refused before anything is written.
		{
			name:  "a data item named ..",
			items: []Attachment{DataAttachment("..", []byte("escape"))},
			ctx:   refuseCtx,
		},
		{
			name:  "a data item named a/../../x",
			items: []Attachment{DataAttachment("a/../../x", []byte("escape"))},
			ctx:   refuseCtx,
		},
		// A FileAttachment that names a directory is refused: a directory is not a regular file.
		{
			name:  "a file attachment naming a directory",
			items: []Attachment{FileAttachment(dirItem)},
			ctx:   refuseCtx,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := make(chan Event, 64)
			x := newReqTest(t, "me", "peer", events)
			// The valid item's source must exist for the first refusal's valid item.
			if tc.name == "two items with the same name" {
				for _, p := range []string{"/tmp/same.txt", "/tmp/other/same.txt"} {
					if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(p, []byte("data"), 0o644); err != nil {
						t.Fatal(err)
					}
				}
			}
			rc, rcCancel := context.WithTimeout(context.Background(), refuseBound) // every leg is bounded
			defer rcCancel()
			if tc.ctx != nil {
				rc = tc.ctx // the J/L legs' bounded ctx overrides the default
			}
			out, err := x.r.request(rc, "peer", "cap", nil, RequestOptions{Attachments: tc.items})
			if err == nil {
				t.Fatalf("the request was not refused; outcome: %+v", out)
			}
			// The peer's inbox holds no envelope.
			entries, _ := os.ReadDir(x.inbox)
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".json") {
					t.Fatalf("the refusal left an envelope in the inbox: %s", e.Name())
				}
			}
			// The forum holds nothing from that call.
			forumEntries, _ := os.ReadDir(filepath.Join(x.root, FolderForum))
			for _, e := range forumEntries {
				if e.IsDir() && strings.HasSuffix(e.Name(), ".req") {
					t.Fatalf("the refusal left a <rid>.req/ folder in the forum: %s", e.Name())
				}
			}
			// No outreq line: a refusal happens before the exchange begins (J).
			dr, err := ReadDiarium(x.agentDir)
			if err != nil {
				t.Fatal(err)
			}
			for _, line := range dr.Lines {
				if line.Event == "outreq" {
					t.Fatalf("the refusal left an outreq line in the diarium: %s", line.EventData)
				}
			}
		})
	}
	// The call cancelled while a generator waits.
	t.Run("a call cancelled while a generator waits", func(t *testing.T) {
		events := make(chan Event, 64)
		x := newReqTest(t, "me", "peer", events)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan struct{})
		go func() {
			_, _ = x.r.request(ctx, "peer", "cap", nil, RequestOptions{Attachments: []Attachment{
				GeneratedAttachment("slow.txt", func(ctx context.Context) ([]byte, error) {
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-time.After(500 * time.Millisecond):
						return []byte("slow"), nil
					}
				}),
			}})
			close(done)
		}()
		time.Sleep(50 * time.Millisecond) // let the generator start waiting
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the request never returned after the cancellation")
		}
		entries, _ := os.ReadDir(x.inbox)
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".json") {
				t.Fatalf("the cancellation left an envelope in the inbox: %s", e.Name())
			}
		}
		forumEntries, _ := os.ReadDir(filepath.Join(x.root, FolderForum))
		for _, e := range forumEntries {
			if e.IsDir() && strings.HasSuffix(e.Name(), ".req") {
				t.Fatalf("the cancellation left a <rid>.req/ folder in the forum: %s", e.Name())
			}
		}
	})
}

// TestRequestResponseAttachmentNameBreakingC1IsLeftOut (K: C1 on the requestor's response side):
// a hand-crafted response envelope whose attachments list has a valid name alongside ../evil.txt.
// The library leaves the breaking name out of the outcome and the callback, and logs exactly one
// event naming the rid and the rejected name. The library does not check that the valid file
// exists: the receiver owns that, and the callback reads it.
func TestRequestResponseAttachmentNameBreakingC1IsLeftOut(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	x.r.st.config.ConfirmTimeout = 120 * time.Second // the A3 deadline is 105s ahead: it never fires
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var cbNames []string
	type res struct {
		outcome Outcome
		err     error
	}
	done := make(chan res, 1)
	go func() {
		out, err := x.r.request(ctx, "peer", "cap", nil, RequestOptions{
			OnAttachments: func(cbCtx context.Context, rid RID, names, paths []string) error {
				cbNames = append([]string{}, names...)
				return nil
			},
		})
		done <- res{out, err}
	}()
	rid := waitForRequest(t, x.inbox)
	x.answer(rid, ResponseBody{
		TS: time.Now().Unix(), Nonce: newNonce(),
		Result:      json.RawMessage(`{"ok":true}`),
		Attachments: []string{string(rid) + ".res/ok.txt", "../evil.txt"},
	})
	var out Outcome
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("the request failed: %v", r.err)
		}
		out = r.outcome
	case <-time.After(10 * time.Second): // named bound
		t.Fatal("the request never returned")
	}
	if out.FinalStatus != FinalConfirmed {
		t.Fatalf("want confirmed, got %s", out.FinalStatus)
	}
	// The outcome lists only the valid name.
	want := string(rid) + ".res/ok.txt"
	if len(out.Attachments) != 1 || out.Attachments[0] != want {
		t.Fatalf("the outcome's attachments: %v (want [%s]: the C1-breaking name is left out)", out.Attachments, want)
	}
	// The callback got only the valid name and its forum path.
	if len(cbNames) != 1 || cbNames[0] != want {
		t.Fatalf("the callback's names: %v (want [%s]: the C1-breaking name is left out)", cbNames, want)
	}
	// Exactly one log event names the rejected name, and it names the rid too.
	if got := x.logs.count("../evil.txt"); got != 1 {
		t.Fatalf("got %d log events naming the rejected name, want 1", got)
	}
	for _, line := range x.logs.lines() {
		if strings.Contains(line, "../evil.txt") && !strings.Contains(line, string(rid)) {
			t.Fatalf("the log event names the rejected name without the rid: %q", line)
		}
	}
}

// TestRequestorCallbackStartsAfterStop : a callback that starts after stop() gets a ctx
// that is Done at once — the registration path fires the signal for a stopped requestor. The
// control leg proves the row is about the stop, not about the deadline: without a stop, the same
// ctx is not Done within 300 ms (the deadline is 105 s ahead).
func TestRequestorCallbackStartsAfterStop(t *testing.T) {
	t.Run("after stop: the ctx is Done at once", func(t *testing.T) {
		events := make(chan Event, 64)
		x := newReqTest(t, "me", "peer", events)
		x.r.st.config.ConfirmTimeout = 120 * time.Second // the deadline is 105s ahead: only a stop can fire the signal
		x.r.stop()
		ctx, cancel := x.r.callbackCtx(&outbound{rid: newULID(time.Now())}, &ResponseBody{TS: time.Now().Unix()})
		defer cancel()
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond): // named bound
			t.Fatal("the callback ctx was not Done within 100 ms of starting after stop(): a registration after a stop must fire its signal at once")
		}
	})
	t.Run("without stop: the ctx is not Done within 300 ms", func(t *testing.T) {
		events := make(chan Event, 64)
		x := newReqTest(t, "me", "peer", events)
		x.r.st.config.ConfirmTimeout = 120 * time.Second // the deadline is 105s ahead: the control leg
		ctx, cancel := x.r.callbackCtx(&outbound{rid: newULID(time.Now())}, &ResponseBody{TS: time.Now().Unix()})
		defer cancel()
		select {
		case <-ctx.Done():
			t.Fatal("the callback ctx was Done before the 300 ms bound: without a stop, only the deadline can fire, and it is 105 s away")
		case <-time.After(300 * time.Millisecond): // named bound
		}
	})
	// The same registration with ConfirmTimeout 1.5 s — below the 15 s margin, so the deadline
	// signal is already full (a blocking send there would hang). callbackCtx must return within
	// the named bound (a blocking send on the full signal would hold mu for ever), its ctx must be
	// Done, and outboundCount must then return within the named bound (mu is free). Every wait is
	// bounded, so a deadlock fails by name; the mutex probe says which half broke.
	t.Run("after stop with a full signal: callbackCtx returns and mu is free", func(t *testing.T) {
		events := make(chan Event, 64)
		x := newReqTest(t, "me", "peer", events)
		x.r.st.config.ConfirmTimeout = 1500 * time.Millisecond // below the 15 s margin: the deadline has passed, the signal is full
		x.r.stop()
		type ctxRes struct {
			ctx    context.Context
			cancel context.CancelFunc
		}
		ctxCh := make(chan ctxRes, 1)
		go func() {
			ctx, cancel := x.r.callbackCtx(&outbound{rid: newULID(time.Now())}, &ResponseBody{TS: time.Now().Unix()})
			ctxCh <- ctxRes{ctx, cancel}
		}()
		var res ctxRes
		select {
		case res = <-ctxCh:
		case <-time.After(100 * time.Millisecond): // named bound
			t.Fatal("callbackCtx did not return within 100 ms of starting after stop() with a full signal: it must not block while holding mu")
		}
		defer res.cancel()
		select {
		case <-res.ctx.Done():
		case <-time.After(100 * time.Millisecond): // named bound
			t.Fatal("the callback ctx was not Done within 100 ms: a signal registered after stop() must be fired")
		}
		countCh := make(chan int, 1)
		go func() { countCh <- x.r.outboundCount() }()
		select {
		case <-countCh:
		case <-time.After(100 * time.Millisecond): // named bound
			t.Fatal("outboundCount did not return within 100 ms: callbackCtx left mu held")
		}
	})
}

// fullSignalStopBound is the named bound on the stop() call in TestRequestorStopFiresAFullSignal: stop() must
// not block on firing a full signal.
const fullSignalStopBound = 2 * time.Second

// TestRequestorStopFiresAFullSignal: stop() fires a deadline signal that is already full.
// A callback ctx is registered with ConfirmTimeout 1.5 s (the deadline instant has passed, so the
// signal is full at registration — a state callbackCtx must survive). That signal's
// draining goroutine (the one callbackCtx starts to cancel the ctx) receives from the signal and
// calls the context's cancel; the removal from r.deadlineSignals happens in the returned cancel
// function, under r.mu. The drain races stop(), so a full signal at stop() time is a window, and
// the constructed undrained signal is that window's deterministic form. Production reaches the same
// state by two routes: (a) the deadline AfterFunc has fired and the callback goroutine has not yet
// received, and (b) the deadline instant had already passed at registration (the r.stopped branch
// or the at-once send filled it) and the goroutine has not yet been scheduled. stop()'s loop must
// fire every registered signal without blocking, and this undrained one is what pins the
// blocking-send bug deterministically. stop() is called once, from a goroutine, waited on the
// named bound. After it returns: the ctx is Done, and outboundCount() — in a goroutine, bounded at
// the named 100 ms — returns, proving r.mu is free.
func TestRequestorStopFiresAFullSignal(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	x.r.st.config.ConfirmTimeout = 1500 * time.Millisecond // below the margin: the deadline has passed, the signal is full
	bodyTS := time.Now().Unix()
	ctx, cancel := x.r.callbackCtx(&outbound{rid: newULID(time.Now())}, &ResponseBody{TS: bodyTS})
	// No deferred cancel(): the returned cancel locks r.mu, and if stop() ever held
	// r.mu for ever, so a deferred cancel would hang the test goroutine. The ctx is cancelled by the
	// draining goroutine callbackCtx started; that goroutine could leak in that case, which is acceptable in a test.
	_ = cancel
	// A second, full signal with no draining goroutine: stop()'s loop must fire it without blocking.
	stuck := make(chan struct{}, 1)
	stuck <- struct{}{} // full
	x.r.mu.Lock()
	x.r.deadlineSignals[stuck] = struct{}{}
	x.r.mu.Unlock()
	stopCh := make(chan struct{}, 1)
	go func() {
		x.r.stop()
		stopCh <- struct{}{}
	}()
	select {
	case <-stopCh:
	case <-time.After(fullSignalStopBound): // named bound
		t.Fatal("stop() did not return within the named bound: it must not block on firing a full signal")
	}
	select {
	case <-ctx.Done():
	case <-time.After(100 * time.Millisecond): // named bound
		t.Fatal("the callback ctx was not Done within 100 ms of stop(): stop() must fire the registered signal")
	}
	countCh := make(chan int, 1)
	go func() { countCh <- x.r.outboundCount() }()
	select {
	case <-countCh:
	case <-time.After(100 * time.Millisecond): // named bound
		t.Fatal("outboundCount did not return within 100 ms of stop(): stop() left mu held")
	}
}

// --- D-25 attachments: the requestor's callback ------------------------

// TestRequestDeadlineSignal (D-25): the deadline signal fires at response.ts + 120s - 15s,
// measured with the agent's clock. (a) With the real clock the deadline is 105s in the future, so the
// signal is not fired when the callback starts (the callback's bounded wait runs to the bound).
// (b) With the requestor's clock pushed forward 110s the deadline is 5s in the past, so the signal
// fires at once; the callback waits on it (bounded) and returns promptly, and the outcome is confirmed.
func TestRequestDeadlineSignal(t *testing.T) {
	run := func(t *testing.T, pushedClock bool, signalBound time.Duration) {
		events := make(chan Event, 64)
		x := newReqTest(t, "me", "peer", events)
		x.r.st.config.ConfirmTimeout = 120 * time.Second // the protocol's: the deadline is 105s after the response
		if pushedClock {
			base := time.Now()
			// Push the requestor's clock forward 110s: the deadline (response.ts + 105s) is 5s in the
			// past. The harness wires st.now = cfg.Clock (the production seam, agent.go), so pushing
			// Config.Clock is enough.
			pushed := func() time.Time { return base.Add(110 * time.Second) }
			x.r.st.config.Clock = pushed
		}
		var waitDurNS atomic.Int64 // the time the callback spent waiting on the signal, in ns
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		type res struct {
			outcome Outcome
			err     error
		}
		done := make(chan res, 1)
		go func() {
			out, err := x.r.request(ctx, "peer", "cap", nil, RequestOptions{
				OnAttachments: func(cbCtx context.Context, rid RID, names, paths []string) error {
					start := time.Now()
					select {
					case <-cbCtx.Done():
					case <-time.After(signalBound): // named bound
					}
					waitDurNS.Store(int64(time.Since(start)))
					return nil
				},
			})
			done <- res{out, err}
		}()
		rid := waitForRequest(t, x.inbox)
		x.answer(rid, okBodyWithAttachment("me.res/report.txt"))
		select {
		case r := <-done:
			if r.err != nil {
				t.Fatalf("the request failed: %v", r.err)
			}
			if r.outcome.FinalStatus != FinalConfirmed {
				t.Fatalf("want confirmed, got %s", r.outcome.FinalStatus)
			}
		case <-time.After(10 * time.Second): // named bound
			t.Fatal("the request never returned")
		}
		d := time.Duration(waitDurNS.Load())
		if pushedClock {
			if d > time.Second {
				t.Fatalf("the callback waited %v on the signal, want < 1s (the signal fires at once when the clock is 110s ahead)", d)
			}
		} else {
			if d < signalBound/2 {
				t.Fatalf("the callback waited only %v on the signal, want ~%v (the deadline is 105s ahead, so it must not fire)", d, signalBound)
			}
		}
	}
	t.Run("real clock: not fired at start", func(t *testing.T) {
		run(t, false, 200*time.Millisecond) // the callback's bounded wait on the deadline signal
	})
	t.Run("pushed clock: fires at once", func(t *testing.T) {
		run(t, true, 5*time.Second) // the callback's bounded wait on the deadline signal
	})
	// The timer arms and fires. TS = now and ConfirmTimeout = the margin + 2 s (the library
	// constant, not a hard-coded 15 s), so the deadline is ~2 s ahead: the timer — not the
	// already-passed branch — is the one that must answer. These two legs are the only rows that arm
	// deadlineSignal's timer; both earlier legs use ConfirmTimeout 1.5 s, below the margin, so the
	// already-passed branch answers them and the timer is never created.
	t.Run("the timer is armed: not Done within 1 s", func(t *testing.T) {
		events := make(chan Event, 64)
		x := newReqTest(t, "me", "peer", events)
		x.r.st.config.ConfirmTimeout = attachmentsDeadlineMargin + 2*time.Second
		bodyTS := time.Now().Unix()
		ctx, cancel := x.r.callbackCtx(&outbound{rid: newULID(time.Now())}, &ResponseBody{TS: bodyTS})
		defer cancel()
		select {
		case <-ctx.Done():
			t.Fatal("the callback ctx was Done within 1 s of registration, want not Done (the deadline is ~2 s ahead: the timer, not the already-passed branch, must be arming)")
		case <-time.After(1 * time.Second): // named bound
			// not Done within 1 s: the timer is armed, the deadline is in the future
		}
	})
	t.Run("the timer fires: Done within 8 s", func(t *testing.T) {
		events := make(chan Event, 64)
		x := newReqTest(t, "me", "peer", events)
		x.r.st.config.ConfirmTimeout = attachmentsDeadlineMargin + 2*time.Second
		bodyTS := time.Now().Unix()
		ctx, cancel := x.r.callbackCtx(&outbound{rid: newULID(time.Now())}, &ResponseBody{TS: bodyTS})
		defer cancel()
		select {
		case <-ctx.Done():
			// the timer fired the signal at the deadline (~2 s after registration)
		case <-time.After(8 * time.Second): // named bound
			t.Fatal("the callback ctx was not Done within 8 s of registration: the deadline timer must have fired the signal at ~2 s")
		}
	})
}

// TestRequestCallbackErrorStillConfirmed (D-25): a callback that fails never stops the
// protocol. The outcome is still confirmed, the attachments error holds the callback's message, and
// exactly one log event names the rid.
func TestRequestCallbackErrorStillConfirmed(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	type res struct {
		outcome Outcome
		err     error
	}
	done := make(chan res, 1)
	go func() {
		out, err := x.r.request(ctx, "peer", "cap", nil, RequestOptions{
			OnAttachments: func(cbCtx context.Context, rid RID, names, paths []string) error {
				return fmt.Errorf("the callback failed for %s", rid)
			},
		})
		done <- res{out, err}
	}()
	rid := waitForRequest(t, x.inbox)
	x.answer(rid, okBodyWithAttachment("me.res/report.txt"))
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("the request failed: %v", r.err)
		}
		if r.outcome.FinalStatus != FinalConfirmed {
			t.Fatalf("want confirmed, got %s", r.outcome.FinalStatus)
		}
		if !strings.Contains(r.outcome.AttachmentsError, "the callback failed for "+string(rid)) {
			t.Fatalf("the attachments error does not hold the callback's message: %q", r.outcome.AttachmentsError)
		}
	case <-time.After(10 * time.Second): // named bound
		t.Fatal("the request never returned")
	}
	// Exactly one log event names the rid: drain the (now quiet) events channel, bounded.
	logCount := 0
	drainDeadline := time.Now().Add(2 * time.Second) // named bound
	for time.Now().Before(drainDeadline) {
		select {
		case e := <-events:
			if le, ok := e.(LogEvent); ok && strings.Contains(le.Message, string(rid)) {
				logCount++
			}
		case <-time.After(20 * time.Millisecond):
			// The channel is quiet: the request is complete and its events are drained.
			if logCount > 0 {
				goto drained
			}
			continue
		}
	}
drained:
	if logCount != 1 {
		t.Fatalf("want exactly one log event naming the rid, got %d", logCount)
	}
}

// TestRequestCallbackNotCalledWhenCancelled (D-25): with a raw test receiver, the requestor
// cancels; once <rid>.can.json appears the test writes a normal response that lists an attachment. The
// callback is never called (the request was cancelled) and the outcome is cancelled.
func TestRequestCallbackNotCalledWhenCancelled(t *testing.T) {
	events := make(chan Event, 64)
	x := newReqTest(t, "me", "peer", events)
	var mu sync.Mutex
	cbCalled := false
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	type res struct {
		outcome Outcome
		err     error
	}
	done := make(chan res, 1)
	go func() {
		out, err := x.r.request(ctx, "peer", "cap", nil, RequestOptions{
			OnAttachments: func(cbCtx context.Context, rid RID, names, paths []string) error {
				mu.Lock()
				cbCalled = true
				mu.Unlock()
				return nil
			},
		})
		done <- res{out, err}
	}()
	rid := waitForRequest(t, x.inbox)
	cancel() // the requestor cancels: it writes <rid>.can.json
	waitForFile(t, filepath.Join(x.inbox, string(rid)+".can.json"))
	// A normal response that lists an attachment (the "cancelled after the response" path).
	x.answer(rid, okBodyWithAttachment("me.res/report.txt"))
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("the request failed: %v", r.err)
		}
		if r.outcome.FinalStatus != FinalCancelled {
			t.Fatalf("want cancelled, got %s", r.outcome.FinalStatus)
		}
	case <-time.After(10 * time.Second): // named bound
		t.Fatal("the request never returned")
	}
	mu.Lock()
	defer mu.Unlock()
	if cbCalled {
		t.Fatal("the callback was called, want not called (the request was cancelled)")
	}
}

// TestRequestCallbackSkipsSymlinkOutOfForum (D-25): a raw receiver lists
// <rid>.res/z.txt (symlink to outside.txt) next to a regular <rid>.res/ok.txt. The callback gets
// ok.txt only; one log event names the rid and z.txt. After the leg, outside.txt still exists.
func TestRequestCallbackSkipsSymlinkOutOfForum(t *testing.T) {
	// (d) a symlink to outside.txt next to a regular ok.txt: the callback gets ok.txt only.
	t.Run("symlink_out_of_forum", func(t *testing.T) {
		x := newReqTest(t, "me", "peer", make(chan Event, 64))
		outsideDir := t.TempDir()
		outsideFile := filepath.Join(outsideDir, "outside.txt")
		os.WriteFile(outsideFile, []byte("SECRET"), 0o644)
		var mu sync.Mutex
		var cbNames []string
		done := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{
			OnAttachments: func(_ context.Context, _ RID, names, _ []string) error {
				mu.Lock()
				cbNames = append([]string{}, names...)
				mu.Unlock()
				return nil
			},
		})
		rid := waitForRequest(t, x.inbox)
		resDir := filepath.Join(x.root, FolderForum, string(rid)+".res")
		os.MkdirAll(resDir, 0o755)
		os.Symlink(outsideFile, filepath.Join(resDir, "z.txt"))
		os.WriteFile(filepath.Join(resDir, "ok.txt"), []byte("OK"), 0o644)
		x.answer(rid, ResponseBody{
			TS: time.Now().Unix(), Nonce: newNonce(), Result: json.RawMessage(`{"ok":true}`),
			Attachments: []string{string(rid) + ".res/z.txt", string(rid) + ".res/ok.txt"},
		})
		select {
		case <-done:
		case <-time.After(answerBound):
			t.Fatalf("the exchange never came back within %s", answerBound)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(cbNames) != 1 || cbNames[0] != string(rid)+".res/ok.txt" {
			t.Fatalf("callback got %v, want only %q", cbNames, string(rid)+".res/ok.txt")
		}
		if n := x.logs.count("z.txt"); n != 1 {
			t.Fatalf("want 1 log naming z.txt, got %d", n)
		}
		if n := x.logs.count(string(rid)); n < 1 {
			t.Fatalf("want log naming the rid, got %d", n)
		}
		if d, e := os.ReadFile(outsideFile); e != nil || string(d) != "SECRET" {
			t.Fatalf("outside.txt modified: %v %q", e, d)
		}
	})
	// (f) a broken link (dangling) next to a regular ok.txt: the exchange confirms, the callback
	// gets ok.txt only, and exactly one log event names dangling (the A1 skip line).
	t.Run("broken_link_in_response", func(t *testing.T) {
		x := newReqTest(t, "me", "peer", make(chan Event, 64))
		var mu sync.Mutex
		var cbNames []string
		var cbPaths []string
		done := runRequest(t, x.r, "peer", "cap", nil, RequestOptions{
			OnAttachments: func(_ context.Context, _ RID, names, paths []string) error {
				mu.Lock()
				cbNames = append([]string{}, names...)
				cbPaths = append([]string{}, paths...)
				mu.Unlock()
				return nil
			},
		})
		rid := waitForRequest(t, x.inbox)
		resDir := filepath.Join(x.root, FolderForum, string(rid)+".res")
		os.MkdirAll(resDir, 0o755)
		okBytes := []byte("OK-BYTES")
		os.WriteFile(filepath.Join(resDir, "ok.txt"), okBytes, 0o644)
		// dangling: a symlink to a path that does not exist.
		os.Symlink(filepath.Join(t.TempDir(), "no-such-file"), filepath.Join(resDir, "dangling"))
		x.answer(rid, ResponseBody{
			TS: time.Now().Unix(), Nonce: newNonce(), Result: json.RawMessage(`{"ok":true}`),
			Attachments: []string{string(rid) + ".res/dangling", string(rid) + ".res/ok.txt"},
		})
		select {
		case <-done:
		case <-time.After(answerBound):
			t.Fatalf("the exchange never came back within %s (A4: a skipped attachment never stops the protocol)", answerBound)
		}
		mu.Lock()
		defer mu.Unlock()
		// The callback is called once, gets ok.txt only (dangling is absent).
		if len(cbNames) != 1 || cbNames[0] != string(rid)+".res/ok.txt" {
			t.Fatalf("callback got %v, want only %q", cbNames, string(rid)+".res/ok.txt")
		}
		// The callback's path for ok.txt has the exact bytes.
		if len(cbPaths) != 1 {
			t.Fatalf("callback got %d paths, want 1", len(cbPaths))
		}
		if d, e := os.ReadFile(cbPaths[0]); e != nil || !bytes.Equal(d, okBytes) {
			t.Fatalf("ok.txt bytes wrong: %v %q", e, d)
		}
		// Exactly one log event names dangling (the A1 skip line).
		if n := x.logs.count("dangling"); n != 1 {
			t.Fatalf("want exactly 1 log naming dangling, got %d", n)
		}
	})
}
