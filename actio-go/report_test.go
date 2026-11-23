// Tests of what an agent reports about itself (D-26): Report, ReportWork, the two new busy
// conditions of D-8 as amended, the coalesced report publish and its debounce window, the reported
// status.json fields, the call-site rejections, the lifecycle of the reports, and the enabled state
// with its event. Only observable behaviour is asserted: status.json content and its writes, the
// diarium status lines, the event stream, and the errors with errors.Is.
package actio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

// reportBound is the named bound of every wait in these tests: a report's publish is local file work,
// and a busy flip has one status write behind it.
const reportBound = 10 * time.Second

// reportDebounce is the debounce window most of these tests run with.
const reportDebounce = 100 * time.Millisecond

// reportQuiet is the negative window of the "nothing more is published" assertions: three debounce
// windows, so a second timer, or a publish that ignored the debounce, would land inside it. A
// negative assertion has nothing to poll for, so this is the one sleep the testing rules allow.
const reportQuiet = 3 * reportDebounce

// coalesceDebounce is scenario 5's debounce window: wide enough that a publish at once and a
// publish after the window cannot be confused, and coalesceQuiet its negative window.
const (
	coalesceDebounce = 300 * time.Millisecond
	coalesceQuiet    = 4 * coalesceDebounce
)

// reportTimers sets the two timers a report test watches: the heartbeat, so that only a kick or the
// debounce can publish, and the report debounce.
func reportTimers(heartbeat, debounce time.Duration) func(*Options) {
	return func(o *Options) {
		o.Config.HeartbeatInterval = heartbeat
		o.Config.ReportDebounce = debounce
	}
}

// readStatus reads and decodes one agent's status.json.
func readStatus(t *testing.T, root, id string) Status {
	t.Helper()
	var s Status
	readJSON(t, filepath.Join(root, id, "status.json"), &s)
	return s
}

// statusKeys reads the keys status.json has, so an assertion can tell an absent field from an empty
// or false one.
func statusKeys(t *testing.T, root, id string) map[string]bool {
	t.Helper()
	var raw map[string]json.RawMessage
	readJSON(t, filepath.Join(root, id, "status.json"), &raw)
	keys := make(map[string]bool, len(raw))
	for key := range raw {
		keys[key] = true
	}
	return keys
}

// countsOf returns one capability's counters from a status, and whether it has an entry.
func countsOf(status Status, name string) (CapabilityStatus, bool) {
	for _, entry := range status.CapabilityStatus {
		if entry.Name == name {
			return entry, true
		}
	}
	return CapabilityStatus{}, false
}

// wantCounts waits until status.json carries exactly these counters for one capability.
func wantCounts(t *testing.T, root, id, name string, running, queue int) {
	t.Helper()
	waitFor(t, reportBound, fmt.Sprintf("%s's %s counters to be %d/%d", id, name, running, queue), func() bool {
		entry, ok := countsOf(readStatus(t, root, id), name)
		return ok && entry.Running == running && entry.Queue == queue
	})
}

// holdCap is the capability whose handler the test holds, so an inbound exchange stays in flight.
func holdCap() Capability {
	return Capability{
		Name:        "hold",
		Description: "waits until the test lets it go",
		Parameters:  json.RawMessage(`{"type":"object"}`),
		Actio:       CapabilityActio{Result: json.RawMessage(`{"type":"object"}`)},
	}
}

// holdInbound registers `hold` on solo, starts a peer and then solo, and holds one inbound exchange
// on solo: one handler in A1, and no outbound exchange of solo's own, so the idle→busy flip publishes
// the counters. The exchange stays in flight until the returned release is called; the outcome
// arrives on the returned channel.
func holdInbound(t *testing.T, root string, solo *Agent) (release func(), outcome <-chan Outcome) {
	t.Helper()
	peer := newTestAgent(t, root, "peer", nil)
	if err := peer.Start(startCtx(t)); err != nil {
		t.Fatalf("Start(peer): %v", err)
	}
	entered := make(chan struct{})
	letGo := make(chan struct{})
	if err := solo.Capability(holdCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		close(entered)
		select {
		case <-letGo:
		case <-ctx.Done():
		}
		return map[string]any{}, nil
	}); err != nil {
		t.Fatalf("Capability(hold): %v", err)
	}
	if err := solo.Start(startCtx(t)); err != nil {
		t.Fatalf("Start(solo): %v", err)
	}
	waitFor(t, reportBound, "peer to discover solo", func() bool {
		_, ok := peer.Agmen()["solo"]
		return ok
	})
	out := make(chan Outcome, 1)
	go func() {
		outcome, err := peer.Request(ctxN(30*time.Second), "solo", "hold", map[string]any{}, RequestOptions{Timeout: 30 * time.Second})
		if err != nil {
			t.Errorf("Request(solo, hold): %v", err)
		}
		out <- outcome
	}()
	select {
	case <-entered:
	case <-time.After(reportBound):
		t.Fatalf("the held handler never started within %s", reportBound)
	}
	var once sync.Once
	release = func() { once.Do(func() { close(letGo) }) }
	t.Cleanup(release) // runs before the agents' own stop: the exchange must settle first
	return release, out
}

// releaseAndWait releases a held handler and waits for its exchange to finish.
func releaseAndWait(t *testing.T, release func(), outcome <-chan Outcome) {
	t.Helper()
	release()
	select {
	case out := <-outcome:
		if out.FinalStatus != "confirmed" {
			t.Fatalf("the held exchange ended %q, want confirmed", out.FinalStatus)
		}
	case <-time.After(reportBound):
		t.Fatalf("the held exchange did not settle within %s", reportBound)
	}
}

// recordEnableEvents collects the EnableEvent values an agent emits, in order.
func recordEnableEvents(a *Agent) func() []bool {
	var mu sync.Mutex
	var events []bool
	a.OnEvent(func(e Event) {
		if enable, ok := e.(EnableEvent); ok {
			mu.Lock()
			events = append(events, enable.Enabled)
			mu.Unlock()
		}
	})
	return func() []bool {
		mu.Lock()
		defer mu.Unlock()
		return append([]bool(nil), events...)
	}
}

// watchStatusWrites counts the writes of one agent's status.json: each write is one rename into
// place, so one Create event of that name in the agent's folder. Arm it before the action it counts;
// the returned reader is safe from the test goroutine.
func watchStatusWrites(t *testing.T, folder string) func() int {
	t.Helper()
	w, err := fsnotify.NewWatcher()
	if err != nil {
		t.Fatalf("open the status watcher: %v", err)
	}
	if err := w.Add(folder); err != nil {
		t.Fatalf("subscribe the status watcher to %s: %v", folder, err)
	}
	var mu sync.Mutex
	count := 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case ev, ok := <-w.Events:
				if !ok {
					return
				}
				if ev.Op.Has(fsnotify.Create) && filepath.Base(ev.Name) == "status.json" {
					mu.Lock()
					count++
					mu.Unlock()
				}
			case <-w.Errors:
			}
		}
	}()
	t.Cleanup(func() {
		w.Close()
		<-done
	})
	return func() int {
		mu.Lock()
		defer mu.Unlock()
		return count
	}
}

// inboxUnwatched reports whether the receiver has unsubscribed the inbox: the receiver's stop begins
// with it, which is after the stop's step 1, where the reports are cleared. The watcher's own lock
// makes the read race-free, so a test can wait for it while a Stop runs on another goroutine.
func inboxUnwatched(a *Agent) bool {
	st := a.cur()
	w := st.watch
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.folders[st.folders.inbox] == nil
}

// commandedPair starts beta, commandable by alpha, and then alpha, and waits until alpha sees beta.
// Beta starts first so alpha's own first scan finds it: the nuntium debounce would hide it otherwise.
// beforeBeta runs before beta starts, which is when capabilities are registered.
func commandedPair(t *testing.T, root string, mutateBeta func(*Options), beforeBeta func(*Agent)) (beta, alpha *Agent) {
	t.Helper()
	beta = newTestAgent(t, root, "beta", func(o *Options) {
		o.AcceptsCommandsFrom = []string{"alpha"}
		if mutateBeta != nil {
			mutateBeta(o)
		}
	})
	if beforeBeta != nil {
		beforeBeta(beta)
	}
	if err := beta.Start(startCtx(t)); err != nil {
		t.Fatalf("Start(beta): %v", err)
	}
	alpha = newTestAgent(t, root, "alpha", nil)
	if err := alpha.Start(startCtx(t)); err != nil {
		t.Fatalf("Start(alpha): %v", err)
	}
	waitFor(t, reportBound, "alpha to discover beta", func() bool {
		_, ok := alpha.Agmen()["beta"]
		return ok
	})
	return beta, alpha
}

// waitRestarted waits until a restart's stop has published its inactive and the fresh run has
// published a status line of its own. A fresh run arms its receiver before that write, so a request
// sent now is served by the new run, never by the one being torn down: a Stop that landed inside a
// start in flight is what the wait rules out.
func waitRestarted(t *testing.T, root, id string) {
	t.Helper()
	waitFor(t, reportBound, "the restarted run of "+id+" to publish a status", func() bool {
		states := diariumStates(t, root, id)
		for i, state := range states {
			if state == "inactive" && i < len(states)-1 {
				return true
			}
		}
		return false
	})
}

// servesAgain is a round trip that only succeeds once the restarted agent's receiver is armed and
// serving: it is what waitRestarted's reader checks from the caller's side.
func servesAgain(t *testing.T, alpha *Agent, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	out, err := alpha.Request(ctx, "beta", name, map[string]any{"text": "up"}, RequestOptions{Timeout: 10 * time.Second})
	if err != nil || out.FinalStatus != "confirmed" {
		t.Fatalf("the restarted agent does not serve again: %v %+v", err, out)
	}
}

// announceMtime is the mod time of one agent's announce file. A test waits for it to move when a
// command must have finished, so a "no event" assertion is made after the command ran.
func announceMtime(t *testing.T, root, id string) time.Time {
	t.Helper()
	info, err := os.Stat(filepath.Join(root, "nuntium", id+".n.json"))
	if err != nil {
		t.Fatalf("stat the announce file of %s: %v", id, err)
	}
	return info.ModTime()
}

// --- the shared scenarios (D-26) ---------------------------------------------------------------

// TestAgentReport01BusyFlipNoExchange: a reported busy drives busy and idle with no exchange in
// flight, each flip with its diarium line and its StatusEvent. The heartbeat is an hour: only a
// kick can publish them.
func TestAgentReport01BusyFlipNoExchange(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	events := recordStatusEvents(a)
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := strings.Join(diariumStates(t, root, "solo"), ","); got != "idle" {
		t.Fatalf("status lines after Start: %s, want idle", got)
	}
	if err := a.Report(WithBusy(true)); err != nil {
		t.Fatalf("Report(busy): %v", err)
	}
	waitFor(t, reportBound, "status.json to say busy", func() bool { return statusState(t, root, "solo") == "busy" })
	wantStates(t, root, "solo", events, "idle", "busy")
	if err := a.Report(WithBusy(false)); err != nil {
		t.Fatalf("Report(not busy): %v", err)
	}
	waitFor(t, reportBound, "status.json to say idle", func() bool { return statusState(t, root, "solo") == "idle" })
	wantStates(t, root, "solo", events, "idle", "busy", "idle")
	time.Sleep(reportQuiet) // a settled state gains no further line or event
	wantStates(t, root, "solo", events, "idle", "busy", "idle")
}

// TestAgentReport02ReportedFalseNeverForcesIdle: the four busy conditions are ORed, so a reported
// busy=false cannot outrank an exchange in flight, and it changes no state.
func TestAgentReport02ReportedFalseNeverForcesIdle(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	events := recordStatusEvents(a)
	release, outcome := holdInbound(t, root, a)
	waitFor(t, reportBound, "the held exchange to be busy", func() bool { return statusState(t, root, "solo") == "busy" })
	wantCounts(t, root, "solo", "hold", 1, 0)
	if err := a.Report(WithBusy(false)); err != nil {
		t.Fatalf("Report(not busy): %v", err)
	}
	time.Sleep(reportQuiet) // three windows with the exchange still running
	if got := statusState(t, root, "solo"); got != "busy" {
		t.Fatalf("status during the exchange: %q, want busy (a reported false cannot outrank it)", got)
	}
	wantStates(t, root, "solo", events, "idle", "busy")
	releaseAndWait(t, release, outcome)
	waitFor(t, reportBound, "status.json to say idle after the exchange", func() bool { return statusState(t, root, "solo") == "idle" })
	wantStates(t, root, "solo", events, "idle", "busy", "idle")
}

// TestAgentReport03ReportWorkAddsToTheCounts: a reported running adds to the handler the library
// counts, a reported queue is capability_status.queue, and reported running work holds the state.
func TestAgentReport03ReportWorkAddsToTheCounts(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	events := recordStatusEvents(a)
	release, outcome := holdInbound(t, root, a)
	waitFor(t, reportBound, "the held exchange to be busy", func() bool { return statusState(t, root, "solo") == "busy" })
	wantCounts(t, root, "solo", "hold", 1, 0)
	if err := a.ReportWork("hold", 2, 3); err != nil { // two accepted jobs, plus the handler in A1
		t.Fatalf("ReportWork: %v", err)
	}
	wantCounts(t, root, "solo", "hold", 3, 3)
	if got := statusState(t, root, "solo"); got != "busy" {
		t.Fatalf("status with reported running work: %q, want busy", got)
	}
	releaseAndWait(t, release, outcome)
	time.Sleep(reportQuiet) // the handler is gone, the reported work is not: still busy
	if got := statusState(t, root, "solo"); got != "busy" {
		t.Fatalf("status after the handler returned: %q, want busy (the reported running work holds it)", got)
	}
	if err := a.ReportWork("hold", 0, 0); err != nil { // the agent says its work is done
		t.Fatalf("ReportWork(done): %v", err)
	}
	waitFor(t, reportBound, "status.json to say idle again", func() bool { return statusState(t, root, "solo") == "idle" })
	wantCounts(t, root, "solo", "hold", 0, 0)
	wantStates(t, root, "solo", events, "idle", "busy", "idle") // one line per flip
}

// TestAgentReport04CountsOnlyChangeGetsNoLine: a counts-only change is published within the
// debounce, with no diarium status line. The heartbeat is an hour: the publish is the debounce's.
func TestAgentReport04CountsOnlyChangeGetsNoLine(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	events := recordStatusEvents(a)
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := a.ReportWork("echo", 0, 4); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	wantCounts(t, root, "solo", "echo", 0, 4)
	if got := statusState(t, root, "solo"); got != "idle" {
		t.Fatalf("status with a backlog only: %q, want idle", got)
	}
	wantStates(t, root, "solo", events, "idle") // the coalesced publish wrote no line
}

// TestAgentReport05CoalescesIntoOneWrite: many changes inside one debounce window cost one status
// write, carrying the last values. The count is the test's own watcher's: the atomic write is one
// rename into place, so one Create event of status.json.
func TestAgentReport05CoalescesIntoOneWrite(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, coalesceDebounce))
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	writes := watchStatusWrites(t, filepath.Join(root, "solo"))
	for queue := 1; queue <= 5; queue++ {
		if err := a.ReportWork("echo", 0, queue); err != nil {
			t.Fatalf("ReportWork(%d): %v", queue, err)
		}
	}
	wantCounts(t, root, "solo", "echo", 0, 5)
	waitFor(t, reportBound, "the coalesced write's Create event", func() bool { return writes() >= 1 })
	time.Sleep(coalesceQuiet) // four whole windows with nothing left to publish
	if got := writes(); got != 1 {
		t.Fatalf("status.json writes for five reports in one window: %d, want 1", got)
	}
}

// TestAgentReport06HeartbeatCarriesTheReports: a heartbeat tick carries the reported values and
// adds no diarium line, whatever the debounce window says.
func TestAgentReport06HeartbeatCarriesTheReports(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(100*time.Millisecond, time.Hour))
	events := recordStatusEvents(a)
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := a.Report(WithMsg("3 workers, queue 12"), WithLoad(40), WithContention(true)); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if err := a.ReportWork("echo", 0, 7); err != nil { // counts only: no flip, so no immediate publish
		t.Fatalf("ReportWork: %v", err)
	}
	waitFor(t, reportBound, "the heartbeat to carry the reports", func() bool {
		status := readStatus(t, root, "solo")
		entry, ok := countsOf(status, "echo")
		return status.Msg == "3 workers, queue 12" && ok && entry.Queue == 7
	})
	status := readStatus(t, root, "solo")
	if status.Load == nil || *status.Load != 40 {
		t.Errorf("load = %v, want 40", status.Load)
	}
	if status.Contention == nil || !*status.Contention {
		t.Errorf("contention = %v, want true", status.Contention)
	}
	if status.Status != StatusIdle {
		t.Errorf("status = %q, want idle", status.Status)
	}
	wantStates(t, root, "solo", events, "idle") // a tick never adds a line
}

// TestAgentReport07RejectionsChangeNothing: every rejected call wraps ErrInvalidReport, and a later
// valid publish shows that none of them stored or wrote anything.
func TestAgentReport07RejectionsChangeNothing(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	nan := math.NaN()
	manyTasks := make([]StatusTask, 101)
	for i := range manyTasks {
		manyTasks[i] = StatusTask{Capability: "echo", Status: "running", Name: fmt.Sprintf("t%d", i)}
	}
	longMsg := strings.Repeat("é", 1001) // 1001 runes, 2002 bytes: runes are what is counted
	cases := []struct {
		what string
		call func() error
	}{
		{"an unregistered capability", func() error { return a.ReportWork("ghost", 1, 1) }},
		{"a negative running", func() error { return a.ReportWork("echo", -1, 0) }},
		{"a negative queue", func() error { return a.ReportWork("echo", 0, -1) }},
		{"a load above the schema maximum", func() error { return a.Report(WithLoad(101)) }},
		{"a negative load", func() error { return a.Report(WithLoad(-1)) }},
		{"a NaN load", func() error { return a.Report(WithLoad(math.NaN())) }},
		{"an infinite load", func() error { return a.Report(WithLoad(math.Inf(1))) }},
		{"a task with an empty capability", func() error {
			return a.Report(WithTasks([]StatusTask{{Status: "running"}}))
		}},
		{"a task with a status the schema rejects", func() error {
			return a.Report(WithTasks([]StatusTask{{Capability: "echo", Status: "almost"}}))
		}},
		{"a task naming an unregistered capability", func() error {
			return a.Report(WithTasks([]StatusTask{{Capability: "ghost", Status: "running"}}))
		}},
		{"a task with a NaN progress", func() error {
			return a.Report(WithTasks([]StatusTask{{Capability: "echo", Status: "running", Progress: &nan}}))
		}},
		{"a task with an eta the schema's pattern rejects", func() error {
			return a.Report(WithTasks([]StatusTask{{Capability: "echo", Status: "running", Eta: "2 min"}}))
		}},
		{"more tasks than the cap", func() error { return a.Report(WithTasks(manyTasks)) }},
		{"a msg longer than the cap", func() error { return a.Report(WithMsg(longMsg)) }},
		{"a msg that is not valid UTF-8", func() error { return a.Report(WithMsg(string([]byte{0xff, 0xfe}))) }},
		{"a nil option", func() error { return a.Report(nil) }},
	}
	for _, tc := range cases {
		if err := tc.call(); !errors.Is(err, ErrInvalidReport) {
			t.Errorf("%s: the call returned %v, want an error wrapping ErrInvalidReport", tc.what, err)
		}
	}
	// A later valid publish proves the rejected calls stored nothing.
	if err := a.Report(WithLoad(20)); err != nil {
		t.Fatalf("Report(load 20): %v", err)
	}
	waitFor(t, reportBound, "the valid load to reach status.json", func() bool {
		load := readStatus(t, root, "solo").Load
		return load != nil && *load == 20
	})
	status := readStatus(t, root, "solo")
	if keys := statusKeys(t, root, "solo"); keys["msg"] || keys["tasks"] || keys["contention"] {
		t.Errorf("a rejected call stored a field: %v", keys)
	}
	if status.Status != StatusIdle {
		t.Errorf("status = %q, want idle", status.Status)
	}
	if entry, ok := countsOf(status, "echo"); !ok || entry.Running != 0 || entry.Queue != 0 {
		t.Errorf("the counters after the rejections: %+v, want 0/0", entry)
	}
	if got := strings.Join(diariumStates(t, root, "solo"), ","); got != "idle" {
		t.Errorf("status lines: %s, want idle (a rejected call writes no line)", got)
	}
}

// TestAgentReport07AllOrNothing: a call that mixes a valid msg with an invalid task applies neither.
func TestAgentReport07AllOrNothing(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	err := a.Report(WithMsg("half applied"), WithTasks([]StatusTask{{Capability: "echo", Status: "almost"}}))
	if !errors.Is(err, ErrInvalidReport) {
		t.Fatalf("Report(msg + bad task) = %v, want an error wrapping ErrInvalidReport", err)
	}
	if err := a.Report(WithLoad(20)); err != nil { // a valid publish, to show what the rejected msg left behind
		t.Fatalf("Report(load 20): %v", err)
	}
	waitFor(t, reportBound, "the valid load to reach status.json", func() bool {
		load := readStatus(t, root, "solo").Load
		return load != nil && *load == 20
	})
	if keys := statusKeys(t, root, "solo"); keys["msg"] {
		t.Error("the rejected msg was stored: msg is in status.json")
	}
}

// TestAgentReport08ClearRemovesTheField: msg and contention set and published, then cleared, leave
// status.json, and a field the call did not mention keeps its value.
func TestAgentReport08ClearRemovesTheField(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := a.Report(WithMsg("working"), WithContention(true), WithLoad(55)); err != nil {
		t.Fatalf("Report: %v", err)
	}
	waitFor(t, reportBound, "msg to reach status.json", func() bool { return readStatus(t, root, "solo").Msg == "working" })
	status := readStatus(t, root, "solo")
	if status.Contention == nil || !*status.Contention || status.Load == nil || *status.Load != 55 {
		t.Fatalf("the first report: contention %v, load %v", status.Contention, status.Load)
	}
	if err := a.Report(ClearMsg(), ClearContention()); err != nil {
		t.Fatalf("Report(clears): %v", err)
	}
	waitFor(t, reportBound, "msg and contention to leave status.json", func() bool {
		keys := statusKeys(t, root, "solo")
		return !keys["msg"] && !keys["contention"]
	})
	time.Sleep(reportQuiet) // the keys stay out, and the unmentioned field keeps its value
	keys := statusKeys(t, root, "solo")
	if keys["msg"] || keys["contention"] {
		t.Errorf("a cleared field is still in status.json: %v", keys)
	}
	if load := readStatus(t, root, "solo").Load; load == nil || *load != 55 {
		t.Errorf("load = %v, want the 55 an unmentioned field keeps", load)
	}
}

// TestAgentReport09BeforeStartFeedsTheFirstStatus: reports made before Start are used by the first
// status, whose file, first diarium line and first StatusEvent are all busy (D-26, D-8).
func TestAgentReport09BeforeStartFeedsTheFirstStatus(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	events := recordStatusEvents(a)
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Report(WithBusy(true), WithMsg("backlog from before start")); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if err := a.ReportWork("echo", 1, 2); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "solo", "status.json")); err == nil {
		t.Fatal("a report before Start wrote status.json: the library is the only writer")
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := readStatus(t, root, "solo")
	if first.Status != StatusBusy {
		t.Errorf("the first status is %q, want busy: the reported work decides it", first.Status)
	}
	if first.Msg != "backlog from before start" {
		t.Errorf("the first status's msg: %q", first.Msg)
	}
	if entry, ok := countsOf(first, "echo"); !ok || entry.Running != 1 || entry.Queue != 2 {
		t.Errorf("the first status's counters: %+v, want 1/2", entry)
	}
	wantStates(t, root, "solo", events, "busy") // one line, one event, both busy
}

// TestAgentReport09StopClearsAndFreshStartIsIdle: Stop clears the reports, so C1 is inactive with no
// reported field, and a fresh start is idle: nothing of the stopped run survives (D-10).
func TestAgentReport09StopClearsAndFreshStartIsIdle(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	events := recordStatusEvents(a)
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := a.Report(WithBusy(true), WithMsg("saturated")); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if err := a.ReportWork("echo", 3, 6); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	waitFor(t, reportBound, "status.json to say busy", func() bool { return statusState(t, root, "solo") == "busy" })
	if err := a.Stop(startCtx(t), StopOptions{}); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	stopped := readStatus(t, root, "solo")
	if stopped.Status != StatusInactive {
		t.Errorf("C1 says %q, want inactive", stopped.Status)
	}
	if keys := statusKeys(t, root, "solo"); keys["msg"] {
		t.Error("C1 carries the stopped run's msg")
	}
	if entry, ok := countsOf(stopped, "echo"); !ok || entry.Running != 0 || entry.Queue != 0 {
		t.Errorf("C1's counters: %+v, want 0/0", entry)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("the fresh Start: %v", err)
	}
	fresh := readStatus(t, root, "solo")
	if fresh.Status != StatusIdle {
		t.Errorf("the fresh start is %q, want idle: no reported busy survived the stop", fresh.Status)
	}
	if keys := statusKeys(t, root, "solo"); keys["msg"] {
		t.Error("the fresh start carries the stopped run's msg")
	}
	if entry, ok := countsOf(fresh, "echo"); !ok || entry.Running != 0 || entry.Queue != 0 {
		t.Errorf("the fresh start's counters: %+v, want 0/0", entry)
	}
	wantStates(t, root, "solo", events, "idle", "busy", "inactive", "idle")
}

// TestAgentReport09RestartClearsTheReports: a restart command clears the reports too (D-10: fresh
// state). The test waits until the restarted run serves a request before it asserts or stops.
func TestAgentReport09RestartClearsTheReports(t *testing.T) {
	root := t.TempDir()
	beta, alpha := commandedPair(t, root, reportTimers(time.Hour, reportDebounce), func(beta *Agent) {
		if err := beta.Capability(echoCap(), echoOK); err != nil {
			t.Fatalf("Capability(echo): %v", err)
		}
	})
	if err := beta.Report(WithBusy(true), WithMsg("before the restart")); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if err := beta.ReportWork("echo", 2, 4); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	waitFor(t, reportBound, "beta's status.json to say busy", func() bool { return statusState(t, root, "beta") == "busy" })
	ctx := startCtx(t)
	if _, err := alpha.Command(ctx, "beta", "restart", map[string]any{"force": true, "delay": 0}); err != nil {
		t.Fatalf("Command(restart): %v", err)
	}
	waitRestarted(t, root, "beta")
	servesAgain(t, alpha, "echo")
	waitFor(t, reportBound, "beta's restarted status to say idle", func() bool { return statusState(t, root, "beta") == "idle" })
	// The round trip that proved the restarted run serves is a busy/idle pair of its own (D-8 may write
	// it to the diarium or coalesce it away), so the assertion is on the file the reports would reach.
	lines := strings.Join(diariumStates(t, root, "beta"), ",")
	if !strings.Contains(lines, "inactive") {
		t.Errorf("beta's status lines: %s, want the restart's inactive line among them", lines)
	}
	after := readStatus(t, root, "beta")
	if keys := statusKeys(t, root, "beta"); keys["msg"] {
		t.Error("the restarted run carries the reported msg")
	}
	if entry, ok := countsOf(after, "echo"); !ok || entry.Running != 0 || entry.Queue != 0 {
		t.Errorf("the restarted run's counters: %+v, want 0/0", entry)
	}
}

// TestAgentReport09GraceWaitStaysOutOfInactive: a report made during the stop's grace wait — after
// step 1 cleared the reports — stays out of C1's inactive and feeds the next start (D-9, D-26).
func TestAgentReport09GraceWaitStaysOutOfInactive(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", func(o *Options) {
		o.Config.HeartbeatInterval = time.Hour
		o.Config.ReportDebounce = reportDebounce
		o.Config.StopGrace = 5 * time.Second
	})
	// The exchange is the agent's own self-call: a peer's request would lose its response when the
	// stop archives the exchange before the peer reads it, and this test is about the reports.
	entered := make(chan struct{})
	letGo := make(chan struct{})
	if err := a.Capability(holdCap(), func(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
		close(entered)
		select {
		case <-letGo:
		case <-ctx.Done():
		}
		return map[string]any{}, nil
	}); err != nil {
		t.Fatalf("Capability(hold): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	callDone := make(chan struct{})
	go func() {
		defer close(callDone)
		// The stop abandons this exchange at the requestor: its outcome is the stop's business.
		_, _ = a.Request(ctxN(60*time.Second), a.cur().id, "hold", map[string]any{}, RequestOptions{Timeout: 0})
	}()
	select {
	case <-entered:
	case <-time.After(reportBound):
		t.Fatalf("the held handler never started within %s", reportBound)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- a.Stop(ctxN(60*time.Second), StopOptions{}) }()
	// The receiver's stop begins by unsubscribing the inbox, which is after step 1's clear: the
	// grace wait is running from here on.
	waitFor(t, reportBound, "the receiver's stop to begin", func() bool { return inboxUnwatched(a) })
	if err := a.Report(WithBusy(true), WithMsg("late"), WithLoad(40), WithContention(true),
		WithTasks([]StatusTask{{Capability: "hold", Status: "running"}})); err != nil {
		t.Fatalf("Report during the stop: %v", err)
	}
	if err := a.ReportWork("hold", 2, 5); err != nil {
		t.Fatalf("ReportWork during the stop: %v", err)
	}
	close(letGo)
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(reportBound):
		t.Fatalf("Stop did not return within %s", reportBound)
	}
	select {
	case <-callDone:
	case <-time.After(reportBound):
		t.Fatalf("the abandoned self-call did not return within %s", reportBound)
	}
	stoppedStatus := readStatus(t, root, "solo")
	if stoppedStatus.Status != StatusInactive {
		t.Errorf("C1 says %q, want inactive", stoppedStatus.Status)
	}
	if keys := statusKeys(t, root, "solo"); keys["msg"] || keys["load"] || keys["contention"] || keys["tasks"] {
		t.Errorf("C1 carries a report made during the stop: %v", keys)
	}
	if entry, ok := countsOf(stoppedStatus, "hold"); !ok || entry.Running != 0 || entry.Queue != 0 {
		t.Errorf("C1's counters: %+v, want the library's own 0/0", entry)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("the next Start: %v", err)
	}
	fresh := readStatus(t, root, "solo")
	if fresh.Status != StatusBusy {
		t.Errorf("the next start is %q, want busy: the stored busy report decides it", fresh.Status)
	}
	if fresh.Msg != "late" {
		t.Errorf("the next start's msg: %q, want late", fresh.Msg)
	}
	if entry, ok := countsOf(fresh, "hold"); !ok || entry.Running != 2 || entry.Queue != 5 {
		t.Errorf("the next start's counters: %+v, want 2/5", entry)
	}
}

// TestAgentReport10EnableEmitsAfterTheSpec: enable false sets Disabled and emits one EnableEvent
// after the spec is on disk; enable true emits the reverse; a repeated value emits nothing.
func TestAgentReport10EnableEmitsAfterTheSpec(t *testing.T) {
	root := t.TempDir()
	beta, alpha := commandedPair(t, root, nil, nil)
	events := recordEnableEvents(beta)
	// A listener that copies spec.json as the event arrives: D-26 puts the event after the command's
	// spec write, so the file must already carry the new disabled. A listener runs on the dispatch
	// goroutine, so it reports the bytes and the test decodes them.
	specAtEmit := make(chan []byte, 4)
	beta.OnEvent(func(e Event) {
		if _, ok := e.(EnableEvent); !ok {
			return
		}
		raw, err := os.ReadFile(filepath.Join(root, "beta", "spec.json"))
		if err != nil {
			raw = nil
		}
		specAtEmit <- raw
	})
	if beta.Disabled() {
		t.Fatal("a fresh agent reads as disabled")
	}
	if got := events(); len(got) != 0 {
		t.Fatalf("a fresh start emitted %v, want no EnableEvent", got)
	}
	ctx := startCtx(t)
	if _, err := alpha.Command(ctx, "beta", "enable", map[string]any{"enabled": false}); err != nil {
		t.Fatalf("Command(enable false): %v", err)
	}
	waitFor(t, reportBound, "the disable's EnableEvent", func() bool { return len(events()) == 1 })
	if got := events(); got[0] {
		t.Errorf("the first event: %v, want false", got[0])
	}
	if !beta.Disabled() {
		t.Error("Disabled is false after enable false")
	}
	select {
	case raw := <-specAtEmit:
		if disabled, ok := specDisabled(raw); !ok || !disabled {
			t.Errorf("spec.json at emit time: disabled %v (present %v), want disabled: true", disabled, ok)
		}
	case <-time.After(reportBound):
		t.Fatal("the listener saw no EnableEvent")
	}
	// The same value again: the command runs (its announce lands) and emits nothing.
	announced := announceMtime(t, root, "beta")
	if _, err := alpha.Command(ctx, "beta", "enable", map[string]any{"enabled": false}); err != nil {
		t.Fatalf("Command(enable false again): %v", err)
	}
	waitFor(t, reportBound, "the repeated enable's announce", func() bool {
		return announceMtime(t, root, "beta").After(announced)
	})
	time.Sleep(reportQuiet) // three windows: a repeated value emits nothing
	if got := events(); len(got) != 1 {
		t.Errorf("a repeated enable emitted %v, want nothing more", got[1:])
	}
	if _, err := alpha.Command(ctx, "beta", "enable", map[string]any{"enabled": true}); err != nil {
		t.Fatalf("Command(enable true): %v", err)
	}
	waitFor(t, reportBound, "the enable's EnableEvent", func() bool { return len(events()) == 2 })
	if got := events(); !got[1] {
		t.Errorf("the second event: %v, want true", got[1])
	}
	if beta.Disabled() {
		t.Error("Disabled is true after enable true")
	}
	select {
	case raw := <-specAtEmit:
		if disabled, _ := specDisabled(raw); disabled {
			t.Error("spec.json at the second emit still carries disabled: true")
		}
	case <-time.After(reportBound):
		t.Fatal("the listener saw no second EnableEvent")
	}
	if got := strings.Join(diariumStates(t, root, "beta"), ","); got != "idle" {
		t.Errorf("status lines: %s, want idle (the enable events cost no line)", got)
	}
}

// specDisabled decodes the disabled flag of spec.json's bytes, and whether the key is there.
func specDisabled(raw []byte) (disabled bool, present bool) {
	if raw == nil {
		return false, false
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return false, false
	}
	value, ok := m["disabled"]
	if !ok {
		return false, false
	}
	if err := json.Unmarshal(value, &disabled); err != nil {
		return false, true
	}
	return disabled, true
}

// TestAgentReport10EnableTrueOnAFreshAgentEmitsNothing: the state did not change, so there is no
// event, and Disabled stays false.
func TestAgentReport10EnableTrueOnAFreshAgentEmitsNothing(t *testing.T) {
	root := t.TempDir()
	beta, alpha := commandedPair(t, root, nil, nil)
	events := recordEnableEvents(beta)
	if _, err := alpha.Command(startCtx(t), "beta", "enable", map[string]any{"enabled": true}); err != nil {
		t.Fatalf("Command(enable true): %v", err)
	}
	waitFor(t, reportBound, "the spec to carry the command's false disabled", func() bool {
		var m map[string]json.RawMessage
		readJSON(t, filepath.Join(root, "beta", "spec.json"), &m)
		raw, ok := m["disabled"]
		if !ok {
			return false
		}
		disabled := true
		_ = json.Unmarshal(raw, &disabled)
		return !disabled
	})
	time.Sleep(reportQuiet) // three windows: no change, no event
	if got := events(); len(got) != 0 {
		t.Errorf("enable true on a fresh agent emitted %v, want nothing", got)
	}
	if beta.Disabled() {
		t.Error("Disabled is true after enable true")
	}
}

// TestAgentReport11RestartEmitsEnableTrue: a restart, and a caller's Stop then Start, emit
// EnableEvent{true} once when they clear a disabled flag (D-26, D-10).
func TestAgentReport11RestartEmitsEnableTrue(t *testing.T) {
	root := t.TempDir()
	beta, alpha := commandedPair(t, root, nil, func(beta *Agent) {
		if err := beta.Capability(echoCap(), echoOK); err != nil {
			t.Fatalf("Capability(echo): %v", err)
		}
	})
	events := recordEnableEvents(beta)
	ctx := startCtx(t)
	if _, err := alpha.Command(ctx, "beta", "enable", map[string]any{"enabled": false}); err != nil {
		t.Fatalf("Command(enable false): %v", err)
	}
	waitFor(t, reportBound, "the disable's EnableEvent", func() bool { return len(events()) == 1 })
	// The restart command (D-10) clears the flag, so it emits the change.
	if _, err := alpha.Command(ctx, "beta", "restart", map[string]any{"force": true, "delay": 0}); err != nil {
		t.Fatalf("Command(restart): %v", err)
	}
	waitRestarted(t, root, "beta")
	waitFor(t, reportBound, "the restart's EnableEvent", func() bool { return len(events()) == 2 })
	if got := events(); got[0] || !got[1] {
		t.Errorf("the events: %v, want [false true]", got)
	}
	if beta.Disabled() {
		t.Error("the restarted agent still reads as disabled")
	}
	servesAgain(t, alpha, "echo")
	waitFor(t, reportBound, "the restarted status to say idle", func() bool { return statusState(t, root, "beta") == "idle" })
	// A caller's Stop then Start does the same, whatever brought the start.
	if _, err := alpha.Command(ctx, "beta", "enable", map[string]any{"enabled": false}); err != nil {
		t.Fatalf("Command(enable false again): %v", err)
	}
	waitFor(t, reportBound, "the second disable's EnableEvent", func() bool { return len(events()) == 3 })
	if err := beta.Stop(startCtx(t), StopOptions{}); err != nil {
		t.Fatalf("Stop(beta): %v", err)
	}
	if err := beta.Start(startCtx(t)); err != nil {
		t.Fatalf("Start(beta): %v", err)
	}
	waitFor(t, reportBound, "the fresh start's EnableEvent", func() bool { return len(events()) == 4 })
	if got := events(); got[3] != true {
		t.Errorf("the fresh start's event: %v, want true", got[3])
	}
	if beta.Disabled() {
		t.Error("a fresh start clears the flag and reads as enabled")
	}
	time.Sleep(reportQuiet) // three windows: one Enable(true) per start that cleared the flag
	if got := events(); len(got) != 4 {
		t.Errorf("the events: %v, want exactly one Enable(true) per start", got)
	}
}

// TestAgentReport12ErrorStoresButNeverTransitions: in error a report stores its values and the
// debounce publishes them, but the state stays error and no diarium line appears (D-8, D-26).
func TestAgentReport12ErrorStoresButNeverTransitions(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	events := recordStatusEvents(a)
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := a.Fail("the disk is gone"); err != nil {
		t.Fatalf("Fail: %v", err)
	}
	waitFor(t, reportBound, "status.json to say error", func() bool { return statusState(t, root, "solo") == "error" })
	before := strings.Join(diariumStates(t, root, "solo"), ",")
	if err := a.Report(WithBusy(true), WithMsg("still working")); err != nil {
		t.Fatalf("Report: %v", err)
	}
	waitFor(t, reportBound, "the debounce to publish the report in error", func() bool {
		status := readStatus(t, root, "solo")
		return status.Msg == "still working"
	})
	if got := statusState(t, root, "solo"); got != "error" {
		t.Errorf("status after the report: %q, want error (no transition out of error)", got)
	}
	if got := strings.Join(diariumStates(t, root, "solo"), ","); got != before {
		t.Errorf("status lines: %s, want %s (no line in error)", got, before)
	}
	time.Sleep(reportQuiet) // the state stays error, and the values stay published
	status := readStatus(t, root, "solo")
	if status.Status != StatusError || status.Msg != "still working" {
		t.Errorf("after the quiet window: %q with msg %q, want error with the reported msg", status.Status, status.Msg)
	}
	for _, state := range events() {
		if state == "busy" {
			t.Errorf("a busy StatusEvent was emitted in error: %v", events())
		}
	}
}

// TestAgentReport13NothingArmedAfterStop: a report after Stop stores for the next start and writes
// nothing: no debounce timer survived the stop (D-9, D-26).
func TestAgentReport13NothingArmedAfterStop(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, coalesceDebounce))
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := a.Report(WithMsg("right before the stop")); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if err := a.ReportWork("echo", 0, 9); err != nil { // a debounce window is open when the stop runs
		t.Fatalf("ReportWork: %v", err)
	}
	if err := a.Stop(startCtx(t), StopOptions{}); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := statusState(t, root, "solo"); got != "inactive" {
		t.Fatalf("C1 is %q, want inactive", got)
	}
	writes := watchStatusWrites(t, filepath.Join(root, "solo"))
	if err := a.Report(WithMsg("after the stop"), WithBusy(true)); err != nil {
		t.Fatalf("Report after Stop: %v", err)
	}
	if err := a.ReportWork("echo", 1, 1); err != nil {
		t.Fatalf("ReportWork after Stop: %v", err)
	}
	time.Sleep(coalesceQuiet) // four debounce windows: no timer survived the stop
	if got := writes(); got != 0 {
		t.Fatalf("status.json writes after Stop: %d, want 0", got)
	}
	stopped := readStatus(t, root, "solo")
	if stopped.Status != StatusInactive {
		t.Errorf("the file after the after-stop reports: %q, want inactive", stopped.Status)
	}
	if keys := statusKeys(t, root, "solo"); keys["msg"] {
		t.Error("C1 carried the after-stop report")
	}
	if entry, ok := countsOf(stopped, "echo"); !ok || entry.Running != 0 || entry.Queue != 0 {
		t.Errorf("the stopped counters: %+v, want 0/0", entry)
	}
	if err := a.Start(startCtx(t)); err != nil { // the calls after the stop were kept for this start
		t.Fatalf("the next Start: %v", err)
	}
	fresh := readStatus(t, root, "solo")
	if fresh.Status != StatusBusy {
		t.Errorf("the next start is %q, want busy: the stored report made it so", fresh.Status)
	}
	if fresh.Msg != "after the stop" {
		t.Errorf("the next start's msg: %q, want 'after the stop'", fresh.Msg)
	}
	if entry, ok := countsOf(fresh, "echo"); !ok || entry.Running != 1 || entry.Queue != 1 {
		t.Errorf("the next start's counters: %+v, want 1/1", entry)
	}
}

// --- the Go-only cases (D-26) ------------------------------------------------------------------

// TestAgentReportTasksAreCopied: the tasks a report stores are a deep copy, so a caller mutating its
// slice or a Progress pointer after the call cannot change what is published (D-26).
func TestAgentReportTasksAreCopied(t *testing.T) {
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(time.Hour, reportDebounce))
	if err := a.Capability(echoCap(), echoOK); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	progress := 25.0
	tasks := []StatusTask{{Capability: "echo", Status: "running", Name: "batch-7", Progress: &progress}}
	if err := a.Report(WithTasks(tasks)); err != nil {
		t.Fatalf("Report: %v", err)
	}
	tasks[0].Status = "completed" // the caller's own copies, mutated after the call
	tasks[0].Name = "mutated by the caller"
	*tasks[0].Progress = 90
	waitFor(t, reportBound, "the reported task to reach status.json", func() bool {
		return len(readStatus(t, root, "solo").Tasks) == 1
	})
	time.Sleep(reportQuiet) // a later publish, if any, would carry the mutated values
	status := readStatus(t, root, "solo")
	if len(status.Tasks) != 1 {
		t.Fatalf("tasks in status.json: %+v, want one", status.Tasks)
	}
	task := status.Tasks[0]
	if task.Status != "running" || task.Name != "batch-7" {
		t.Errorf("the published task: %+v, want the values reported, not the caller's later ones", task)
	}
	if task.Progress == nil || *task.Progress != 25 {
		t.Errorf("the published progress: %v, want 25", task.Progress)
	}
}

// TestAgentReportConcurrentCallers: Report and ReportWork are safe from any goroutine (D-26, R8), and
// the last call per field wins. Run under -race: an unguarded write to the reports fails here.
func TestAgentReportConcurrentCallers(t *testing.T) {
	const workers = 8
	const callsPerWorker = 200
	root := t.TempDir()
	a := newTestAgent(t, root, "solo", reportTimers(20*time.Millisecond, 5*time.Millisecond))
	names := make([]string, workers)
	for i := range names {
		names[i] = fmt.Sprintf("work%d", i)
		cap := echoCap()
		cap.Name = names[i]
		if err := a.Capability(cap, echoOK); err != nil {
			t.Fatalf("Capability(%s): %v", names[i], err)
		}
	}
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	done := make(chan struct{})
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-done:
				return
			default:
				_ = a.Disabled()
			}
		}
	}()
	var workersDone sync.WaitGroup
	for i := 0; i < workers; i++ {
		workersDone.Add(1)
		go func(i int) {
			defer workersDone.Done()
			name := names[i]
			for call := 0; call < callsPerWorker; call++ {
				if call%2 == 0 {
					if err := a.Report(WithBusy(call%4 == 0), WithLoad(float64(call%100)), WithMsg(fmt.Sprintf("%d/%d", i, call))); err != nil {
						t.Errorf("Report(%d, %d): %v", i, call, err)
						return
					}
					continue
				}
				if err := a.ReportWork(name, call%3, call); err != nil {
					t.Errorf("ReportWork(%s, %d): %v", name, call, err)
					return
				}
			}
			// The last call of each worker, so each capability's final counters are known.
			if err := a.ReportWork(name, i+1, 100+i); err != nil {
				t.Errorf("ReportWork(last, %s): %v", name, err)
			}
		}(i)
	}
	workersDone.Wait()
	close(done)
	readers.Wait()
	for i, name := range names {
		wantCounts(t, root, "solo", name, i+1, 100+i)
	}
}
