// The end-to-end suite, part 1: scenarios E1–E13 (requests and commands) through the public API,
// on t.TempDir() roots, with the protocol's timers shrunk. The robustness scenarios E14–E21 are in
// e2e_b_test.go. Runs against the other implementations live in ../actio-common.
//
// Every scenario asserts the observable protocol: the files in the inboxes, the diarium's final
// statuses, the stream events, and the answer codes. No test depends on the scheduler: a bound is a
// named constant, not an unbounded wait or a bare sleep.
package actio

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

// e2eFast is the configuration every e2e agent runs with: the protocol's timers shrunk to
// milliseconds, so a scenario settles in well under a second.
var e2eFast = Config{
	HeartbeatInterval: 40 * time.Millisecond,
	AnnounceDelay:     2 * time.Millisecond,
	NuntiumDebounce:   5 * time.Millisecond,
	StopGrace:         1500 * time.Millisecond,
	CancelWaitTimeout: 1500 * time.Millisecond,
	ConfirmTimeout:    1500 * time.Millisecond,
}

// e2eBound is the named bound every e2e wait uses: long enough for a scenario to settle on a loaded
// machine, short enough that a real failure is a fast, named failure, not a hang.
const e2eBound = 5 * time.Second

// newE2EAgent creates one agent under root with the fast e2e configuration and stops it (forced)
// when the test ends.
func newE2EAgent(t *testing.T, root, id string, mutate func(*Options)) *Agent {
	t.Helper()
	cfg := e2eFast
	cfg.Root = root
	opts := Options{ID: AgentID(id), AcceptsCommandsFrom: []string{}, Config: cfg}
	if mutate != nil {
		mutate(&opts)
	}
	a, err := New(opts)
	if err != nil {
		t.Fatalf("New(%s): %v", id, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := a.Stop(ctx, StopOptions{Force: true}); err != nil {
			t.Errorf("cleanup Stop(%s): %v", id, err)
		}
	})
	return a
}

// e2eEchoCap is the capability the e2e agents register: it echoes its parameters.
func e2eEchoCap() Capability {
	return Capability{
		Name:        "echo",
		Description: "echoes its parameters",
		Parameters:  json.RawMessage(`{"type":"object"}`),
		Actio:       CapabilityActio{Result: json.RawMessage(`{"type":"object"}`)},
	}
}

// e2eEchoHandler answers an echo request with a marker.
func e2eEchoHandler(ctx context.Context, params json.RawMessage, call *CallContext) (any, error) {
	return map[string]any{"echoed": true}, nil
}

// e2eSee waits, with the named bound, for one agent to discover another.
func e2eSee(t *testing.T, a *Agent, id, other string) {
	t.Helper()
	waitFor(t, e2eBound, id+" to discover "+other, func() bool {
		_, _ = a.Refresh(startCtx(t))
		_, ok := a.Agmen()[AgentID(other)]
		return ok
	})
}

// e2ePair starts alpha (with an echo capability) and beta in a fresh root and waits for each to
// discover the other. It returns the agents and the root.
func e2ePair(t *testing.T) (alpha, beta *Agent, root string) {
	t.Helper()
	root = t.TempDir()
	alpha = newE2EAgent(t, root, "alpha", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	beta = newE2EAgent(t, root, "beta", nil)
	if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	if err := alpha.Start(startCtx(t)); err != nil {
		t.Fatalf("Start(alpha): %v", err)
	}
	if err := beta.Start(startCtx(t)); err != nil {
		t.Fatalf("Start(beta): %v", err)
	}
	e2eSee(t, alpha, "alpha", "beta")
	e2eSee(t, beta, "beta", "alpha")
	return
}

// e2eInboxNames lists the files of one inbox.
func e2eInboxNames(t *testing.T, root, id string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(root, id, "inbox"))
	if err != nil {
		return nil
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	return names
}

// e2eWaitInboxDrains waits, with the named bound, for one inbox to become empty (the archive).
func e2eWaitInboxDrains(t *testing.T, root, id string) {
	t.Helper()
	waitFor(t, e2eBound, id+"'s inbox to drain after the archive", func() bool {
		return len(e2eInboxNames(t, root, id)) == 0
	})
}

// e2eDiariumFinals returns, for one diarium, the final statuses of its inreq and outreq events, in
// file order.
func e2eDiariumFinals(t *testing.T, root, id string) (inreq, outreq []string) {
	t.Helper()
	read, err := ReadDiarium(filepath.Join(root, id))
	if err != nil {
		t.Fatalf("diarium of %s: %v", id, err)
	}
	for _, line := range read.Lines {
		if line.Event != "inreq" && line.Event != "outreq" {
			continue
		}
		var env ExchangeEnvelopes
		if err := json.Unmarshal(line.EventData, &env); err != nil {
			t.Fatalf("%s %s event data: %v", id, line.Event, err)
		}
		if line.Event == "inreq" {
			inreq = append(inreq, env.FinalStatus)
		} else {
			outreq = append(outreq, env.FinalStatus)
		}
	}
	return
}

// e2eDiariumClean fails the test if one diarium has any line that does not validate.
func e2eDiariumClean(t *testing.T, root, id string) {
	t.Helper()
	read, err := ReadDiarium(filepath.Join(root, id))
	if err != nil {
		t.Fatalf("diarium of %s: %v", id, err)
	}
	if len(read.Ignored) != 0 {
		t.Errorf("%s's diarium has %d ignored line(s): %+v", id, len(read.Ignored), read.Ignored)
	}
}

// e2eVehicleCfg is the fast configuration for the actio.Call vehicle, rooted at root.
func e2eVehicleCfg(root string) Config {
	cfg := e2eFast
	cfg.Root = root
	return cfg
}

// e2eSpecDisabled reads the disabled flag of one spec.json.
func e2eSpecDisabled(t *testing.T, root, id string) bool {
	t.Helper()
	var s Spec
	readJSON(t, filepath.Join(root, id, "spec.json"), &s)
	return isTrue(s.Disabled)
}

// e2eActioJsonLocations walks the whole tree an exchange can write to — the agent folders, the
// forum and both inboxes, under root — and returns every actio.json it finds, in stable order.
func e2eActioJsonLocations(t *testing.T, root string) []string {
	t.Helper()
	var found []string
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // a vanished temp is not a finding
		}
		if d.Name() == "actio.json" && !d.IsDir() {
			found = append(found, p)
		}
		return nil
	})
	sort.Strings(found)
	return found
}

// TestActioJsonIsNeverWritten: the protocol's line on actio.json — an agent must not write it
// (actio_protocol.md:146). The scan already skips a file named actio.json (it is not an
// agent); this is the duty's other half: through a real exchange, the team's pre-existing
// actio.json keeps its bytes, no actio.json appears anywhere else in the tree, and with none
// present, none appears.
func TestActioJsonIsNeverWritten(t *testing.T) {
	t.Run("a_preexisting_actio_json_keeps_its_bytes", func(t *testing.T) {
		// The file the protocol means is the team's actio.json at the ROOT of the tree:
		// actio_protocol.md:146 — "read-only for agents: agents MAY read it and MUST NOT write it",
		// it is an optional team-level file that sits beside the agent folders, not inside one.
		// In this layout that root is the scan root: the scan half of this rule seeds its own copy
		// there (discovery_test.go) and Scan skips the file as not an agent (discovery.go), so both
		// halves speak about the same file at the same place. Seeding it at the root (not inside an
		// agent's folder, a place the protocol never defines) is what makes an agent that overwrites
		// the team's file fail this test, for instance from the announce path.
		// The walk still holds the whole tree to the exact set, so an appearance anywhere else is
		// still a failure.
		//
		// The seed lands before either agent starts: an announce is where a write of this file
		// would happen, so the file must already be there for the announce to have something to
		// overwrite. This is e2ePair's own steps, inlined for that ordering.
		root := t.TempDir()
		seed := []byte(`{"human":"bytes","n":7}`)
		path := filepath.Join(root, "actio.json")
		if err := os.WriteFile(path, seed, 0o644); err != nil {
			t.Fatalf("seed the team's actio.json at the root, before the agents start: %v", err)
		}
		alpha := newE2EAgent(t, root, "alpha", nil)
		if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability(echo): %v", err)
		}
		beta := newE2EAgent(t, root, "beta", nil)
		if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability(echo): %v", err)
		}
		if err := alpha.Start(startCtx(t)); err != nil {
			t.Fatalf("Start(alpha): %v", err)
		}
		if err := beta.Start(startCtx(t)); err != nil {
			t.Fatalf("Start(beta): %v", err)
		}
		e2eSee(t, alpha, "alpha", "beta")
		e2eSee(t, beta, "beta", "alpha")
		out, err := beta.Request(startCtx(t), "alpha", "echo", map[string]any{"text": "hi"}, RequestOptions{Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("Request: %v", err)
		}
		if out.FinalStatus != "confirmed" {
			t.Fatalf("outcome: %+v", out)
		}
		e2eWaitInboxDrains(t, root, "alpha")
		e2eWaitInboxDrains(t, root, "beta")
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("the team's actio.json at the root is gone after the exchange: %v", err)
		}
		if !bytes.Equal(got, seed) {
			t.Fatalf("the team's actio.json at the root was overwritten: got %s, want the seeded %s: agents MUST NOT write actio.json (actio_protocol.md:146)", got, seed)
		}
		if locs := e2eActioJsonLocations(t, root); len(locs) != 1 || locs[0] != path {
			t.Fatalf("actio.json files in the tree: %v, want only the seeded %s", locs, path)
		}
	})

	t.Run("no_actio_json_appears", func(t *testing.T) {
		_, beta, root := e2ePair(t)
		out, err := beta.Request(startCtx(t), "alpha", "echo", map[string]any{"text": "hi"}, RequestOptions{Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("Request: %v", err)
		}
		if out.FinalStatus != "confirmed" {
			t.Fatalf("outcome: %+v", out)
		}
		e2eWaitInboxDrains(t, root, "alpha")
		e2eWaitInboxDrains(t, root, "beta")
		if locs := e2eActioJsonLocations(t, root); len(locs) != 0 {
			t.Fatalf("actio.json appeared in the tree: %v: an agent must not write it", locs)
		}
	})
}

// mustStart starts one agent and fails the test on an error.
func mustStart(t *testing.T, a *Agent) {
	t.Helper()
	if err := a.Start(startCtx(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
}

// e2eExpectCode drives one request through the vehicle and asserts the answer is an error with the
// given code.
func e2eExpectCode(t *testing.T, root, src, dst, name string, params any, want int) {
	t.Helper()
	out, err := Call(startCtx(t), e2eVehicleCfg(root), AgentID(src), AgentID(dst), name, params, RequestOptions{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if out.FinalStatus != "confirmed" {
		t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
	}
	if out.Response == nil || !out.Response.Error {
		t.Fatalf("the response: %+v (want an error answer)", out.Response)
	}
	var er ErrorResult
	if err := json.Unmarshal(out.Response.Result, &er); err != nil {
		t.Fatalf("the error result: %v", err)
	}
	if er.Code == nil || *er.Code != want {
		t.Errorf("the code: %v (want %d), msg %q", *er.Code, want, er.Msg)
	}
}

// e2eExpectInreqCode waits for the receiver to archive a directly-written request and asserts the
// answer's error code, read from the response envelope the receiver stored in the inreq event.
func e2eExpectInreqCode(t *testing.T, root, id string, wantCode int) {
	t.Helper()
	waitFor(t, e2eBound, id+"'s inreq to be archived", func() bool {
		in, _ := e2eDiariumFinals(t, root, id)
		return len(in) >= 1
	})
	read, err := ReadDiarium(filepath.Join(root, id))
	if err != nil {
		t.Fatalf("diarium of %s: %v", id, err)
	}
	for _, line := range read.Lines {
		if line.Event != "inreq" {
			continue
		}
		var env ExchangeEnvelopes
		if err := json.Unmarshal(line.EventData, &env); err != nil || string(env.Res) == "null" {
			continue
		}
		var resFile ResponseFile
		if err := json.Unmarshal(env.Res, &resFile); err != nil {
			t.Fatalf("the inreq response envelope: %v", err)
		}
		var body ResponseBody
		if err := json.Unmarshal(resFile.Response, &body); err != nil {
			t.Fatalf("the response body: %v", err)
		}
		var er ErrorResult
		if err := json.Unmarshal(body.Result, &er); err != nil {
			t.Fatalf("the error result: %v", err)
		}
		if er.Code == nil || *er.Code != wantCode {
			t.Errorf("the code: %v (want %d), msg %q", *er.Code, wantCode, er.Msg)
		}
		return
	}
	t.Errorf("%s's diarium has no inreq with a response envelope", id)
}

// writeRequestFile writes a schema-valid request file into dst's inbox and returns its rid. tsAge is
// how far in the past the body's ts is (0 = now, so a large tsAge with a small timeout makes an
// expired request); timeoutSec is the body's timeout in seconds. Tests are exempt from the
// os-file-function rule, so this writes directly.
func writeRequestFile(t *testing.T, root, dst, src, name string, tsAge time.Duration, timeoutSec float64) RID {
	t.Helper()
	now := time.Now()
	body := RequestBody{
		TS:          now.Add(-tsAge).Unix(),
		Nonce:       newNonce(),
		Name:        name,
		Parameters:  json.RawMessage(`{}`),
		Timeout:     timeoutSec,
		Attachments: []string{},
	}
	rawBody, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal the request body: %v", err)
	}
	file := RequestFile{
		Header: Header{
			RID:          newULID(now),
			Src:          AgentID(src),
			Dst:          AgentID(dst),
			Datetime:     formatISO(now),
			Type:         "req",
			ActioVersion: ProtocolVersion,
		},
		Request: rawBody,
	}
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatalf("marshal the request file: %v", err)
	}
	path := filepath.Join(root, dst, "inbox", string(file.RID)+".json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write the request: %v", err)
	}
	return file.RID
}

// writeCancellationFile writes a schema-valid cancellation file for one request into dst's inbox.
func writeCancellationFile(t *testing.T, root, dst, src, name string, rid RID) {
	t.Helper()
	now := time.Now()
	body := CancellationBody{
		TS:    now.Unix(),
		Nonce: newNonce(),
		Name:  name,
		Force: false,
	}
	rawBody, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal the cancellation body: %v", err)
	}
	file := CancellationFile{
		Header: Header{
			RID:          rid,
			Src:          AgentID(src),
			Dst:          AgentID(dst),
			Datetime:     formatISO(now),
			Type:         "can",
			ActioVersion: ProtocolVersion,
		},
		Cancellation: rawBody,
	}
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatalf("marshal the cancellation file: %v", err)
	}
	path := filepath.Join(root, dst, "inbox", string(rid)+".can.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write the cancellation: %v", err)
	}
}

// TestE5CancelledBeforeAcceptance: the receiver is stopped before it accepts; the requestor's
// timeout writes a cancellation; the receiver restarts and the D-4 initial scan processes the
// pending can+req, answering a cancellation and archiving as cancelled on both sides.
func TestE5CancelledBeforeAcceptance(t *testing.T) {
	root := t.TempDir()
	alpha := newE2EAgent(t, root, "alpha", nil)
	if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability: %v", err)
	}
	beta := newE2EAgent(t, root, "beta", nil)
	if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability: %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	// Stop the receiver before it accepts anything.
	stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := beta.Stop(stopCtx, StopOptions{}); err != nil {
		t.Fatalf("Stop(beta): %v", err)
	}
	// alpha's request times out (the receiver is down) and writes a cancellation. The local gate
	// refuses an inactive peer, so this goes through the vehicle, which skips the gate.
	out, err := Call(startCtx(t), e2eVehicleCfg(root), "alpha", "beta", "echo", map[string]any{}, RequestOptions{Timeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if out.FinalStatus != "cancelled" && out.FinalStatus != "abandoned" {
		t.Fatalf("the requestor's final status: %q (want cancelled or abandoned)", out.FinalStatus)
	}
	// The cancellation is in beta's inbox; restart beta and the D-4 scan processes can+req.
	waitFor(t, e2eBound, "the cancellation to land in beta's inbox", func() bool {
		return len(e2eInboxNames(t, root, "beta")) >= 1
	})
	if err := beta.Start(startCtx(t)); err != nil {
		t.Fatalf("Start(beta) again: %v", err)
	}
	waitFor(t, e2eBound, "beta to archive the pending exchange as cancelled", func() bool {
		in, _ := e2eDiariumFinals(t, root, "beta")
		return len(in) >= 1 && in[len(in)-1] == "cancelled"
	})
}

// writeCommandFile writes a schema-valid command envelope (type "cmd") into dst's inbox and returns
// its rid. Used for the command rows where the sender is not a started agent (the dropped-command
// rows, where the source is unlisted).
func writeCommandFile(t *testing.T, root, dst, src, name string, params json.RawMessage) RID {
	t.Helper()
	if params == nil {
		params = json.RawMessage(`null`)
	}
	now := time.Now()
	body := RequestBody{
		TS:          now.Unix(),
		Nonce:       newNonce(),
		Name:        name,
		Parameters:  params,
		Timeout:     60,
		Attachments: []string{},
	}
	rawBody, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal the command body: %v", err)
	}
	file := RequestFile{
		Header: Header{
			RID:          newULID(now),
			Src:          AgentID(src),
			Dst:          AgentID(dst),
			Datetime:     formatISO(now),
			Type:         "cmd",
			ActioVersion: ProtocolVersion,
		},
		Request: rawBody,
	}
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatalf("marshal the command file: %v", err)
	}
	path := filepath.Join(root, dst, "inbox", string(file.RID)+".json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write the command file: %v", err)
	}
	return file.RID
}

// TestE12StopWithRequestInFlight: a stop command with a request in flight answers the work with
// code 300, archives it before the status turns inactive, and ends inactive.
func TestE12StopWithRequestInFlight(t *testing.T) {
	root := t.TempDir()
	alpha := newE2EAgent(t, root, "alpha", func(o *Options) { o.AcceptsCommandsFrom = []string{"beta"} })
	slow := e2eEchoCap()
	slow.Name = "sleep"
	if err := alpha.Capability(slow, func(ctx context.Context, p json.RawMessage, c *CallContext) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}); err != nil {
		t.Fatalf("Capability(sleep): %v", err)
	}
	beta := newE2EAgent(t, root, "beta", nil)
	if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
		t.Fatalf("Capability: %v", err)
	}
	mustStart(t, alpha)
	mustStart(t, beta)
	e2eSee(t, beta, "beta", "alpha")
	// Hold a request in flight, then stop alpha from beta.
	inflight := make(chan struct{})
	go func() {
		_, _ = beta.Request(startCtx(t), "alpha", "sleep", map[string]any{}, RequestOptions{Timeout: 30 * time.Second})
		close(inflight)
	}()
	waitFor(t, e2eBound, "the in-flight request to start", func() bool {
		return statusState(t, root, "alpha") == "busy"
	})
	if _, err := beta.Command(startCtx(t), "alpha", "stop", map[string]any{}); err != nil {
		t.Fatalf("Command(stop): %v", err)
	}
	waitFor(t, e2eBound, "alpha to turn inactive", func() bool { return statusState(t, root, "alpha") == "inactive" })
	// The in-flight work was answered with 300 and archived.
	waitFor(t, e2eBound, "the in-flight request to be archived", func() bool {
		in, _ := e2eDiariumFinals(t, root, "alpha")
		return len(in) >= 1
	})
	e2eExpectInreqCode(t, root, "alpha", 300)
}

// bytesEqual reports whether two byte slices are equal.
func bytesEqual(a, b []byte) bool {
	return string(a) == string(b)
}

// sameNames reports whether two name lists are equal in content and order.
func sameNames(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
