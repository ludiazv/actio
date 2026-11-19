// The file-level row for protocol 448 f ("each envelope file is written once and never modified
// afterwards"): a real receiver and requestor in one forum, with the test's own fsnotify.Watcher on
// the receiver's inbox, subscribed before the request. Every envelope name of the rid, from its first
// appearance to its Remove at the archive, is created by one rename and nothing writes or renames
// onto it again; the diarium's inreq res envelope equals the bytes the requestor captured.
package actio

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

// envelopeBound is the named bound every envelope-watch wait uses: long enough for an exchange to
// settle on a loaded machine, short enough that a real failure is a fast, named failure, not a hang.
const envelopeBound = 5 * time.Second

// inboxLog records the inbox's fsnotify events; only the collector goroutine appends.
type inboxLog struct {
	mu  sync.Mutex
	evs []fsnotify.Event
}

// watchInbox subscribes the test's own fsnotify.Watcher to the inbox (before the request) and records
// every event in a goroutine that only appends — no t.Fatalf from a goroutine. The cleanup closes the
// watcher, which ends the collector.
func watchInbox(t *testing.T, inbox string) *inboxLog {
	t.Helper()
	w, err := fsnotify.NewWatcher()
	if err != nil {
		t.Fatalf("open the inbox watcher: %v", err)
	}
	if err := w.Add(inbox); err != nil {
		t.Fatalf("subscribe the inbox watcher: %v", err)
	}
	l := &inboxLog{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case ev, ok := <-w.Events:
				if !ok {
					return
				}
				l.mu.Lock()
				l.evs = append(l.evs, ev)
				l.mu.Unlock()
			case <-w.Errors:
			}
		}
	}()
	t.Cleanup(func() {
		w.Close()
		<-done
	})
	return l
}

// assertArchiveOnce discovers the rid from the watched events, waits (with the named bound) for the
// archive's Remove events to be observed, then asserts each rid+suffix name appeared by one create
// (the rename in), was never written in place, and was removed once (the archive): a rewrite shows a
// second create, an in-place edit a write, and a lost event a missing remove.
func assertArchiveOnce(t *testing.T, l *inboxLog, suffixes ...string) {
	t.Helper()
	l.mu.Lock()
	rid := ""
	for _, ev := range l.evs {
		n := filepath.Base(ev.Name)
		if strings.HasSuffix(n, ".json") && !strings.HasSuffix(n, ".res.json") && !strings.HasSuffix(n, ".con.json") && !strings.HasSuffix(n, ".can.json") {
			rid = strings.TrimSuffix(n, ".json")
			break
		}
	}
	l.mu.Unlock()
	names := make([]string, len(suffixes))
	for i, s := range suffixes {
		names[i] = rid + s
	}
	// The filesystem being empty is not the same as the watcher having seen the removals: wait for
	// the Remove events themselves, so a starved collector (GOMAXPROCS=1) is not raced.
	waitFor(t, envelopeBound, "the archive's Remove events to be observed", func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, name := range names {
			found := false
			for _, ev := range l.evs {
				if filepath.Base(ev.Name) == name && ev.Op.Has(fsnotify.Remove) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	})
	l.mu.Lock()
	evs := make([]fsnotify.Event, len(l.evs))
	copy(evs, l.evs)
	l.mu.Unlock()
	for _, name := range names {
		created, written, removed := 0, 0, 0
		for _, ev := range evs {
			if filepath.Base(ev.Name) != name {
				continue
			}
			if ev.Op.Has(fsnotify.Create) || ev.Op.Has(fsnotify.Rename) {
				created++
			} else if ev.Op.Has(fsnotify.Write) {
				written++
			} else if ev.Op.Has(fsnotify.Remove) {
				removed++
			}
		}
		if created != 1 || written != 0 || removed != 1 {
			t.Errorf("%s: %d creates, %d writes, %d removes (want 1, 0, 1)", name, created, written, removed)
		}
	}
}

// diariumRes returns the res envelope bytes one agent's diarium records for event ("inreq"/"outreq").
func diariumRes(t *testing.T, root, id, event string) []byte {
	t.Helper()
	read, err := ReadDiarium(filepath.Join(root, id))
	if err != nil {
		t.Fatalf("diarium of %s: %v", id, err)
	}
	for _, line := range read.Lines {
		if line.Event == event {
			var env ExchangeEnvelopes
			if json.Unmarshal(line.EventData, &env) == nil && len(env.Res) > 0 && string(env.Res) != "null" {
				return []byte(env.Res)
			}
		}
	}
	t.Fatalf("no %s res envelope in %s's diarium", event, id)
	return nil
}

// blockCap is a capability whose handler blocks until its ctx is done, so an exchange on it stays in
// flight (its request file is not archived) until a cancel propagates.
func blockCap() Capability {
	return Capability{Name: "block", Parameters: json.RawMessage(`{"type":"object"}`), Actio: CapabilityActio{Result: json.RawMessage(`{"type":"object"}`)}}
}

func blockHandler(ctx context.Context, _ json.RawMessage, _ *CallContext) (any, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestEnvelopeFilesWrittenOnceAtTheFileLevel pins protocol 448 f at the file level: every envelope name
// of the rid is created by one rename and never written onto again, and the archive's Remove is
// observed. The byte half checks the diarium's inreq res envelope against the requestor's capture.
func TestEnvelopeFilesWrittenOnceAtTheFileLevel(t *testing.T) {
	t.Run("answered and confirmed", func(t *testing.T) {
		_, beta, root := e2ePair(t)
		log := watchInbox(t, filepath.Join(root, "alpha", "inbox"))
		out, err := beta.Request(startCtx(t), "alpha", "echo", map[string]any{"text": "hi"}, RequestOptions{Timeout: 5 * time.Second})
		if err != nil || out.FinalStatus != "confirmed" {
			t.Fatalf("Request: %v %+v", err, out)
		}
		e2eWaitInboxDrains(t, root, "alpha")
		assertArchiveOnce(t, log, ".json", ".res.json", ".con.json")
		if string(diariumRes(t, root, "alpha", "inreq")) != string(diariumRes(t, root, "beta", "outreq")) {
			t.Errorf("the inreq res envelope differs from the bytes the requestor captured")
		}
	})
	t.Run("the requestor cancels", func(t *testing.T) {
		root := t.TempDir()
		alpha := newE2EAgent(t, root, "alpha", nil)
		if err := alpha.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability(echo): %v", err)
		}
		// The blocking capability is registered before alpha starts: capabilities are fixed at Start.
		if err := alpha.Capability(blockCap(), blockHandler); err != nil {
			t.Fatalf("Capability(block): %v", err)
		}
		beta := newE2EAgent(t, root, "beta", nil)
		if err := beta.Capability(e2eEchoCap(), e2eEchoHandler); err != nil {
			t.Fatalf("Capability(echo): %v", err)
		}
		mustStart(t, alpha)
		mustStart(t, beta)
		e2eSee(t, alpha, "alpha", "beta")
		e2eSee(t, beta, "beta", "alpha")
		inbox := filepath.Join(root, "alpha", "inbox")
		log := watchInbox(t, inbox)
		ctx, cancel := context.WithCancel(context.Background())
		outCh := make(chan Outcome, 1)
		go func() {
			if out, err := beta.Request(ctx, "alpha", "block", map[string]any{}, RequestOptions{Timeout: 5 * time.Second}); err == nil {
				outCh <- out
			}
		}()
		// The cancel is deterministic: it fires only after the request file has landed in the inbox,
		// and the blocking handler keeps the exchange in flight until the cancel propagates.
		waitFor(t, envelopeBound, "the request file to land in the inbox", func() bool {
			entries, _ := os.ReadDir(inbox)
			for _, e := range entries {
				n := e.Name()
				if strings.HasSuffix(n, ".json") && !strings.HasSuffix(n, ".res.json") && !strings.HasSuffix(n, ".con.json") && !strings.HasSuffix(n, ".can.json") {
					return true
				}
			}
			return false
		})
		cancel()
		var out Outcome
		select {
		case out = <-outCh:
		case <-time.After(envelopeBound):
			t.Fatalf("the cancelled exchange did not come back within %s: the leg's own bound", envelopeBound)
		}
		if out.FinalStatus != "cancelled" {
			t.Fatalf("outcome: %+v (want cancelled)", out)
		}
		e2eWaitInboxDrains(t, root, "alpha")
		assertArchiveOnce(t, log, ".json", ".can.json", ".res.json")
	})
}
