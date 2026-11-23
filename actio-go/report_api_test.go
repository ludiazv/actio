// The report API through the public surface only: package actio_test, exported identifiers, from
// outside the module's own package. If a row here needed something internal, the API would be
// incomplete — that is a finding, not a workaround (D-26).
package actio_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"actio-go"
)

// reportAPICfg is the fast configuration of the report API row: the report debounce is set through
// the exported field, so the test proves the field is reachable and used.
func reportAPICfg(root string) actio.Config {
	cfg := actio.Config{
		Root:              root,
		HeartbeatInterval: 50 * time.Millisecond,
		AnnounceDelay:     2 * time.Millisecond,
		NuntiumDebounce:   5 * time.Millisecond,
		StopGrace:         1500 * time.Millisecond,
		CancelWaitTimeout: 1500 * time.Millisecond,
		ConfirmTimeout:    1500 * time.Millisecond,
		ReportDebounce:    50 * time.Millisecond,
	}
	return cfg
}

// reportAPICap is the capability a report may name in its tasks and its work counts.
func reportAPICap() actio.Capability {
	return actio.Capability{
		Name:        "echo",
		Description: "echoes its parameters",
		Parameters:  json.RawMessage(`{"type":"object"}`),
		Actio:       actio.CapabilityActio{Result: json.RawMessage(`{"type":"object"}`)},
	}
}

// TestReportPublicAPI reaches every exported identifier of the report API: the option
// constructors, ReportWork, Disabled, EnableEvent through OnEvent, ErrInvalidReport through
// errors.Is, and Config.ReportDebounce.
func TestReportPublicAPI(t *testing.T) {
	root := t.TempDir()
	cfg := reportAPICfg(root)
	a, err := actio.New(actio.Options{ID: "solo", Config: cfg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := a.Stop(ctx, actio.StopOptions{Force: true}); err != nil {
			t.Errorf("cleanup Stop: %v", err)
		}
	})
	if err := a.Capability(reportAPICap(), func(ctx context.Context, params json.RawMessage, call *actio.CallContext) (any, error) {
		return map[string]any{}, nil
	}); err != nil {
		t.Fatalf("Capability(echo): %v", err)
	}
	// The event stream through the public Event interface: a type switch that names EnableEvent
	// (and StatusEvent, the event a report flips the state with).
	var mu sync.Mutex
	var enables []bool
	var statuses []actio.StatusState
	a.OnEvent(func(e actio.Event) {
		mu.Lock()
		defer mu.Unlock()
		switch event := e.(type) {
		case actio.EnableEvent:
			enables = append(enables, event.Enabled)
		case actio.StatusEvent:
			statuses = append(statuses, event.State)
		}
	})
	if a.Disabled() {
		t.Fatal("Disabled before Start: true, want false")
	}
	if err := a.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if a.Disabled() {
		t.Fatal("Disabled after a fresh Start: true, want false")
	}
	tasks := []actio.StatusTask{{Capability: "echo", Status: "running", Name: "batch-1"}}
	if err := a.Report(
		actio.WithBusy(true),
		actio.WithMsg("2 batches"),
		actio.WithLoad(60),
		actio.WithContention(true),
		actio.WithTasks(tasks),
	); err != nil {
		t.Fatalf("Report with every constructor: %v", err)
	}
	if err := a.ReportWork("echo", 2, 3); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	statusPath := filepath.Join(root, "solo", "status.json")
	var first actio.Status
	apiWait(t, apiBound, "the reported status to reach status.json", func() bool {
		raw, err := os.ReadFile(statusPath)
		if err != nil || json.Unmarshal(raw, &first) != nil {
			return false
		}
		entry := first.CapabilityStatus
		return first.Status == actio.StatusBusy && first.Msg == "2 batches" && len(entry) == 1 && entry[0].Queue == 3
	})
	if first.Load == nil || *first.Load != 60 {
		t.Errorf("load = %v, want 60", first.Load)
	}
	if first.Contention == nil || !*first.Contention {
		t.Errorf("contention = %v, want true", first.Contention)
	}
	if len(first.Tasks) != 1 || first.Tasks[0].Name != "batch-1" {
		t.Errorf("tasks = %+v, want the reported batch", first.Tasks)
	}
	// The clear constructors: no error, and the fields leave the file.
	if err := a.Report(actio.ClearMsg(), actio.ClearLoad(), actio.ClearContention(), actio.ClearTasks()); err != nil {
		t.Fatalf("Report with every clear: %v", err)
	}
	if err := a.Report(); err != nil { // no option is a valid call
		t.Fatalf("Report with no options: %v", err)
	}
	apiWait(t, apiBound, "the cleared fields to leave status.json", func() bool {
		raw, err := os.ReadFile(statusPath)
		if err != nil {
			return false
		}
		var keys map[string]json.RawMessage
		if json.Unmarshal(raw, &keys) != nil {
			return false
		}
		_, msg := keys["msg"]
		_, load := keys["load"]
		_, contention := keys["contention"]
		_, tasks := keys["tasks"]
		return !msg && !load && !contention && !tasks
	})
	// A rejection through errors.Is, on the exported sentinel.
	if err := a.ReportWork("ghost", 1, 1); !errors.Is(err, actio.ErrInvalidReport) {
		t.Fatalf("ReportWork(ghost) = %v, want an error matching actio.ErrInvalidReport", err)
	}
	mu.Lock()
	gotStatuses, gotEnables := append([]actio.StatusState(nil), statuses...), append([]bool(nil), enables...)
	mu.Unlock()
	if got := fmt.Sprint(gotStatuses); got != "[idle busy]" {
		t.Errorf("StatusEvents = %v, want the idle of the start and the busy flip of the report", got)
	}
	if len(gotEnables) != 0 {
		t.Errorf("EnableEvents = %v, want none: nothing changed the enabled state", gotEnables)
	}
	if cfg.ReportDebounce != 50*time.Millisecond {
		t.Errorf("Config.ReportDebounce = %v, want the 50ms the test set", cfg.ReportDebounce)
	}
}
