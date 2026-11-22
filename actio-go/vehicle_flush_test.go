package actio

// The vehicle's flush (D-21): a failed flush is the call's error, and an exchange's outcome or a
// written command's rid is returned together with it; the flush ignores the caller's cancellation
// and is bounded on its own.
import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// failFlushProvider wraps a real provider and fails every Flush.
type failFlushProvider struct {
	syncProvider
}

func (p *failFlushProvider) Flush(context.Context) error { return errors.New("boom: the flush failed") }

// recordingProvider wraps a real provider and records that its Flush ran.
type recordingProvider struct {
	syncProvider
	flushed atomic.Bool
}

func (p *recordingProvider) Flush(context.Context) error {
	p.flushed.Store(true)
	return nil
}

// TestVehicleFlushReportsFailure: a fake provider whose Flush fails makes Call return the wrapped
// error and still the outcome (the exchange ended `abandoned`: the peer never answers).
func TestVehicleFlushReportsFailure(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "beta", "inbox"), 0o755); err != nil {
		t.Fatal(err)
	}
	prev := newVehicleSyncProvider
	newVehicleSyncProvider = func(string, func(error)) (syncProvider, error) {
		return &failFlushProvider{syncProvider: &nopProvider{}}, nil
	}
	defer func() { newVehicleSyncProvider = prev }()
	cfg := testConfig
	cfg.Root = root
	cfg.CancelWaitTimeout = 200 * time.Millisecond
	outcome, err := Call(context.Background(), cfg, "alpha", "beta", "echo", map[string]any{"in": "x"},
		RequestOptions{Timeout: 1})
	if err == nil {
		t.Fatal("a failed flush is the call's error")
	}
	if !strings.Contains(err.Error(), "actio: sync flush:") {
		t.Fatalf("the flush error is wrapped: %v", err)
	}
	if outcome.FinalStatus == "" {
		t.Fatal("the exchange's outcome is returned together with the flush error")
	}
}

// TestVehicleFlushIgnoresCallerCancellation: the flush runs on a context detached from the
// caller's, so cancelling the caller does not skip it; the recording provider shows the flush ran,
// and the end function reports no error.
func TestVehicleFlushIgnoresCallerCancellation(t *testing.T) {
	root := t.TempDir()
	rec := &recordingProvider{syncProvider: &nopProvider{}}
	prev := newVehicleSyncProvider
	newVehicleSyncProvider = func(string, func(error)) (syncProvider, error) { return rec, nil }
	defer func() { newVehicleSyncProvider = prev }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the caller's ctx is already dead: the flush must not care
	_, end, err := vehicle(ctx, Config{Root: root}, "alpha")
	if err != nil {
		t.Fatalf("vehicle: %v", err)
	}
	defer func() {
		if ferr := end(); ferr != nil {
			t.Errorf("the flush failed on a cancelled caller ctx: %v", ferr)
		}
		if !rec.flushed.Load() {
			t.Error("the flush did not run")
		}
	}()
}
