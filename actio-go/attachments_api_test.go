// The main D-25 attachment scenarios re-run through the public API only: package actio_test,
// exported identifiers, from outside the module's own package. If any of these rows needed
// something internal to do its job, the API would be incomplete — that is a finding, not a
// workaround. The same rows, with the internal seams available, are TestE2ERequestAttachmentsReachTheHandlerAndAreCleaned,
// TestE2ETheAttachmentsCallbackRunsBeforeTheConfirmation and TestE2ECopyAttachmentsToCopiesAndNamesFailures in
// e2e_b_test.go.
package actio_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"actio-go"
)

// apiBound is the named bound of every wait in this file.
const apiBound = 5 * time.Second

// apiForumBound is the named bound for the "the exchange's forum folder is gone after the archive"
// wait: 10 s.
const apiForumBound = 10 * time.Second

// apiCfg is the fast configuration every api agent runs with: the protocol's timers shrunk to
// milliseconds, so a row settles in well under a second.
func apiCfg(root string) actio.Config {
	return actio.Config{
		Root:              root,
		HeartbeatInterval: 40 * time.Millisecond,
		AnnounceDelay:     2 * time.Millisecond,
		NuntiumDebounce:   5 * time.Millisecond,
		StopGrace:         1500 * time.Millisecond,
		CancelWaitTimeout: 1500 * time.Millisecond,
		ConfirmTimeout:    1500 * time.Millisecond,
	}
}

// apiAgent creates one agent under root with the fast configuration and stops it (forced) when the
// test ends.
func apiAgent(t *testing.T, root, id string) *actio.Agent {
	t.Helper()
	a, err := actio.New(actio.Options{ID: actio.AgentID(id), Config: apiCfg(root)})
	if err != nil {
		t.Fatalf("New(%s): %v", id, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := a.Stop(ctx, actio.StopOptions{Force: true}); err != nil {
			t.Errorf("cleanup Stop(%s): %v", id, err)
		}
	})
	return a
}

// apiEchoCap is the capability the api agents register.
func apiEchoCap() actio.Capability {
	return actio.Capability{
		Name:        "echo",
		Description: "echoes its parameters",
		Parameters:  json.RawMessage(`{"type":"object"}`),
		Actio:       actio.CapabilityActio{Result: json.RawMessage(`{"type":"object"}`)},
	}
}

// apiSee waits, with the named bound, for one agent to discover another.
func apiSee(t *testing.T, a *actio.Agent, id, other string) {
	t.Helper()
	deadline := time.Now().Add(apiBound)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), apiBound)
		views, err := a.Refresh(ctx)
		cancel()
		if err == nil {
			if _, ok := views[actio.AgentID(other)]; ok {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not discover %s within %v", id, other, apiBound)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// apiWait polls f with the named bound until it is true.
func apiWait(t *testing.T, bound time.Duration, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("gave up waiting for: %s (bound %v)", what, bound)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// apiLastOutreq returns the header and the request body of the last outreq line of one agent. The
// rows' agents make one call, so the last outreq line is the row's.
func apiLastOutreq(t *testing.T, root, id string) (actio.Header, actio.RequestBody) {
	t.Helper()
	read, err := actio.ReadDiarium(filepath.Join(root, id))
	if err != nil {
		t.Fatalf("diarium of %s: %v", id, err)
	}
	var last *actio.DiariumEntry
	for i := range read.Lines {
		if read.Lines[i].Event == "outreq" {
			last = &read.Lines[i]
		}
	}
	if last == nil {
		t.Fatalf("%s's diarium has no outreq line", id)
	}
	var env actio.ExchangeEnvelopes
	if err := json.Unmarshal(last.EventData, &env); err != nil {
		t.Fatalf("%s's outreq event data: %v", id, err)
	}
	if len(env.Req) == 0 || string(env.Req) == "null" {
		t.Fatalf("%s's outreq line has no request envelope", id)
	}
	var rf actio.RequestFile
	if err := json.Unmarshal(env.Req, &rf); err != nil {
		t.Fatalf("the request envelope: %v", err)
	}
	var body actio.RequestBody
	if err := json.Unmarshal(rf.Request, &body); err != nil {
		t.Fatalf("the request body: %v", err)
	}
	return rf.Header, body
}

// apiPublishHandler is a handler that publishes the named response attachments and returns a
// marker.
func apiPublishHandler(publishes map[string][]byte) actio.CapabilityHandler {
	return func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
		names := make([]string, 0, len(publishes))
		for n := range publishes {
			names = append(names, n)
		}
		for i := 0; i < len(names); i++ {
			for j := i + 1; j < len(names); j++ {
				if names[j] < names[i] {
					names[i], names[j] = names[j], names[i]
				}
			}
		}
		for _, n := range names {
			if _, err := c.PublishAttachment(actio.DataAttachment(n, publishes[n])); err != nil {
				return nil, err
			}
		}
		return map[string]any{"published": names}, nil
	}
}

// TestAPIRequestAttachmentsReachTheHandlerAndAreCleaned is the request-attachment scenario through the
// public API only: three items with distinct contents — a local file given as a bare path, a data
// item, and an async generator item; the handler sleeps 300 ms, reads the three files through the
// handler paths and returns their contents; the result equals the original bytes, and the envelope
// lists <rid>.req/<name> for each; after the call resolves, neither the files nor the <rid>.req/
// folder exist.
func TestAPIRequestAttachmentsReachTheHandlerAndAreCleaned(t *testing.T) {
	root := t.TempDir()
	srcFile := filepath.Join(root, "src-file.txt")
	srcBytes := []byte("the api local file's bytes")
	if err := os.WriteFile(srcFile, srcBytes, 0o644); err != nil {
		t.Fatalf("write the local file: %v", err)
	}
	dataBytes := []byte("the api data item's bytes")
	genBytes := []byte("the api generated bytes")
	alpha := apiAgent(t, root, "alpha")
	beta := apiAgent(t, root, "beta")
	if err := alpha.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
		return map[string]any{"echoed": true}, nil
	}); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	if err := beta.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
		if len(c.AttachmentPaths) != 3 {
			return nil, &actio.Error{Code: 1000, Message: "want 3 attachment paths, got " + strconv.Itoa(len(c.AttachmentPaths))}
		}
		time.Sleep(300 * time.Millisecond) // The files must survive the work
		result := map[string]any{}
		for i, p := range c.AttachmentPaths {
			b, err := os.ReadFile(p)
			if err != nil {
				return nil, &actio.Error{Code: 1000, Message: "the attachment path is unreadable during the work: " + err.Error()}
			}
			result[strconv.Itoa(i)] = string(b)
		}
		return result, nil
	}); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := alpha.Start(ctx); err != nil {
		t.Fatalf("Start(alpha): %v", err)
	}
	if err := beta.Start(ctx); err != nil {
		t.Fatalf("Start(beta): %v", err)
	}
	apiSee(t, alpha, "alpha", "beta")
	out, err := alpha.Request(ctx, "beta", "echo", map[string]any{}, actio.RequestOptions{
		Timeout: 10 * time.Second,
		Attachments: []actio.Attachment{
			actio.FileAttachment(srcFile),
			actio.DataAttachment("data.txt", dataBytes),
			actio.GeneratedAttachment("gen.txt", func(ctx context.Context) ([]byte, error) {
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
	header, body := apiLastOutreq(t, root, "alpha")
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
	// After the call resolves: neither the files nor the <rid>.req/ folder exist.
	if entries, err := os.ReadDir(filepath.Join(root, "forum", string(header.RID)+".req")); err == nil {
		t.Errorf("the <rid>.req/ folder still exists: %v", entries)
	}
}

// TestAPITheAttachmentsCallbackRunsBeforeTheConfirmation is the callback-ordering scenario through the
// public API only: the handler publishes out/report.txt; the callback asserts the file exists and
// that <dst inbox>/<rid>.con.json does not exist yet, and reads the bytes into a closure. After the
// call resolves: confirmed, the saved bytes exact, Outcome.Attachments ==
// ["<rid>.res/out/report.txt"], and within 10 s forum/<rid>.res/ is gone.
func TestAPITheAttachmentsCallbackRunsBeforeTheConfirmation(t *testing.T) {
	root := t.TempDir()
	reportBytes := []byte("the api report's exact bytes")
	alpha := apiAgent(t, root, "alpha")
	beta := apiAgent(t, root, "beta")
	if err := alpha.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
		return map[string]any{"echoed": true}, nil
	}); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	if err := beta.Capability(apiEchoCap(), apiPublishHandler(map[string][]byte{"out/report.txt": reportBytes})); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := alpha.Start(ctx); err != nil {
		t.Fatalf("Start(alpha): %v", err)
	}
	if err := beta.Start(ctx); err != nil {
		t.Fatalf("Start(beta): %v", err)
	}
	apiSee(t, alpha, "alpha", "beta")
	var cbRid actio.RID
	var saved []byte
	out, err := alpha.Request(ctx, "beta", "echo", map[string]any{}, actio.RequestOptions{
		Timeout: 10 * time.Second,
		OnAttachments: func(ctx context.Context, rid actio.RID, names, paths []string) error {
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
	apiWait(t, apiForumBound, "forum/<rid>.res/ to be gone after the archive", func() bool {
		_, err := os.Stat(filepath.Join(root, "forum", string(cbRid)+".res"))
		return os.IsNotExist(err)
	})
}

// TestAPICopyAttachmentsToCopiesAndNamesFailures is the copy-helper scenario through the public API only: the
// helper copies two response attachments to <dir>/<rid>/<name> with exact bytes; the copies still
// exist after forum/<rid>.res/ is gone. A listed file that is missing yields an attachments error
// naming it, while the other file is still copied.
func TestAPICopyAttachmentsToCopiesAndNamesFailures(t *testing.T) {
	t.Run("copies_two_attachments", func(t *testing.T) {
		root := t.TempDir()
		aBytes, bBytes := []byte("the api attachment a"), []byte("the api attachment b")
		alpha := apiAgent(t, root, "alpha")
		beta := apiAgent(t, root, "beta")
		if err := alpha.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
			return map[string]any{"echoed": true}, nil
		}); err != nil {
			t.Fatalf("Capability(alpha): %v", err)
		}
		if err := beta.Capability(apiEchoCap(), apiPublishHandler(map[string][]byte{"a.txt": aBytes, "b.txt": bBytes})); err != nil {
			t.Fatalf("Capability(beta): %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := alpha.Start(ctx); err != nil {
			t.Fatalf("Start(alpha): %v", err)
		}
		if err := beta.Start(ctx); err != nil {
			t.Fatalf("Start(beta): %v", err)
		}
		apiSee(t, alpha, "alpha", "beta")
		dir := t.TempDir()
		out, err := alpha.Request(ctx, "beta", "echo", map[string]any{}, actio.RequestOptions{
			Timeout:       10 * time.Second,
			OnAttachments: actio.CopyAttachmentsTo(dir),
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
		header, _ := apiLastOutreq(t, root, "alpha")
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
		apiWait(t, apiForumBound, "forum/<rid>.res/ to be gone after the archive", func() bool {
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
		aBytes, bBytes := []byte("the api attachment a"), []byte("the api attachment b")
		alpha := apiAgent(t, root, "alpha")
		beta := apiAgent(t, root, "beta")
		if err := alpha.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
			return map[string]any{"echoed": true}, nil
		}); err != nil {
			t.Fatalf("Capability(alpha): %v", err)
		}
		// The handler publishes both files, then the test's code deletes one of them from the
		// forum (the test knows the root). The rule under test is the helper's failure behaviour
		// on a listed file that is missing, not the publish.
		if err := beta.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
			for _, n := range []string{"a.txt", "b.txt"} {
				if _, err := c.PublishAttachment(actio.DataAttachment(n, map[string][]byte{"a.txt": aBytes, "b.txt": bBytes}[n])); err != nil {
					return nil, err
				}
			}
			_ = os.Remove(filepath.Join(root, "forum", string(c.RID)+".res", "b.txt"))
			return map[string]any{"published": []string{"a.txt", "b.txt"}}, nil
		}); err != nil {
			t.Fatalf("Capability(beta): %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := alpha.Start(ctx); err != nil {
			t.Fatalf("Start(alpha): %v", err)
		}
		if err := beta.Start(ctx); err != nil {
			t.Fatalf("Start(beta): %v", err)
		}
		apiSee(t, alpha, "alpha", "beta")
		dir := t.TempDir()
		out, err := alpha.Request(ctx, "beta", "echo", map[string]any{}, actio.RequestOptions{
			Timeout:       10 * time.Second,
			OnAttachments: actio.CopyAttachmentsTo(dir),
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
		header, _ := apiLastOutreq(t, root, "alpha")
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
	// The FIRST of two listed files is missing. A helper that stops at the first failure would copy
	// nothing after it, so the second copy is the witness: the helper tries every file, and the error
	// names the first file and not the second.
	t.Run("the_first_listed_file_missing_still_copies_the_rest", func(t *testing.T) {
		root := t.TempDir()
		aBytes, bBytes := []byte("the api attachment a"), []byte("the api attachment b")
		alpha := apiAgent(t, root, "alpha")
		beta := apiAgent(t, root, "beta")
		if err := alpha.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
			return map[string]any{"echoed": true}, nil
		}); err != nil {
			t.Fatalf("Capability(alpha): %v", err)
		}
		// The handler publishes both files, then deletes the FIRST of them from the forum.
		if err := beta.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
			for _, n := range []string{"a.txt", "b.txt"} {
				if _, err := c.PublishAttachment(actio.DataAttachment(n, map[string][]byte{"a.txt": aBytes, "b.txt": bBytes}[n])); err != nil {
					return nil, err
				}
			}
			_ = os.Remove(filepath.Join(root, "forum", string(c.RID)+".res", "a.txt"))
			return map[string]any{"published": []string{"a.txt", "b.txt"}}, nil
		}); err != nil {
			t.Fatalf("Capability(beta): %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := alpha.Start(ctx); err != nil {
			t.Fatalf("Start(alpha): %v", err)
		}
		if err := beta.Start(ctx); err != nil {
			t.Fatalf("Start(beta): %v", err)
		}
		apiSee(t, alpha, "alpha", "beta")
		dir := t.TempDir()
		out, err := alpha.Request(ctx, "beta", "echo", map[string]any{}, actio.RequestOptions{
			Timeout:       10 * time.Second,
			OnAttachments: actio.CopyAttachmentsTo(dir),
		})
		if err != nil {
			t.Fatalf("Request: %v", err)
		}
		if out.FinalStatus != "confirmed" {
			t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
		}
		// The error names the first (missing) file and not the second.
		if out.AttachmentsError == "" {
			t.Fatal("the attachments error is empty, want one naming the missing a.txt")
		}
		if !strings.Contains(out.AttachmentsError, "a.txt") {
			t.Fatalf("the attachments error does not name the missing a.txt: %q", out.AttachmentsError)
		}
		if strings.Contains(out.AttachmentsError, "b.txt") {
			t.Fatalf("the attachments error names b.txt, which was copied: %q", out.AttachmentsError)
		}
		header, _ := apiLastOutreq(t, root, "alpha")
		// The second file is copied byte for byte: the helper tries every file, not just up to the first failure.
		got, err := os.ReadFile(filepath.Join(dir, string(header.RID), string(header.RID)+".res", "b.txt"))
		if err != nil {
			t.Fatalf("the copy of b.txt (the helper must try every file): %v", err)
		}
		if !bytes.Equal(got, bBytes) {
			t.Fatalf("the copy of b.txt: %q, want %q", got, bBytes)
		}
		if _, err := os.Stat(filepath.Join(dir, string(header.RID), string(header.RID)+".res", "a.txt")); !os.IsNotExist(err) {
			t.Fatal("a copy of the missing a.txt exists")
		}
	})
	// A makeDir failure does not stop the rest of the list. The copy destination already has a
	// regular file where the helper would make a directory for the first name (x/y.txt), so its
	// makeDir fails; the second name (z.txt) is still copied byte for byte, and the error names
	// x/y.txt and not z.txt. This leg owns the makeDir branch of the copy loop; the
	// the_first_listed_file_missing_still_copies_the_rest leg owns the copy branch. The loop has two
	// identical continue statements; this row and that row pin the two different branches.
	t.Run("a_makedir_failure_does_not_stop_the_rest", func(t *testing.T) {
		root := t.TempDir()
		yBytes, zBytes := []byte("the api attachment y"), []byte("the api attachment z")
		alpha := apiAgent(t, root, "alpha")
		beta := apiAgent(t, root, "beta")
		if err := alpha.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
			return map[string]any{"echoed": true}, nil
		}); err != nil {
			t.Fatalf("Capability(alpha): %v", err)
		}
		// The handler publishes x/y.txt and z.txt. The response attachment names carry the <rid>.res/
		// prefix, so the helper would make <dir>/<rid>/<rid>.res/x for the first name.
		if err := beta.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
			for _, n := range []string{"x/y.txt", "z.txt"} {
				if _, err := c.PublishAttachment(actio.DataAttachment(n, map[string][]byte{"x/y.txt": yBytes, "z.txt": zBytes}[n])); err != nil {
					return nil, err
				}
			}
			return map[string]any{"published": []string{"x/y.txt", "z.txt"}}, nil
		}); err != nil {
			t.Fatalf("Capability(beta): %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := alpha.Start(ctx); err != nil {
			t.Fatalf("Start(alpha): %v", err)
		}
		if err := beta.Start(ctx); err != nil {
			t.Fatalf("Start(beta): %v", err)
		}
		apiSee(t, alpha, "alpha", "beta")
		dir := t.TempDir()
		// Pre-create a regular file at <dir>/<rid>/<rid>.res/x (the directory the helper would make for
		// the first name), so the helper's makeDir fails for it. The wrapper sets this up once the rid
		// is known, then delegates to CopyAttachmentsTo — the helper under test.
		out, err := alpha.Request(ctx, "beta", "echo", map[string]any{}, actio.RequestOptions{
			Timeout: 10 * time.Second,
			OnAttachments: func(ctx context.Context, rid actio.RID, names, paths []string) error {
				colliding := filepath.Join(dir, string(rid), string(rid)+".res", "x")
				if err := os.MkdirAll(filepath.Dir(colliding), 0o755); err != nil {
					return err
				}
				if err := os.WriteFile(colliding, []byte("a regular file where a directory is needed"), 0o644); err != nil {
					return err
				}
				return actio.CopyAttachmentsTo(dir)(ctx, rid, names, paths)
			},
		})
		if err != nil {
			t.Fatalf("Request: %v", err)
		}
		if out.FinalStatus != "confirmed" {
			t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
		}
		// The error names the first (makeDir-failed) file and not the second.
		if out.AttachmentsError == "" {
			t.Fatal("the attachments error is empty, want one naming the makeDir-failed x/y.txt")
		}
		if !strings.Contains(out.AttachmentsError, "x/y.txt") {
			t.Fatalf("the attachments error does not name the makeDir-failed x/y.txt: %q", out.AttachmentsError)
		}
		if strings.Contains(out.AttachmentsError, "z.txt") {
			t.Fatalf("the attachments error names z.txt, which was copied: %q", out.AttachmentsError)
		}
		header, _ := apiLastOutreq(t, root, "alpha")
		// The second file is copied byte for byte: the helper tries every file, not just up to the first failure.
		got, err := os.ReadFile(filepath.Join(dir, string(header.RID), string(header.RID)+".res", "z.txt"))
		if err != nil {
			t.Fatalf("the copy of z.txt (the helper must try every file): %v", err)
		}
		if !bytes.Equal(got, zBytes) {
			t.Fatalf("the copy of z.txt: %q, want %q", got, zBytes)
		}
	})
}

// TestAPIConfirmedOutcomeAttachmentsAreAnEmptyList pins the never-nil half of the outcome's attachments list: a confirmed request whose
// response lists no attachments has an outcome whose Attachments is a non-nil empty list, never nil.
func TestAPIConfirmedOutcomeAttachmentsAreAnEmptyList(t *testing.T) {
	root := t.TempDir()
	alpha := apiAgent(t, root, "alpha")
	beta := apiAgent(t, root, "beta")
	if err := alpha.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
		return map[string]any{"echoed": true}, nil
	}); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	if err := beta.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
		return map[string]any{"echoed": true}, nil // no PublishAttachment: the response lists nothing
	}); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := alpha.Start(ctx); err != nil {
		t.Fatalf("Start(alpha): %v", err)
	}
	if err := beta.Start(ctx); err != nil {
		t.Fatalf("Start(beta): %v", err)
	}
	apiSee(t, alpha, "alpha", "beta")
	out, err := alpha.Request(ctx, "beta", "echo", map[string]any{}, actio.RequestOptions{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if out.FinalStatus != "confirmed" {
		t.Fatalf("final status: %q (want confirmed)", out.FinalStatus)
	}
	if out.Attachments == nil {
		t.Fatal("the confirmed outcome's Attachments is nil, want a non-nil empty list (never nil)")
	}
	if len(out.Attachments) != 0 {
		t.Fatalf("the confirmed outcome's Attachments: %v (want empty)", out.Attachments)
	}
}

// TestAPIAbandonedOutcomeAttachmentsAreAnEmptyList pins the same half on the other path: an abandoned request with no
// captured response (the requestor stops while the exchange is waiting for an answer) has an
// outcome whose Attachments is a non-nil empty list, never nil.
func TestAPIAbandonedOutcomeAttachmentsAreAnEmptyList(t *testing.T) {
	root := t.TempDir()
	alpha := apiAgent(t, root, "alpha")
	beta := apiAgent(t, root, "beta")
	if err := alpha.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
		return map[string]any{"echoed": true}, nil
	}); err != nil {
		t.Fatalf("Capability(alpha): %v", err)
	}
	// The handler blocks until the exchange is cancelled: the requestor's stop abandons the exchange
	// while it is waiting for an answer, so no response is captured.
	handlerCalled := make(chan struct{})
	if err := beta.Capability(apiEchoCap(), func(ctx context.Context, p json.RawMessage, c *actio.CallContext) (any, error) {
		close(handlerCalled)
		<-ctx.Done()
		return nil, ctx.Err()
	}); err != nil {
		t.Fatalf("Capability(beta): %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := alpha.Start(ctx); err != nil {
		t.Fatalf("Start(alpha): %v", err)
	}
	if err := beta.Start(ctx); err != nil {
		t.Fatalf("Start(beta): %v", err)
	}
	apiSee(t, alpha, "alpha", "beta")
	type reqRes struct {
		out actio.Outcome
		err error
	}
	reqCh := make(chan reqRes, 1)
	go func() {
		out, err := alpha.Request(ctx, "beta", "echo", map[string]any{}, actio.RequestOptions{Timeout: 10 * time.Second})
		reqCh <- reqRes{out, err}
	}()
	select {
	case <-handlerCalled:
	case <-time.After(apiBound): // named bound
		t.Fatal("the handler was never called within the bound")
	}
	// Stop the requestor while the exchange is in flight: the in-flight exchange abandons, with no
	// captured response.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopCancel()
	if err := alpha.Stop(stopCtx, actio.StopOptions{}); err != nil {
		t.Fatalf("Stop(alpha): %v", err)
	}
	var res reqRes
	select {
	case res = <-reqCh:
	case <-time.After(apiBound): // named bound
		t.Fatal("the request did not return within the bound of the stop")
	}
	if res.err != nil {
		t.Fatalf("Request: %v", res.err)
	}
	if res.out.FinalStatus != "abandoned" {
		t.Fatalf("final status: %q (want abandoned)", res.out.FinalStatus)
	}
	if res.out.Attachments == nil {
		t.Fatal("the abandoned outcome's Attachments is nil, want a non-nil empty list (never nil)")
	}
	if len(res.out.Attachments) != 0 {
		t.Fatalf("the abandoned outcome's Attachments: %v (want empty)", res.out.Attachments)
	}
}
