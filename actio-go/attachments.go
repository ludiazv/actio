// D-25 attachments: the shared machinery, one file owning the attachment rules. The item kinds,
// the containment rule, the item writer (generator to atomic write), the request-item cleanup
// (the refusal half and the call's end), the handler paths, and the copy helper. The requestor and
// the receiver hold only the call sites and the per-exchange state.
//
// Envelope names are /-separated on every OS: they are built and compared with path, and converted
// with filepath.FromSlash only when resolving on disk.
package actio

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// attachmentsDeadlineMargin is the margin: the deadline signal fires at
// response.ts + ConfirmTimeout - attachmentsDeadlineMargin, a warning only. It is a named constant,
// not a config key.
const attachmentsDeadlineMargin = 15 * time.Second

// attachmentNameOk is the containment rule, shared by the item names, the acceptance check
// and the callback. It refuses a name that would escape forum: an empty segment, a . or ..
// segment, a backslash (a separator on Windows), or a NUL.
func attachmentNameOk(name string) bool {
	if strings.ContainsRune(name, '\\') || strings.ContainsRune(name, 0) {
		return false
	}
	for _, seg := range strings.Split(name, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

// attachmentNameOf checks an item: exactly one of Path, Data, Generate is set, and the name, which must
// pass the containment rule. For a Path, the name defaults to the file's basename. A struct item with zero or more
// than one source set is refused, as is a name that breaks the containment rule. This is the one
// resolution site per path: the item writers take the resolved name and do not re-derive it.
func attachmentNameOf(a Attachment) (string, error) {
	set := 0
	if a.Path != "" {
		set++
	}
	if a.Data != nil {
		set++
	}
	if a.Generate != nil {
		set++
	}
	if set != 1 {
		return "", fmt.Errorf("actio: an attachment item sets %d sources, want exactly one", set)
	}
	name := a.Name
	if a.Path != "" && name == "" {
		name = filepath.Base(a.Path)
	}
	if name == "" {
		return "", fmt.Errorf("actio: an attachment item needs a name (Data and Generate require it; Path defaults to the basename)")
	}
	if !attachmentNameOk(name) {
		return "", fmt.Errorf("actio: the attachment name %q breaks the containment rule", name)
	}
	return name, nil
}

// writeAttachmentItem writes one attachment item into forum/<ridFolder>/<name>, atomically, and
// returns the forum-relative name (a /-separated path). It takes the resolved name (the caller did
// the item check via attachmentNameOf) and runs the generator (if any) with the given ctx. A path
// item streams with copyFile; data and generated items use writeBytesAtomic. A path that names no
// file (or a directory), or a generator that fails, is a refusal. The caller does the uniqueness
// check.
func writeAttachmentItem(ctx context.Context, files *fileIO, forumDir, ridFolder, tmpDir, name string, a Attachment) (string, error) {
	rel := path.Join(ridFolder, name)
	target := filepath.Join(forumDir, filepath.FromSlash(rel))
	if err := files.makeDir(filepath.Dir(target)); err != nil { // the exchange's folder in forum
		return "", err
	}
	switch {
	case a.Path != "":
		if err := files.copyFile(a.Path, target, tmpDir); err != nil { // a path that names no file is a refusal
			return "", fmt.Errorf("actio: the attachment %q names no file: %v", a.Path, err)
		}
	case a.Data != nil:
		if err := files.writeBytesAtomic(target, a.Data, tmpDir); err != nil {
			return "", err
		}
	default: // Generate
		if err := ctx.Err(); err != nil {
			return "", err // the caller's cancellation fired during this phase
		}
		data, err := a.Generate(ctx)
		if err != nil {
			return "", fmt.Errorf("actio: the generator for %q failed: %v", name, err)
		}
		if err := files.writeBytesAtomic(target, data, tmpDir); err != nil {
			return "", err
		}
	}
	return rel, nil
}

// cleanupRequestItems is the refusal half of the request-item cleanup: remove every file the call wrote and its
// <rid>.req/ folder. A file or folder that is already gone is not an error.
func cleanupRequestItems(files *fileIO, forumDir string, rid RID, rel []string) {
	for _, name := range rel {
		_ = files.removePath(filepath.Join(forumDir, filepath.FromSlash(name)))
	}
	_ = files.removePath(filepath.Join(forumDir, string(rid)+".req"))
}

// attachmentPaths returns the absolute paths of the request attachments in forum, in the same order
// as the names. Nothing is filtered here: the 109 check refused the request with 109 before any work started,
// so every name a handler is given already lies inside forum.
func attachmentPaths(names []string, forumDir string) []string {
	paths := make([]string, 0, len(names))
	for _, name := range names {
		paths = append(paths, filepath.Join(forumDir, filepath.FromSlash(name)))
	}
	return paths
}

// writeRequestAttachments is B1's item phase: process the items in list order, each generator once, each
// item written atomically, before the request file. A refusal (a name that breaks the containment rule, a path that
// names no file, a generator that fails, the caller's cancellation) removes every file this call
// already wrote and its <rid>.req/ folder, so nothing is left behind. The generators run before the
// exchange exists, so the only bound on them is the caller's own cancellation (ctx).
func writeRequestAttachments(st *agentState, ctx context.Context, rid RID, items []Attachment) ([]string, error) {
	reqDir := string(rid) + ".req"
	published := []string{}
	seen := map[string]struct{}{}
	for _, a := range items {
		name, err := attachmentNameOf(a) // The resolved name, once per item
		if err != nil {
			cleanupRequestItems(st.files, st.folders.forum, rid, published)
			return nil, err
		}
		if _, dup := seen[name]; dup {
			cleanupRequestItems(st.files, st.folders.forum, rid, published)
			return nil, fmt.Errorf("actio: the attachment name %q is not unique in this call", name)
		}
		seen[name] = struct{}{}
		rel, err := writeAttachmentItem(ctx, st.files, st.folders.forum, reqDir, st.folders.agent, name, a)
		if err != nil {
			cleanupRequestItems(st.files, st.folders.forum, rid, published)
			return nil, err
		}
		published = append(published, rel)
	}
	return published, nil
}

// attachmentsOutcome builds the outcome's attachments: are the response's attachments, never nil,
// in order. Names that break the containment rule (judged on the name as written) or that resolve outside
// `forum` or are a broken link (judged on where the name leads) are left out of both the outcome and the
// callback, and each one is logged once (rid + name). It returns the names (the outcome's
// Attachments) and the paths (for the callback). The name check here is deliberate: these are peer
// names from the response, not items, so attachmentNameOf does not apply — do not "tidy" this call
// away.
func attachmentsOutcome(st *agentState, rid RID, body *ResponseBody) (names, paths []string) {
	if body == nil {
		return []string{}, nil
	}
	names = []string{}
	for _, name := range body.Attachments {
		if !attachmentNameOk(name) {
			st.logf("the response attachment %q of %s breaks the containment rule; it is left out of the outcome and the callback", name, rid)
			continue
		}
		joined := filepath.Join(st.folders.forum, filepath.FromSlash(name))
		if !st.files.resolvedInside(st.folders.forum, joined) {
			st.logf("the response attachment %q of %s resolves out of the forum, or is a broken link; it is left out of the outcome and the callback", name, rid)
			continue
		}
		names = append(names, name)
		paths = append(paths, joined)
	}
	return names, paths
}

// deadlineSignal is A3: the deadline signal of the callback's context. It fires at
// response.ts + ConfirmTimeout - attachmentsDeadlineMargin (read through the agent's clock), or at
// once if that instant has passed. It is a capacity-1 channel; firing it is a non-blocking send. The
// returned stop function stops the timer.
func deadlineSignal(now time.Time, confirmTimeout time.Duration, bodyTS int64) (chan struct{}, func()) {
	sig := make(chan struct{}, 1)
	deadline := time.Unix(bodyTS, 0).Add(confirmTimeout - attachmentsDeadlineMargin)
	if !deadline.After(now) {
		sig <- struct{}{} // the instant has passed: fire at once (the channel was just created empty, so it cannot block)
		return sig, func() {}
	}
	timer := time.AfterFunc(deadline.Sub(now), func() {
		fireSignal(sig)
	})
	return sig, func() { timer.Stop() }
}

// runCallback runs the attachments callback on its own goroutine (no lock is held
// across it), with the stop bound. The callback sends its return on a channel of capacity 1, so a
// late return never blocks and is dropped. The waiter selects on that channel and on stopCh; when
// stopCh fires first, it waits for the channel at most stopGrace more, on the stopGraceTimer. When
// that bound expires, it ends the exchange as an abandon (the late return is ignored) and reports
// it; the outcome then carries the captured Response and its Attachments, with
// AttachmentsError "". A callback error never stops the protocol: one log event, the message
// in the outcome.
func runCallback(st *agentState, ctx context.Context, cancel context.CancelFunc, cb AttachmentsCallback, stopCh <-chan struct{}, grace time.Duration, ex *outbound, body *ResponseBody, out *Outcome, names, paths []string) (Outcome, bool) {
	defer cancel() // the deadline timer, the signal registration, and the ctx
	done := make(chan error, 1)
	go func() { done <- cb(ctx, ex.rid, names, paths) }()
	fail := func(e error) {
		if e != nil {
			out.AttachmentsError = e.Error()
			st.emit(LogEvent{Message: fmt.Sprintf("the attachments callback for %s failed: %v", ex.rid, e)})
		}
	}
	select {
	case e := <-done:
		fail(e)
		return *out, false
	case <-stopCh:
		stopGraceTimer := time.After(grace) // The named stop bound on the callback
		select {
		case e := <-done:
			fail(e)
			return *out, false
		case <-stopGraceTimer:
			ab := st.req.abandon(ex)                  // the late return is ignored
			ab.Response, ab.Attachments = body, names // The captured response and its attachments
			return ab, true
		}
	}
}

// CopyAttachmentsTo is a ready callback that copies each response attachment, atomically, to
// <dir>/<rid>/<forum-relative name>, creating the folders. It tries every file, then returns one
// error naming the files it could not copy. The library never deletes the copies. This is what
// LLM-driven callers (pi-actio, claude-actio) use, because they read files later than the
// receiver's 120 s window.
func CopyAttachmentsTo(dir string) AttachmentsCallback {
	files := newFileIO(&nopProvider{})
	return func(ctx context.Context, rid RID, names, paths []string) error {
		var failed []string
		for i, name := range names {
			dst := filepath.Join(dir, string(rid), filepath.FromSlash(name))
			if err := files.makeDir(filepath.Dir(dst)); err != nil {
				failed = append(failed, name)
				continue
			}
			if err := files.copyFile(paths[i], dst, filepath.Dir(dst)); err != nil {
				failed = append(failed, name)
				continue
			}
		}
		if len(failed) > 0 {
			return fmt.Errorf("actio: the attachments callback could not copy: %v", failed)
		}
		return nil
	}
}
