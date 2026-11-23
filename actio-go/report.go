// What the agent reports about itself (D-26): its own activity and the optional status fields, the
// work each capability accepted, and the enabled state it can read.
//
// The library stays the only writer of status.json (D-26, D-8): a report is an input to the status
// it builds, never a write. A report that flips busy/idle is published at once, with its diarium
// line, as D-8 does; every other change is coalesced by busyLoop into one status write within
// Config.ReportDebounce, with no line. The reports outlive a run — they live in agentShared — so a
// report made before Start or after Stop is used by the next start; a stop clears them (D-10).
package actio

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"unicode/utf8"
)

// The two caps of a report (D-26): an agent reports the work in progress, not history, and the
// published status stays small. Both are rejections, not truncations.
const (
	maxReportTasks = 100
	maxReportMsg   = 1000
)

// workReport is what one capability reported: the work it accepted and still runs, and its backlog.
type workReport struct {
	running int
	queue   int
}

// reportState is what the agent reported about itself (D-26). It lives in agentShared, so it
// survives a run: a report made before Start or after Stop is kept for the next start, and only a
// stop clears it (D-10).
type reportState struct {
	// mu guards every field below. It is a leaf: Report and ReportWork take it alone and never take
	// pubMu, and the status build and busy() take it under pubMu. The order is pubMu, then
	// reportState.mu, and it is never held across a write, a send or a callback (see "Runtime model"
	// in internals.md).
	mu         sync.Mutex
	busy       bool                  // the last reported busy flag: it has no clear (D-26)
	msg        *string               // nil: msg is not in status.json
	load       *float64              // nil: load is not in status.json
	contention *bool                 // nil: contention is not in status.json
	tasks      []StatusTask          // nil: tasks is not in status.json
	work       map[string]workReport // one entry per capability that reported, by name
	dirty      bool                  // a reported change no status build has carried yet (D-26)
}

// ReportOption is one field of a Report call (D-26). Only this package's constructors make one: an
// omitted option leaves the field as it is, a With* sets it, and a Clear* removes the field from
// status.json. Within one call, the last option for a field wins.
type ReportOption func(*reportPatch)

// reportPatch is one call's changes, before they are validated and applied. A field whose has flag
// is false was not given; a field whose has flag is true and whose value is nil is a clear.
type reportPatch struct {
	hasBusy bool
	busy    bool

	hasMsg bool
	msg    *string

	hasLoad bool
	load    *float64

	hasContention bool
	contention    *bool

	hasTasks bool
	tasks    []StatusTask
}

// WithBusy reports the agent as busy (true) or not (false) (D-26). A reported false never forces
// idle while an exchange is in flight: the conditions are ORed. Busy has no clear.
func WithBusy(busy bool) ReportOption {
	return func(p *reportPatch) {
		p.hasBusy, p.busy = true, busy
	}
}

// WithMsg sets status.json's msg (D-26). The empty string is stored as a clear: the field cannot
// carry it, because msg has omitempty.
func WithMsg(msg string) ReportOption {
	return func(p *reportPatch) {
		p.hasMsg = true
		if msg == "" {
			p.msg = nil
			return
		}
		p.msg = &msg
	}
}

// ClearMsg removes msg from status.json, so the key is absent, not empty (D-26).
func ClearMsg() ReportOption {
	return func(p *reportPatch) {
		p.hasMsg, p.msg = true, nil
	}
}

// WithLoad sets status.json's load, the agent's estimated load in percent; anything outside 0–100,
// or not a finite number, is rejected (D-26).
func WithLoad(load float64) ReportOption {
	return func(p *reportPatch) {
		p.hasLoad, p.load = true, &load
	}
}

// ClearLoad removes load from status.json, so the key is absent, not zero (D-26).
func ClearLoad() ReportOption {
	return func(p *reportPatch) {
		p.hasLoad, p.load = true, nil
	}
}

// WithContention sets status.json's contention, the agent's own claim that it is contended (D-26).
func WithContention(contention bool) ReportOption {
	return func(p *reportPatch) {
		p.hasContention, p.contention = true, &contention
	}
}

// ClearContention removes contention from status.json, so the key is absent, not false (D-26).
func ClearContention() ReportOption {
	return func(p *reportPatch) {
		p.hasContention, p.contention = true, nil
	}
}

// WithTasks sets status.json's tasks, the work the agent discloses (D-26). Each item is validated
// against the status schema's own task rule, and its capability must be registered. A nil or empty
// slice is stored as a clear.
func WithTasks(tasks []StatusTask) ReportOption {
	return func(p *reportPatch) {
		p.hasTasks, p.tasks = true, tasks
	}
}

// ClearTasks removes tasks from status.json, so the key is absent, not empty (D-26).
func ClearTasks() ReportOption {
	return func(p *reportPatch) {
		p.hasTasks, p.tasks = true, nil
	}
}

// Report reports the agent's own activity: busy with no exchange in flight, and the optional
// status.json fields msg, load, contention and tasks (D-26). The library stays the only writer of
// status.json: the values are inputs to the status it builds, and no file is written here.
//
// Every option is validated before any of them is applied, so a rejected call changes nothing; a
// rejection wraps ErrInvalidReport. A change that flips busy/idle is published at once, with its
// diarium status line and its StatusEvent, as D-8 does; every other change is coalesced into one
// status write within Config.ReportDebounce, with no diarium line. The heartbeat always publishes
// the latest values.
//
// It is safe to call from any goroutine, and it must not race with Capability: a task's capability
// is checked against the registrations, and registering while reporting is not supported. Stop and
// a restart clear the reports (D-10); calls made before Start or after Stop are kept for the next
// start, whose first status carries them.
func (a *Agent) Report(opts ...ReportOption) error {
	var patch reportPatch
	for _, opt := range opts {
		if opt == nil {
			return fmt.Errorf("%w: a nil option", ErrInvalidReport)
		}
		opt(&patch)
	}
	if err := a.checkReport(&patch); err != nil {
		return err
	}
	a.applyReport(&patch)
	a.reported()
	return nil
}

// ReportWork reports the work one registered capability accepted: running is the work it still runs
// and queue its backlog (D-26). reported running adds to the library's own in-flight count in
// capability_status, and a reported running above zero also makes the agent busy (D-8 as amended);
// reported queue is capability_status.queue, which the library used to hardcode at 0 (D-7).
//
// The counts are validated before anything is stored: an unregistered name, or a count below zero,
// is a rejection that wraps ErrInvalidReport and changes nothing. The publish is coalesced like
// Report's, unless the state flips, and the same lifecycle applies: a stop clears the reports, and
// calls made before Start or after Stop are kept for the next start.
func (a *Agent) ReportWork(name string, running, queue int) error {
	if _, ok := a.shared.caps[name]; !ok {
		return fmt.Errorf("%w: the capability %q is not registered", ErrInvalidReport, name)
	}
	if running < 0 {
		return fmt.Errorf("%w: running is %d, it must be 0 or more", ErrInvalidReport, running)
	}
	if queue < 0 {
		return fmt.Errorf("%w: queue is %d, it must be 0 or more", ErrInvalidReport, queue)
	}
	r := &a.shared.reports
	r.mu.Lock()
	if r.work == nil {
		r.work = map[string]workReport{}
	}
	r.work[name] = workReport{running: running, queue: queue}
	r.dirty = true
	r.mu.Unlock()
	a.reported()
	return nil
}

// Disabled reports whether the enable command disabled this run (D-26). It is false before the
// first Start and after a fresh start, whatever an earlier run's enable did (D-10), and it keeps
// the stopped run's value after Stop. Read-only: enable stays the only writer.
func (a *Agent) Disabled() bool {
	st := a.cur()
	st.pubMu.Lock()
	defer st.pubMu.Unlock()
	return st.enabled != nil && *st.enabled
}

// reported is what a stored report does next: every valid call wakes busyLoop, so a busy flip is
// published at once and every other change is published when the debounce window closes (D-26). The
// sends take no lock and never block; on a run that is not live (before Start, after Stop) nobody
// reads them, and the values wait for the next start's first status (D-9).
func (a *Agent) reported() {
	st := a.cur()
	st.kickBusy()
	fireSignal(st.reportKick)
}

// checkReport validates a patch, holding no lock and changing nothing (D-26).
func (a *Agent) checkReport(patch *reportPatch) error {
	if patch.hasMsg && patch.msg != nil {
		if !utf8.ValidString(*patch.msg) {
			return fmt.Errorf("%w: msg is not valid UTF-8", ErrInvalidReport)
		}
		if n := utf8.RuneCountInString(*patch.msg); n > maxReportMsg {
			return fmt.Errorf("%w: msg is %d runes, the cap is %d", ErrInvalidReport, n, maxReportMsg)
		}
	}
	if patch.hasLoad && patch.load != nil {
		load := *patch.load
		if math.IsNaN(load) || math.IsInf(load, 0) || load < 0 || load > 100 {
			return fmt.Errorf("%w: load is %v, it must be a finite number within 0-100", ErrInvalidReport, load)
		}
	}
	if patch.hasTasks && len(patch.tasks) > maxReportTasks {
		return fmt.Errorf("%w: tasks has %d items, the cap is %d", ErrInvalidReport, len(patch.tasks), maxReportTasks)
	}
	for i, task := range patch.tasks {
		if err := a.checkTask(task); err != nil {
			return fmt.Errorf("%w: tasks item %d: %v", ErrInvalidReport, i, err)
		}
	}
	return nil
}

// checkTask validates one task item: the same rule status.json's tasks array applies (D-26), the
// capability it names must be registered, and its text must be valid UTF-8, which the JSON writer
// would otherwise replace silently.
func (a *Agent) checkTask(task StatusTask) error {
	if !utf8.ValidString(task.Name) {
		return errors.New("name is not valid UTF-8")
	}
	if !utf8.ValidString(task.Title) {
		return errors.New("title is not valid UTF-8")
	}
	raw, err := json.Marshal(task) // a NaN progress has no JSON form: that is a rejection too
	if err != nil {
		return err
	}
	if _, err := validateStatusTask(raw); err != nil {
		return err
	}
	if _, ok := a.shared.caps[task.Capability]; !ok {
		return fmt.Errorf("the capability %q is not registered", task.Capability)
	}
	return nil
}

// applyReport stores a validated patch under the report lock (D-26). The tasks are a deep copy of
// the caller's, so a caller that mutates its slice or a Progress pointer later changes nothing that
// was reported.
func (a *Agent) applyReport(patch *reportPatch) {
	r := &a.shared.reports
	r.mu.Lock()
	defer r.mu.Unlock()
	if patch.hasBusy {
		r.busy = patch.busy
	}
	if patch.hasMsg {
		r.msg = patch.msg
	}
	if patch.hasLoad {
		r.load = patch.load
	}
	if patch.hasContention {
		r.contention = patch.contention
	}
	if patch.hasTasks {
		if len(patch.tasks) == 0 {
			r.tasks = nil
		} else {
			r.tasks = copyStatusTasks(patch.tasks)
		}
	}
	r.dirty = true
}

// copyStatusTasks is the deep copy a report keeps of its tasks: a new slice, and a new Progress
// pointer per task (D-26).
func copyStatusTasks(tasks []StatusTask) []StatusTask {
	out := make([]StatusTask, len(tasks))
	for i, task := range tasks {
		out[i] = task
		if task.Progress != nil {
			progress := *task.Progress
			out[i].Progress = &progress
		}
	}
	return out
}

// reportedBusy is D-26's half of D-8: the agent reported itself busy, or a capability reported work
// it is still running. The caller holds no lock of the order, or pubMu (this is a leaf).
func (a *Agent) reportedBusy() bool {
	r := &a.shared.reports
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.busy {
		return true
	}
	for _, work := range r.work {
		if work.running > 0 {
			return true
		}
	}
	return false
}

// pending reports whether a reported change has not reached a status file yet (D-26).
func (r *reportState) pending() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dirty
}

// reportSnapshot is one status build's copy of the reports: the fields the status carries, and one
// entry per capability that reported (D-26).
type reportSnapshot struct {
	msg        *string
	load       *float64
	contention *bool
	tasks      []StatusTask
	work       map[string]workReport
}

// snapshot copies the reports out under their lock. spend says the status about to be written
// carries them: a pending report is then spent, so a tick always takes the latest values and a
// debounce timer that fires afterwards publishes nothing. The nil-able fields are copied so no
// caller shares a pointer with the reports; the tasks are already a copy Report owns and no one
// mutates.
func (r *reportState) snapshot(spend bool) reportSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	var snap reportSnapshot
	if r.msg != nil {
		msg := *r.msg
		snap.msg = &msg
	}
	if r.load != nil {
		load := *r.load
		snap.load = &load
	}
	if r.contention != nil {
		contention := *r.contention
		snap.contention = &contention
	}
	snap.tasks = r.tasks
	if len(r.work) > 0 {
		snap.work = make(map[string]workReport, len(r.work))
		for name, work := range r.work {
			snap.work[name] = work
		}
	}
	if spend {
		r.dirty = false
	}
	return snap
}

// clear drops every report. The stop's step 1 does it, so the next start begins from fresh state
// (D-26, D-10); a report made after that point is kept for the next start and never reaches the
// stop's inactive (D-9).
func (r *reportState) clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.busy = false
	r.msg = nil
	r.load = nil
	r.contention = nil
	r.tasks = nil
	r.work = nil
	r.dirty = false
}
