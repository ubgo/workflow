package recorder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Defaults of a Reconciler.
const (
	DefaultEvery = 30 * time.Second // between two passes of Run
	DefaultPage  = 100              // runs read per page
	DefaultPages = 10               // pages read per pass
	callChunk    = 500              // calls per PutCalls
)

// Reconciler fills what the Recorder's observer missed (the observer sees
// each notice at most once, so a copy that must be complete reads the
// journal too). Each pass reads the engine's runs a page at
// a time, going on from where the last pass stopped and starting again at
// the first page after the last, and for each run:
//
//   - a run that stopped (done, cancelled, failed, changed) whose row
//     changed since it was last copied in full is copied in full from the
//     engine's view of it: the run, every call of every attempt and
//     generation the engine keeps, and the lines on its page;
//   - a run still going whose status, instance, generation, attempt or
//     version in the history differs takes the engine's;
//   - anything else is left alone.
//
// A Reconciler with WithRetention: a run the history does not hold, or holds as ended (a row a
// late notice made after a prune), whose end is already past the
// retention's age is not copied, so a pruned run is never copied back while
// the engine still keeps it; the next prune drops such a row. A row not
// ended is copied, so a run that ended without a notice is pruned too.
//
// It never changes a run on the engine. It shares the Recorder's store,
// clock, bounds and Redactor, so its copies are kept as the observer's are.
// A run the engine pruned before any copy was made cannot be filled.
//
// Three changes of a stopped run do not show on the engine's row, so a run
// already copied is not copied again for them alone; any later change of the
// row brings them too:
//
//   - the end of a child that comes after its parent was cancelled, or after
//     the call that waited for it was reset: the engine keeps it with the
//     run's past records, which RunRow.Records does not count;
//   - the line on its page saying that a detached child stopped as changed
//     after the run ended: RunRow.Records does not count page lines;
//   - a resumed run that failed again with the same error, when no pass saw
//     it live and no notice told of it.
type Reconciler struct {
	rec     *Recorder
	src     Source
	every   time.Duration
	page    int
	pages   int
	flow    string
	retain  *Retention
	mu      sync.Mutex
	cursor  workflow.RunID
	unread  map[string]bool // the runs that could not be read, each told once
	running atomic.Bool
}

// ReconcileOption sets up a Reconciler.
type ReconcileOption func(*Reconciler)

// WithEvery is the pause between two passes of Run; 0 or less: DefaultEvery.
func WithEvery(d time.Duration) ReconcileOption { return func(r *Reconciler) { r.every = d } }

// WithPageSize is how many runs one read takes; 0 or less: DefaultPage.
func WithPageSize(n int) ReconcileOption { return func(r *Reconciler) { r.page = n } }

// WithPages bounds the pages one pass reads; 0 or less: DefaultPages.
func WithPages(n int) ReconcileOption { return func(r *Reconciler) { r.pages = n } }

// WithOnlyFlow scopes the reconciler to one flow's runs, for an engine other
// apps share.
func WithOnlyFlow(name string) ReconcileOption { return func(r *Reconciler) { r.flow = name } }

// WithRetention prunes the store with this retention after each pass of Run.
func WithRetention(ret Retention) ReconcileOption { return func(r *Reconciler) { r.retain = &ret } }

// Reconciler makes a reconciler that fills this recorder's store from src.
func (r *Recorder) Reconciler(src Source, opts ...ReconcileOption) (*Reconciler, error) {
	if src == nil {
		return nil, fmt.Errorf("%w: recorder: no source", workflow.ErrMisuse)
	}
	rc := &Reconciler{rec: r, src: src}
	for _, o := range opts {
		if o != nil {
			o(rc)
		}
	}
	if rc.every <= 0 {
		rc.every = DefaultEvery
	}
	if rc.page <= 0 {
		rc.page = DefaultPage
	}
	if rc.pages <= 0 {
		rc.pages = DefaultPages
	}
	if rc.retain != nil {
		if _, err := rc.retain.BatchSize(); err != nil {
			return nil, err
		}
	}
	return rc, nil
}

// Report says what one pass did.
type Report struct {
	Runs    int  // runs read from the engine
	Copied  int  // runs copied in full, the copy landed
	Updated int  // live runs whose state was taken from the engine, the write landed
	Lost    int  // copies and updates the history kept out for a newer copy (the next pass tries again)
	Calls   int  // calls written by full copies
	Failed  int  // runs whose copy failed (the next pass tries again)
	Damaged int  // runs that cannot be read, so not copied
	Expired int  // runs not in the history, or held ended, and already past its retention: not copied
	Wrapped bool // the pass read the last page: the next starts at the first
}

// Once runs one pass. A run whose copy fails is counted and the pass goes
// on; the error returned joins those failures with any read error. The runs that
// cannot be read (backend.DamagedError) stop it neither: Report.Damaged counts them
// in each pass, and the error names each once.
func (rc *Reconciler) Once(ctx context.Context) (Report, error) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	var rep Report
	var errs []error
	for range rc.pages {
		readAt := rc.rec.opt.clock.Now()
		p, err := reading(ctx, func(ctx context.Context) (backend.RunPage, error) {
			return rc.src.Query(ctx, backend.RunQuery{Flow: rc.flow, After: rc.cursor, Limit: rc.page})
		})
		var damaged *backend.DamagedError
		if errors.As(err, &damaged) {
			rep.Damaged += len(damaged.Names)
			if rc.newlyUnread(damaged.Names) {
				errs = append(errs, fmt.Errorf("recorder: query: %w", err))
			}
			err = nil
		}
		if err != nil {
			return rep, errors.Join(append(errs, fmt.Errorf("recorder: query: %w", err))...)
		}
		if err := rc.handlePage(ctx, p.Runs, readAt, &rep); err != nil {
			errs = append(errs, err)
		}
		rc.cursor = p.Next
		if p.Next == "" {
			rep.Wrapped = true
			break
		}
	}
	return rep, errors.Join(errs...)
}

// readWithin bounds each read of a pass. The ctx of Run ends only when the app stops, and
// a connection that breaks may say nothing: without a bound the copies would stop, and
// nobody would hear of it.
const readWithin = 5 * time.Minute

// reading runs one read of a pass within readWithin.
func reading[T any](ctx context.Context, fn func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, readWithin)
	defer cancel()
	return fn(ctx)
}

// heads reads what the history holds of the runs.
func (rc *Reconciler) heads(ctx context.Context, ids []workflow.RunID) (map[workflow.RunID]Head, error) {
	return reading(ctx, func(ctx context.Context) (map[workflow.RunID]Head, error) { return rc.rec.store.Heads(ctx, ids) })
}

// newlyUnread notes the runs and reports whether one of them is new. A run that can be
// read again is forgotten (handlePage), so that it is told when it fails once more.
func (rc *Reconciler) newlyUnread(ids []string) (news bool) {
	for _, id := range ids {
		if !rc.unread[id] {
			if rc.unread == nil {
				rc.unread = map[string]bool{}
			}
			rc.unread[id], news = true, true
		}
	}
	return news
}

// handlePage compares one page of rows with the history.
func (rc *Reconciler) handlePage(ctx context.Context, rows []backend.RunRow, readAt time.Time, rep *Report) error {
	if len(rows) == 0 {
		return nil
	}
	ids := make([]workflow.RunID, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}
	heads, err := rc.heads(ctx, ids)
	if err != nil {
		return fmt.Errorf("recorder: heads: %w", err)
	}
	var errs []error
	for _, row := range rows {
		rep.Runs++
		delete(rc.unread, string(row.ID))
		h, known := heads[row.ID]
		if rc.expired(row, h, known, readAt) {
			rep.Expired++
			continue
		}
		var out outcome
		var landed *int // what counts a write of this kind that landed
		switch {
		case row.Status.Stopped() && (!known || h.Synced != rc.fingerprint(row)):
			out, err = rc.copyStopped(ctx, row, readAt)
			landed = &rep.Copied
		case !row.Status.Stopped() && (!known || !inStep(h, row)):
			out, err = rc.updateLive(ctx, row, readAt)
			landed = &rep.Updated
		default:
			continue
		}
		rep.Calls += out.calls
		switch {
		case err != nil:
			rep.Failed++
			errs = append(errs, err)
		case out.landed:
			*landed++
		default:
			rep.Lost++
		}
	}
	return errors.Join(errs...)
}

// expired reports whether a run is past the history's retention and would be
// pruned at once. It is asked only of a run the history does not hold, or
// holds as ended (prune drops it): any other row is written, so that the
// prune, which keeps rows not ended, can drop it once it ended.
func (rc *Reconciler) expired(row backend.RunRow, h Head, known bool, readAt time.Time) bool {
	if rc.retain == nil || known && !h.Status.Ended() {
		return false
	}
	_, drop := rc.retain.Due(Run{Flow: row.Flow, Status: row.Status, Ended: row.Ended}, readAt)
	return drop
}

// outcome is what became of one run in a pass.
type outcome struct {
	calls  int  // the calls of a copy that was written, also when it could not be looked at after
	landed bool // the history holds what was written; false: a newer copy kept it out
}

// copyStopped copies a run that stopped, in full.
func (rc *Reconciler) copyStopped(ctx context.Context, row backend.RunRow, readAt time.Time) (out outcome, err error) {
	if out.calls, err = rc.copyRun(ctx, row, readAt); err == nil {
		synced := rc.fingerprint(row)
		out.landed, err = rc.landed(ctx, row.ID, func(h Head) bool { return h.Synced == synced })
	}
	if err != nil {
		err = fmt.Errorf("recorder: copy %s: %w", row.ID, err)
	}
	return out, err
}

// updateLive takes the state of a run still going from the engine's row.
func (rc *Reconciler) updateLive(ctx context.Context, row backend.RunRow, readAt time.Time) (out outcome, err error) {
	if err = rc.rec.store.PutRun(ctx, rc.rowWrite(row, readAt)); err == nil {
		out.landed, err = rc.landed(ctx, row.ID, func(h Head) bool { return inStep(h, row) })
	}
	if err != nil {
		err = fmt.Errorf("recorder: update %s: %w", row.ID, err)
	}
	return out, err
}

// landed reports whether the run's row holds what want looks for, after a
// write that a newer copy may have kept out.
func (rc *Reconciler) landed(ctx context.Context, id workflow.RunID, want func(Head) bool) (bool, error) {
	hs, err := rc.heads(ctx, []workflow.RunID{id})
	if err != nil {
		return false, fmt.Errorf("recorder: heads: %w", err)
	}
	h, ok := hs[id]
	return ok && want(h), nil
}

// inStep reports whether the history holds a live run as the engine's row
// has it. The record count is left out: it grows with every saved call, and
// would have each pass write every busy run again.
func inStep(h Head, row backend.RunRow) bool {
	return h.Status == row.Status && h.Instance == row.Instance && h.Generation == row.Generation && h.Attempt == row.Attempt &&
		h.Version == row.Pin
}

// Fingerprint names the state of an engine row the Reconciler copied: a row
// with another fingerprint changed since. A resumed run that fails again may
// differ in its error alone, so the error is in it, as a hash. The Reconciler
// takes it of the row with its error redacted, so a hash kept in the history
// tells nothing the history does not.
func Fingerprint(row backend.RunRow) string {
	saved := ""
	if row.Err != nil {
		h := sha256.Sum256([]byte(row.Err.Msg + "\x00" + row.Err.Code))
		saved = hex.EncodeToString(h[:8])
	}
	return fmt.Sprintf("%s|%d|%s|%d|%d|%d|%s|%s", row.Status, row.Pin, row.Instance, row.Generation, row.Attempt, row.Records,
		row.Ended.UTC().Format(time.RFC3339Nano), saved)
}

// fingerprint is Fingerprint of the row as the history keeps it.
func (rc *Reconciler) fingerprint(row backend.RunRow) string {
	if row.Err != nil {
		e := rc.rec.opt.errText(row.Flow, "", row.Err.Msg, row.Err.Code)
		row.Err = &journal.SavedError{Msg: e.Msg, Code: e.Code}
	}
	return Fingerprint(row)
}

// rowWrite is an engine row as a status write.
func (rc *Reconciler) rowWrite(row backend.RunRow, readAt time.Time) RunWrite {
	o := &rc.rec.opt
	w := RunWrite{Kind: FromCopy, Wrote: o.clock.Now(), Run: Run{ID: row.ID, Flow: row.Flow, Key: row.Key, Version: row.Pin,
		Instance: row.Instance, Generation: row.Generation, Attempt: row.Attempt, Labels: row.Labels, Source: row.Source, Status: row.Status,
		Created: row.Created, Ended: row.Ended, At: readAt, Copied: readAt}}
	if row.Err != nil {
		w.Err = o.errText(row.Flow, "", row.Err.Msg, row.Err.Code)
	}
	return w
}

// copyRun copies a run in full from the engine's view of it, the calls
// first, so a run row marked synced always has its calls.
func (rc *Reconciler) copyRun(ctx context.Context, row backend.RunRow, readAt time.Time) (int, error) {
	o := &rc.rec.opt
	v, err := reading(ctx, func(ctx context.Context) (journal.View, error) { return rc.src.View(ctx, row.ID) })
	if err != nil {
		return 0, err
	}
	var calls []Call
	add := func(instance string, recs []journal.Record) {
		for _, rec := range recs {
			calls = append(calls, o.call(v.Run, v.Flow, instance, rec, readAt))
		}
	}
	for _, s := range v.Past {
		add(s.Instance, s.Records)
	}
	add(v.Instance, v.Records)
	add("", v.Page)
	for start := 0; start < len(calls); start += callChunk {
		if err := rc.rec.store.PutCalls(ctx, v.Run, calls[start:min(start+callChunk, len(calls))]); err != nil {
			return 0, err
		}
	}
	w := RunWrite{Kind: FromCopy, Wrote: o.clock.Now(), Run: Run{ID: v.Run, Flow: v.Flow, Key: v.Key, Version: v.Pin,
		Instance: v.Instance, Generation: v.Generation, Attempt: v.Attempt, Labels: v.Labels, Source: row.Source, Status: v.Status,
		Created: v.Created, Ended: v.Ended, At: readAt, Copied: readAt, Synced: rc.fingerprint(row),
		OutputCodec: v.OutputCodec, InputCodec: v.StartCodec}}
	w.Output, w.OutputSize = o.body(PayloadInfo{Kind: PayloadOutput, Flow: v.Flow, Codec: v.OutputCodec}, v.Output, o.outputs)
	w.Input, w.InputSize = o.body(PayloadInfo{Kind: PayloadInput, Flow: v.Flow, Codec: v.StartCodec}, v.StartInput, o.inputs)
	if v.Err != nil {
		w.Err = o.errText(v.Flow, "", v.Err.Msg, v.Err.Code)
	}
	if err := rc.rec.store.PutRun(ctx, w); err != nil {
		return 0, err
	}
	return len(calls), nil
}

// Run runs a pass at once and then every interval, on the recorder's clock,
// until ctx ends; then it returns nil. A failed pass or prune goes to the
// recorder's WithOnError and the next pass tries again. One Run at a time: a
// second returns ErrMisuse.
func (rc *Reconciler) Run(ctx context.Context) error {
	if !rc.running.CompareAndSwap(false, true) {
		return fmt.Errorf("%w: recorder: the reconciler is already running", workflow.ErrMisuse)
	}
	defer rc.running.Store(false)
	for {
		if _, err := rc.Once(ctx); err != nil && ctx.Err() == nil {
			rc.rec.opt.fail(OpReconcile, err)
		}
		if rc.retain != nil && ctx.Err() == nil {
			if _, err := rc.rec.store.Prune(ctx, rc.rec.opt.clock.Now(), *rc.retain); err != nil && ctx.Err() == nil {
				rc.rec.opt.fail(OpPrune, err)
			}
		}
		t := rc.rec.opt.clock.NewTimer(rc.every)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C():
		}
	}
}
