package recorder_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/recordertest"
)

func slogString(k, v string) slog.Attr { return slog.String(k, v) }

func TestMemoryStore(t *testing.T) {
	recordertest.StoreSuite(t, func(*testing.T) recorder.Store { return recorder.NewMemoryStore() })
}

func TestNewRefusesNoStore(t *testing.T) {
	if _, err := recorder.New(nil); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("got %v", err)
	}
}

// The observer copies each status change and each saved record; by default
// no output or event line is kept, only its size; WithEvents keeps event lines.
func TestObserverRecordsRun(t *testing.T) {
	r := newRig(t, rigOpts{observe: true}, greet)
	h, err := greet.Start(r.ctx, r.eng, order{ID: "o1", Secret: "pw"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	run := r.run(h.Ref().ID)
	if run.Flow != "greet" || run.Status != workflow.StatusDone || run.Version != 1 || run.Instance == "" || !run.Ended.Equal(t0) || !run.At.Equal(t0) ||
		!run.Created.Equal(t0) {
		t.Fatalf("run %+v", run)
	}
	if run.Synced != "" || run.Input != nil || run.Output != nil {
		t.Fatalf("an observer filled what only a reconcile can: %+v", run)
	}
	price, ok := call(run, "price#0")
	if !ok || price.Kind != journal.KindRun || price.Status != journal.StatusDone || price.Output != nil || price.OutputSize == 0 || price.Instance != run.Instance {
		t.Fatalf("price %+v (found %v)", price, ok)
	}
	note, ok := call(run, "note#0")
	if !ok || note.Kind != journal.KindEvent || note.Output != nil || note.OutputSize == 0 {
		t.Fatalf("an event line kept by default: %+v", note)
	}
	if st := r.rec.Stats(); st.Dropped != 0 || st.Failed != 0 || st.Written == 0 {
		t.Fatalf("stats %+v", st)
	}

	ev := newRig(t, rigOpts{observe: true, rec: []recorder.Option{recorder.WithEvents(1 << 10)}}, greet)
	h, err = greet.Start(ev.ctx, ev.eng, order{ID: "o2"})
	if err != nil {
		t.Fatal(err)
	}
	ev.settle()
	note, _ = call(ev.run(h.Ref().ID), "note#0")
	if !strings.Contains(string(note.Output), "priced") || !strings.Contains(string(note.Output), "tok-1") {
		t.Fatalf("Events did not keep the line: %+v", note)
	}
}

// Kept bodies pass the Redactor first; one over the bound is dropped with
// its size kept.
func TestRedactAndBound(t *testing.T) {
	red, err := recorder.JSONPaths("secret", "attrs.token")
	if err != nil {
		t.Fatal(err)
	}
	r := newRig(t, rigOpts{observe: true, rec: []recorder.Option{recorder.WithOutputs(1 << 10), recorder.WithEvents(1 << 10), recorder.WithRedactor(red)}}, greet)
	h, err := greet.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	run := r.run(h.Ref().ID)
	price, _ := call(run, "price#0")
	if string(price.Output) != `{"secret":"[REDACTED]","total":42}` {
		t.Fatalf("price output %s", price.Output)
	}
	note, _ := call(run, "note#0")
	if strings.Contains(string(note.Output), "tok-1") || !strings.Contains(string(note.Output), recorder.Redacted) {
		t.Fatalf("event line %s", note.Output)
	}

	small := newRig(t, rigOpts{observe: true, rec: []recorder.Option{recorder.WithOutputs(5), recorder.WithEvents(0)}}, greet)
	h, err = greet.Start(small.ctx, small.eng, order{ID: "o2"})
	if err != nil {
		t.Fatal(err)
	}
	small.settle()
	run = small.run(h.Ref().ID)
	price, _ = call(run, "price#0")
	note, _ = call(run, "note#0")
	if price.Output != nil || price.OutputSize <= 5 || note.Output != nil || note.OutputSize == 0 {
		t.Fatalf("bounds: price %+v note %+v", price, note)
	}
}

func TestJSONPathsRefusesEmptySegment(t *testing.T) {
	if _, err := recorder.JSONPaths("a..b"); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("got %v", err)
	}
}

func TestJSONPathsShapes(t *testing.T) {
	red, err := recorder.JSONPaths("users.*.token", "list.1", "deep.a.b")
	if err != nil {
		t.Fatal(err)
	}
	in := []byte(`{"users":[{"token":"x","n":1},{"token":"y"}],"list":[1,2,3],"deep":{"a":{"b":5,"c":6}}}`)
	got := string(red.Redact(recorder.PayloadInfo{}, in))
	want := `{"deep":{"a":{"b":"[REDACTED]","c":6}},"list":[1,"[REDACTED]",3],"users":[{"n":1,"token":"[REDACTED]"},{"token":"[REDACTED]"}]}`
	if got != want {
		t.Fatalf("got %s\nwant %s", got, want)
	}
	plain := []byte(`{"z":1, "a":2}`)
	if got := red.Redact(recorder.PayloadInfo{}, plain); string(got) != string(plain) {
		t.Fatalf("a body with nothing to redact changed: %s", got)
	}
	if got := red.Redact(recorder.PayloadInfo{}, []byte("not json")); string(got) != "not json" {
		t.Fatalf("a body that is not JSON changed: %s", got)
	}
}

// A notice that finds the buffer full is dropped, never blocking the pass;
// the reconciler then copies the run in full from the engine.
func TestObserverNeverBlocksAndReconcileFills(t *testing.T) {
	r := newRig(t, rigOpts{observe: true, noRun: true, rec: []recorder.Option{recorder.WithBuffer(1)}}, greet)
	h, err := greet.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil { // the pass ended although nothing reads the buffer
		t.Fatal(err)
	}
	st := r.rec.Stats()
	if st.Dropped == 0 || r.errs.count(recorder.OpDrop) != 0 {
		t.Fatalf("stats %+v, drop errors told on the engine's goroutine: %d", st, r.errs.count(recorder.OpDrop))
	}
	if _, err := r.store.Run(r.ctx, h.Ref().ID); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("the run is in the history before any write: %v", err)
	}
	// the writer tells WithOnError of the burst, once
	wctx, wstop := context.WithCancel(r.ctx)
	wdone := make(chan struct{})
	go func() { _ = r.rec.Run(wctx); close(wdone) }()
	if err := r.rec.Flush(r.ctx); err != nil {
		t.Fatal(err)
	}
	if n := r.errs.count(recorder.OpDrop); n != 1 {
		t.Fatalf("drop errors %d, want one for the burst", n)
	}
	wstop()
	<-wdone

	rc := r.reconciler()
	rep := r.once(rc)
	if rep.Runs != 1 || rep.Copied != 1 || rep.Calls < 2 || !rep.Wrapped {
		t.Fatalf("report %+v", rep)
	}
	run := r.run(h.Ref().ID)
	row, err := r.eng.Get(r.ctx, h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != workflow.StatusDone || run.Synced != recorder.Fingerprint(row) || !run.Created.Equal(row.Created) {
		t.Fatalf("run %+v", run)
	}
	if _, ok := call(run, "price#0"); !ok {
		t.Fatalf("calls %+v", run.Calls)
	}
	if _, ok := call(run, "note#0"); !ok {
		t.Fatalf("calls %+v", run.Calls)
	}
	// nothing changed: the next pass copies nothing
	if rep := r.once(rc); rep.Copied != 0 || rep.Updated != 0 || rep.Runs != 1 {
		t.Fatalf("second pass %+v", rep)
	}
}

// A process that only starts runs observes only the created notice: the
// reconciler takes the engine's status over the created row, and copies the
// run once an operator cancelled it.
func TestReconcileStartOnlyAndCancel(t *testing.T) {
	r := newRig(t, rigOpts{observe: true, noWorker: true}, greet)
	h, err := greet.Start(r.ctx, r.eng, order{ID: "o1"}, workflow.Labels(map[string]string{"tenant": "t1"}))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.rec.Flush(r.ctx); err != nil {
		t.Fatal(err)
	}
	if run, err := r.store.Run(r.ctx, h.Ref().ID); err != nil || run.Status != journal.RunCreated || run.Flow != "greet" {
		t.Fatalf("the created notice: %+v (%v)", run, err)
	}
	rc := r.reconciler()
	if rep := r.once(rc); rep.Updated != 1 || rep.Copied != 0 {
		t.Fatalf("report %+v", rep)
	}
	run := r.run(h.Ref().ID)
	if run.Status != workflow.StatusQueued || run.Flow != "greet" || run.Labels["tenant"] != "t1" || run.Created.IsZero() || run.Synced != "" {
		t.Fatalf("queued run %+v", run)
	}
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	if rep := r.once(rc); rep.Copied != 1 {
		t.Fatalf("report after cancel %+v", rep)
	}
	if run := r.run(h.Ref().ID); run.Status != workflow.StatusCancelled || run.Synced == "" {
		t.Fatalf("cancelled run %+v", run)
	}
}

// A failed run keeps its error with the journal's code, redacted; a reset
// after the fix keeps both attempts of the call apart.
func TestReconcileFailedAndReset(t *testing.T) {
	broken.Store(true)
	t.Cleanup(func() { broken.Store(false) })
	mask := recorder.RedactFunc(func(info recorder.PayloadInfo, b []byte) []byte {
		if info.Kind != recorder.PayloadError {
			return b
		}
		return []byte(strings.ReplaceAll(string(b), "4242", "****"))
	})
	r := newRig(t, rigOpts{observe: true, rec: []recorder.Option{recorder.WithRedactor(mask)}}, flaky)
	h, err := flaky.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	run := r.run(h.Ref().ID)
	if run.Status != workflow.StatusFailed || run.Err == nil || strings.Contains(run.Err.Msg, "4242") || !strings.Contains(run.Err.Msg, "****") ||
		!strings.Contains(run.Err.Code, "permanent") {
		t.Fatalf("observed failure %+v err %+v", run, run.Err)
	}
	charge, _ := call(run, "charge#0")
	if charge.Status != journal.StatusFailed || charge.Err == nil || strings.Contains(charge.Err.Msg, "4242") || charge.Err.Code == "" {
		t.Fatalf("charge %+v err %+v", charge, charge.Err)
	}
	rc := r.reconciler()
	r.once(rc)
	if run := r.run(h.Ref().ID); run.Err == nil || !strings.Contains(run.Err.Code, "permanent") || strings.Contains(run.Err.Msg, "4242") {
		t.Fatalf("reconciled failure %+v", run.Err)
	}

	broken.Store(false)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "charge#0"}); err != nil {
		t.Fatal(err)
	}
	r.settle()
	r.once(rc)
	run = r.run(h.Ref().ID)
	if run.Status != workflow.StatusDone || run.Err != nil || run.Attempt != 2 {
		t.Fatalf("after reset %+v", run)
	}
	var attempts []string
	for _, c := range run.Calls {
		if c.Key == "charge#0" {
			attempts = append(attempts, string(c.Status))
		}
	}
	if strings.Join(attempts, ",") != "failed,done" {
		t.Fatalf("charge attempts %v in %+v", attempts, run.Calls)
	}

	// a history that saw no notice at all gets both attempts from the journal
	fresh := recorder.NewMemoryStore()
	rec, err := recorder.New(fresh, recorder.WithClock(r.c))
	if err != nil {
		t.Fatal(err)
	}
	src, err := recorder.FromEngine(r.eng)
	if err != nil {
		t.Fatal(err)
	}
	frc, err := rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := frc.Once(r.ctx); err != nil {
		t.Fatal(err)
	}
	copied, err := fresh.Run(r.ctx, h.Ref().ID)
	if err != nil {
		t.Fatal(err)
	}
	attempts = nil
	for _, c := range copied.Calls {
		if c.Key == "charge#0" {
			attempts = append(attempts, fmt.Sprintf("%d:%s", c.Attempt, c.Status))
		}
	}
	if strings.Join(attempts, ",") != "1:failed,2:done" {
		t.Fatalf("copied attempts %v in %+v", attempts, copied.Calls)
	}
}

// Inputs are closed by default and kept only when asked, by the reconciler.
func TestInputsOptIn(t *testing.T) {
	for _, keep := range []bool{false, true} {
		var opts []recorder.Option
		if keep {
			opts = append(opts, recorder.WithInputs(1<<10), recorder.WithOutputs(1<<10))
		}
		r := newRig(t, rigOpts{observe: true, rec: opts}, greet)
		h, err := greet.Start(r.ctx, r.eng, order{ID: "o1", Secret: "pw"})
		if err != nil {
			t.Fatal(err)
		}
		r.settle()
		r.once(r.reconciler())
		run := r.run(h.Ref().ID)
		if run.InputSize == 0 || run.OutputSize == 0 {
			t.Fatalf("sizes %+v", run)
		}
		if keep != (run.Input != nil) || keep != (run.Output != nil) {
			t.Fatalf("keep %v: input %q output %q", keep, run.Input, run.Output)
		}
		if keep && (!strings.Contains(string(run.Input), `"pw"`) || !strings.Contains(string(run.Output), "42")) {
			t.Fatalf("input %s output %s", run.Input, run.Output)
		}
	}
}

// A pass reads a bounded number of pages and the next goes on from there.
func TestReconcilePaging(t *testing.T) {
	r := newRig(t, rigOpts{noWorker: true}, greet)
	for range 7 {
		if _, err := greet.Start(r.ctx, r.eng, order{ID: "o"}); err != nil {
			t.Fatal(err)
		}
	}
	rc := r.reconciler(recorder.WithPageSize(2), recorder.WithPages(2))
	if rep := r.once(rc); rep.Runs != 4 || rep.Updated != 4 || rep.Wrapped {
		t.Fatalf("first %+v", rep)
	}
	if rep := r.once(rc); rep.Runs != 3 || rep.Updated != 3 || !rep.Wrapped {
		t.Fatalf("second %+v", rep)
	}
	if rep := r.once(rc); rep.Runs != 4 || rep.Updated != 0 || rep.Wrapped {
		t.Fatalf("third %+v", rep)
	}
	p, err := r.store.Runs(r.ctx, recorder.Query{Flow: "greet", Statuses: []workflow.RunStatus{workflow.StatusQueued}})
	if err != nil || len(p.Runs) != 7 {
		t.Fatalf("history %d runs, %v", len(p.Runs), err)
	}
}

// A run the observer saw stop but whose copy was never checked is copied
// once, and a store write that fails is reported and tried again.
func TestReconcileRetriesFailedWrite(t *testing.T) {
	r := newRig(t, rigOpts{observe: true}, greet)
	h, err := greet.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	src, err := recorder.FromEngine(r.eng)
	if err != nil {
		t.Fatal(err)
	}
	failing := &failingStore{Store: r.store, fail: true}
	rec, err := recorder.New(failing, recorder.WithClock(r.c))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := rc.Once(r.ctx)
	if err == nil || rep.Failed != 1 || rep.Copied != 0 {
		t.Fatalf("report %+v err %v", rep, err)
	}
	if run := r.run(h.Ref().ID); run.Synced != "" {
		t.Fatalf("marked synced although the copy failed: %+v", run)
	}
	failing.fail = false
	if rep, err := rc.Once(r.ctx); err != nil || rep.Copied != 1 {
		t.Fatalf("retry %+v %v", rep, err)
	}
}

type failingStore struct {
	recorder.Store
	fail bool
}

func (s *failingStore) PutCalls(ctx context.Context, run workflow.RunID, calls []recorder.Call) error {
	if s.fail {
		return errors.New("store down")
	}
	return s.Store.PutCalls(ctx, run, calls)
}

// The reconciler needs the query and view abilities.
func TestFromEngineRefuses(t *testing.T) {
	r := newRig(t, rigOpts{noWorker: true})
	bare := engineOnly{r.be}
	if _, err := recorder.FromEngine(engineNew(bare)); !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("got %v", err)
	}
	// a backend that has the methods but declares the ability off is refused too
	if _, err := recorder.FromEngine(engineNew(noQuery{r.be})); !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("got %v", err)
	}
	if _, err := recorder.FromEngine(nil); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("got %v", err)
	}
	if _, err := r.rec.Reconciler(nil); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("got %v", err)
	}
}

// Run passes on the recorder's clock and prunes with its retention: a run
// past the retention leaves the history (after the archive took it).
func TestReconcilerRunAndRetain(t *testing.T) {
	r := newRig(t, rigOpts{observe: true, noWorker: true}, greet)
	stopWorker := r.worker(greet)
	h, err := greet.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	stopWorker() // the run is done; a stopped worker holds no timer that could move the count below
	archived := make(chan []recorder.Run, 1)
	rc := r.reconciler(recorder.WithEvery(time.Minute), recorder.WithRetention(recorder.Retention{
		Rule: recorder.Rule{Calls: 10 * time.Minute, Runs: time.Hour},
		Archive: func(_ context.Context, runs []recorder.Run) error {
			archived <- runs
			return nil
		},
	}))
	base := r.c.Pending() // the timers held before the reconciler runs
	ctx, stop := context.WithCancel(r.ctx)
	done := make(chan error, 1)
	go func() { done <- rc.Run(ctx) }()
	if err := r.c.BlockUntil(r.ctx, base+1); err != nil {
		t.Fatal(err)
	}
	if run := r.run(h.Ref().ID); run.Synced == "" || run.Trimmed {
		t.Fatalf("after the first pass %+v", run)
	}
	if err := rc.Run(ctx); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("a second Run: %v", err)
	}
	advance := func(d time.Duration) {
		t.Helper()
		r.c.Advance(d)
		if err := r.c.BlockUntil(r.ctx, base+1); err != nil { // the next pass ran and waits again
			t.Fatal(err)
		}
	}
	for range 11 {
		advance(time.Minute)
	}
	if run := r.run(h.Ref().ID); !run.Trimmed || len(run.Calls) != 0 {
		t.Fatalf("calls kept past their age: %+v", run)
	}
	for range 50 {
		advance(time.Minute)
	}
	select {
	case runs := <-archived:
		if len(runs) != 1 || runs[0].ID != h.Ref().ID {
			t.Fatalf("archived %+v", runs)
		}
	default:
		t.Fatal("nothing archived")
	}
	if _, err := r.store.Run(r.ctx, h.Ref().ID); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("run kept past its age: %v", err)
	}
	// the engine still keeps the run: the next pass does not copy it back
	advance(time.Minute)
	if _, err := r.store.Run(r.ctx, h.Ref().ID); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("a pruned run was copied back: %v", err)
	}
	// a late notice after the prune makes a row; the run is past the age,
	// so the pass does not copy it in
	if err := r.store.PutRun(r.ctx, recorder.RunWrite{Run: recorder.Run{ID: h.Ref().ID, Status: workflow.StatusDone, At: r.c.Now()}}); err != nil {
		t.Fatal(err)
	}
	advance(time.Minute)
	if run := r.run(h.Ref().ID); run.Synced != "" || len(run.Calls) != 0 {
		t.Fatalf("a pruned run was copied into a late notice's row: %+v", run)
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A run the history saw done by a notice, then reset by an operator, waits
// and then fails in its next attempt: the notices order done over a live or
// failed run and write no attempt, so only the copies bring the history to
// the engine, each once.
func TestReconcileResetAfterDoneNotice(t *testing.T) {
	broken.Store(false)
	t.Cleanup(func() { broken.Store(false) })
	r := newRig(t, rigOpts{observe: true, noWorker: true})
	stop := r.worker(flaky)
	h, err := flaky.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	stop()
	if run := r.run(h.Ref().ID); run.Status != workflow.StatusDone || run.Attempt != 0 {
		t.Fatalf("the done notice %+v", run)
	}
	broken.Store(true)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "charge#0"}); err != nil {
		t.Fatal(err)
	}
	r.c.Advance(time.Second)
	rc := r.reconciler()
	if rep := r.once(rc); rep.Updated != 1 {
		t.Fatalf("the reset was not taken %+v", rep)
	}
	row, err := r.eng.Get(r.ctx, h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if run := r.run(h.Ref().ID); run.Status != row.Status || run.Status.Stopped() || run.Attempt != 2 || run.Output != nil {
		t.Fatalf("the history shows %+v, the engine %s", run, row.Status)
	}
	r.worker(flaky)
	r.settle()
	r.c.Advance(time.Second)
	if rep := r.once(rc); rep.Copied != 1 {
		t.Fatalf("the failure was not copied %+v", rep)
	}
	run := r.run(h.Ref().ID)
	if run.Status != workflow.StatusFailed || run.Attempt != 2 || run.Err == nil || run.Synced == "" || run.Output != nil {
		t.Fatalf("after the copy %+v", run)
	}
	// the copy landed: the next passes leave it
	for range 3 {
		if rep := r.once(rc); rep.Copied != 0 || rep.Updated != 0 {
			t.Fatalf("a later pass copied again %+v", rep)
		}
	}
}

// Resume keeps a failed run's generation and attempt: the copy of the run
// waiting to run again lands over the copy of its failure.
func TestReconcileResumeOfFailed(t *testing.T) {
	broken.Store(true)
	t.Cleanup(func() { broken.Store(false) })
	r := newRig(t, rigOpts{observe: true, noWorker: true})
	stop := r.worker(flaky)
	h, err := flaky.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	stop()
	rc := r.reconciler()
	r.once(rc)
	if run := r.run(h.Ref().ID); run.Status != workflow.StatusFailed || run.Err == nil || run.Synced == "" {
		t.Fatalf("the failure copied %+v", run)
	}
	// no worker runs: the resumed run waits, and no notice says so
	broken.Store(false)
	if err := r.eng.Resume(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.c.Advance(time.Second)
	if rep := r.once(rc); rep.Updated != 1 {
		t.Fatalf("the resume was not taken %+v", rep)
	}
	row, err := r.eng.Get(r.ctx, h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if run := r.run(h.Ref().ID); run.Status != row.Status || run.Status.Stopped() || run.Err != nil || !run.Ended.IsZero() {
		t.Fatalf("the history shows %+v, the engine %s", run, row.Status)
	}
}

// RunInline takes the same observer.
func TestInline(t *testing.T) {
	store := recorder.NewMemoryStore()
	rec, err := recorder.New(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- rec.Run(ctx) }()
	var runID workflow.RunID
	obs := rec.Observer()
	if _, err := workflow.RunInline(ctx, greet, order{ID: "o1"}, workflow.Observe(func(o workflow.Observed) {
		runID = o.Run
		obs(o)
	})); err != nil {
		t.Fatal(err)
	}
	if err := rec.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	run, err := store.Run(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != workflow.StatusDone || len(run.Calls) != 2 {
		t.Fatalf("inline run %+v", run)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// With a retention, a run the history holds live that ended with no notice
// written (the cancel's notice is lost: the recorder's writer does not run
// here) is copied once it is past the age, so the prune drops it, and it is
// not copied back.
func TestRetainCopiesRunEndedWithoutNotice(t *testing.T) {
	r := newRig(t, rigOpts{observe: true, noWorker: true, noRun: true})
	h, err := greet.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	ret := recorder.Retention{Rule: recorder.Rule{Runs: 24 * time.Hour}}
	rc := r.reconciler(recorder.WithRetention(ret))
	if rep := r.once(rc); rep.Updated != 1 {
		t.Fatalf("first pass %+v", rep)
	}
	if run := r.run(h.Ref().ID); run.Status != workflow.StatusQueued {
		t.Fatalf("the history %+v", run)
	}
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.c.Advance(25 * time.Hour)
	if rep := r.once(rc); rep.Copied != 1 || rep.Expired != 0 {
		t.Fatalf("the pass after the age %+v", rep)
	}
	if res, err := r.store.Prune(r.ctx, r.c.Now(), ret); err != nil || res.Deleted != 1 {
		t.Fatalf("prune %+v %v", res, err)
	}
	for range 2 {
		if rep := r.once(rc); rep.Expired != 1 || rep.Copied != 0 {
			t.Fatalf("a later pass %+v", rep)
		}
	}
	if _, err := r.store.Run(r.ctx, h.Ref().ID); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("the run is still held: %v", err)
	}
}

// keepOut is a store that keeps every copy out, as a newer copy would.
type keepOut struct{ *recorder.MemoryStore }

func (k keepOut) PutRun(ctx context.Context, w recorder.RunWrite) error {
	if w.Kind == recorder.FromCopy {
		return nil
	}
	return k.MemoryStore.PutRun(ctx, w)
}

// A copy or update the store kept out is counted as lost, not as landed.
func TestReconcileCountsOnlyLanded(t *testing.T) {
	r := newRig(t, rigOpts{observe: true}, greet)
	done, err := greet.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	if _, err := flaky.Start(r.ctx, r.eng, order{ID: "o2"}); err != nil { // no worker runs flaky: it stays queued
		t.Fatal(err)
	}
	rec, err := recorder.New(keepOut{recorder.NewMemoryStore()}, recorder.WithClock(r.c))
	if err != nil {
		t.Fatal(err)
	}
	src, err := recorder.FromEngine(r.eng)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := rc.Once(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Copied != 0 || rep.Updated != 0 || rep.Lost != 2 {
		t.Fatalf("report %+v (done run %s)", rep, done.Ref().ID)
	}
}

// headsOnce is a store that reads the heads of a pass and then no more.
type headsOnce struct {
	*recorder.MemoryStore
	reads int
}

func (h *headsOnce) Heads(ctx context.Context, ids []workflow.RunID) (map[workflow.RunID]recorder.Head, error) {
	if h.reads++; h.reads > 1 {
		return nil, errors.New("store down")
	}
	return h.MemoryStore.Heads(ctx, ids)
}

// A copy and an update that were written, and could not be looked at after,
// count as failed and as nothing else; the calls that were written count.
func TestReconcileCountsWhatItCannotCheck(t *testing.T) {
	r := newRig(t, rigOpts{observe: true}, greet)
	done, err := greet.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	live, err := flaky.Start(r.ctx, r.eng, order{ID: "o2"}) // no worker runs flaky: it stays queued
	if err != nil {
		t.Fatal(err)
	}
	rec, err := recorder.New(&headsOnce{MemoryStore: recorder.NewMemoryStore()}, recorder.WithClock(r.c))
	if err != nil {
		t.Fatal(err)
	}
	src, err := recorder.FromEngine(r.eng)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := rc.Once(r.ctx)
	if err == nil || rep.Calls == 0 {
		t.Fatalf("report %+v err %v", rep, err)
	}
	if want := (recorder.Report{Runs: 2, Failed: 2, Calls: rep.Calls, Wrapped: true}); rep != want {
		t.Fatalf("report %+v, want %+v", rep, want)
	}
	for _, text := range []string{
		"recorder: copy " + string(done.Ref().ID) + ": recorder: heads: store down",
		"recorder: update " + string(live.Ref().ID) + ": recorder: heads: store down",
	} {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("the error is %q, want in it %q", err, text)
		}
	}
}

// A copy from a replica whose clock runs an hour ahead does not freeze the
// row: this process's notices and copies still land.
func TestFastClockCopyDoesNotFreeze(t *testing.T) {
	r := newRig(t, rigOpts{observe: true, noWorker: true})
	h, err := greet.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	ahead := r.c.Now().Add(time.Hour)
	fast := recorder.RunWrite{Kind: recorder.FromCopy, Wrote: ahead, Run: recorder.Run{ID: h.Ref().ID, Status: workflow.StatusWaiting, At: ahead, Copied: ahead}}
	if err := r.store.PutRun(r.ctx, fast); err != nil {
		t.Fatal(err)
	}
	rc := r.reconciler()
	if rep := r.once(rc); rep.Updated != 1 || rep.Lost != 0 {
		t.Fatalf("the status copy %+v", rep)
	}
	if run := r.run(h.Ref().ID); run.Status != workflow.StatusQueued {
		t.Fatalf("the history %+v", run)
	}
	if err := r.store.PutRun(r.ctx, fast); err != nil {
		t.Fatal(err)
	}
	r.worker(greet)
	r.settle()
	if run := r.run(h.Ref().ID); run.Status != workflow.StatusDone {
		t.Fatalf("the done notice did not land: %+v", run)
	}
	if err := r.store.PutRun(r.ctx, fast); err != nil {
		t.Fatal(err)
	}
	if rep := r.once(rc); rep.Copied != 1 || rep.Lost != 0 {
		t.Fatalf("the full copy %+v", rep)
	}
	if run := r.run(h.Ref().ID); run.Status != workflow.StatusDone || run.Synced == "" {
		t.Fatalf("the history %+v", run)
	}
}

// A notice that ends a pass without settling it carries no status and no
// record: the recorder writes nothing for it.
func TestPassEndWithoutStatusWritesNothing(t *testing.T) {
	r := newRig(t, rigOpts{noWorker: true})
	obs := r.rec.Observer()
	for _, left := range []journal.PassLeft{journal.PassGaveBack, journal.PassStopped, journal.PassLeaseLost, journal.PassSettleFailed} {
		obs(workflow.Observed{Run: "r_left", Flow: "greet", Instance: "i1", Generation: 1, Attempt: 1, Left: left})
	}
	if err := r.rec.Flush(r.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := r.store.Run(r.ctx, "r_left"); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("a pass end without a status was written: %v", err)
	}
	if st := r.rec.Stats(); st.Written != 0 || st.Dropped != 0 {
		t.Fatalf("stats %+v", st)
	}
	obs(workflow.Observed{Run: "r_left", Flow: "greet", Instance: "i1", Generation: 1, Attempt: 1, Status: journal.RunFailed,
		Left: journal.PassSettled})
	if err := r.rec.Flush(r.ctx); err != nil {
		t.Fatal(err)
	}
	if run := r.run("r_left"); run.Status != journal.RunFailed {
		t.Fatalf("a settled pass end %+v", run)
	}
}

// A notice writes the generation and attempt as unknown (0), though it
// carries them: only a copy sets them.
func TestNoticeWritesNoGenerationOrAttempt(t *testing.T) {
	r := newRig(t, rigOpts{noWorker: true})
	r.rec.Observer()(workflow.Observed{Run: "r_gen", Flow: "greet", Instance: "i2", Generation: 2, Attempt: 3, Status: journal.RunRunning})
	if err := r.rec.Flush(r.ctx); err != nil {
		t.Fatal(err)
	}
	if run := r.run("r_gen"); run.Status != journal.RunRunning || run.Generation != 0 || run.Attempt != 0 {
		t.Fatalf("row %+v", run)
	}
}

// rowSource is an engine with one run, as its row says.
type rowSource struct{ row backend.RunRow }

func (s *rowSource) Query(context.Context, backend.RunQuery) (backend.RunPage, error) {
	return backend.RunPage{Runs: []backend.RunRow{s.row}}, nil
}

func (s *rowSource) View(context.Context, workflow.RunID) (journal.View, error) {
	return journal.View{}, workflow.ErrNotFound
}

// A live run that moved on with the same status and no notice, to a new
// instance, generation, attempt or version, is taken from the engine's row
// by the next pass, once; more saved records alone write nothing.
func TestReconcileLiveRunMovedOn(t *testing.T) {
	r := newRig(t, rigOpts{noWorker: true})
	r.rec.Observer()(workflow.Observed{Run: "r_live", Flow: "greet", Version: 1, Instance: "i1", Generation: 1, Attempt: 1, Status: journal.RunRunning})
	if err := r.rec.Flush(r.ctx); err != nil {
		t.Fatal(err)
	}
	src := &rowSource{row: backend.RunRow{ID: "r_live", Flow: "greet", Pin: 1, Instance: "i1", Generation: 1, Attempt: 1, Status: journal.RunRunning, Created: t0}}
	rc, err := r.rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		name    string
		move    func(*backend.RunRow)
		updated int
	}{
		{"the numbers a notice left unknown", func(*backend.RunRow) {}, 1},
		{"generation", func(row *backend.RunRow) { row.Generation = 2 }, 1},
		{"instance", func(row *backend.RunRow) { row.Instance = "i2" }, 1},
		{"attempt", func(row *backend.RunRow) { row.Attempt = 2 }, 1},
		{"version", func(row *backend.RunRow) { row.Pin = 2 }, 1},
		{"records", func(row *backend.RunRow) { row.Records = 9 }, 0},
	} {
		step.move(&src.row)
		for pass, want := range []int{step.updated, 0} {
			r.c.Advance(time.Second)
			if rep := r.once(rc); rep.Updated != want || rep.Lost != 0 {
				t.Fatalf("%s, pass %d: %+v", step.name, pass+1, rep)
			}
		}
		run := r.run("r_live")
		if run.Generation != src.row.Generation || run.Instance != src.row.Instance || run.Attempt != src.row.Attempt || run.Version != src.row.Pin {
			t.Fatalf("%s: the history %+v, the engine %+v", step.name, run, src.row)
		}
	}
}

// A late notice of an instance the engine has left does not stay: the next
// pass brings the engine's instance and numbers back.
func TestStaleInstanceNoticeCorrected(t *testing.T) {
	r := newRig(t, rigOpts{noWorker: true})
	src := &rowSource{row: backend.RunRow{ID: "r_late", Flow: "greet", Pin: 1, Instance: "i2", Generation: 2, Attempt: 1, Status: journal.RunRunning, Created: t0}}
	rc, err := r.rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	r.once(rc)
	r.c.Advance(time.Second)
	r.rec.Observer()(workflow.Observed{Run: "r_late", Flow: "greet", Version: 1, Instance: "i1", Generation: 1, Attempt: 1, Status: journal.RunRunning})
	if err := r.rec.Flush(r.ctx); err != nil {
		t.Fatal(err)
	}
	if run := r.run("r_late"); run.Instance != "i1" || run.Generation != 0 {
		t.Fatalf("the late notice did not land: %+v", run)
	}
	r.c.Advance(time.Second)
	r.once(rc)
	if run := r.run("r_late"); run.Instance != "i2" || run.Generation != 2 || run.Attempt != 1 {
		t.Fatalf("the history kept an instance the engine has left: %+v", run)
	}
}

// A failed run an operator moved to another version is copied again.
func TestFingerprintNamesVersion(t *testing.T) {
	row := backend.RunRow{ID: "r", Pin: 1, Status: workflow.StatusFailed}
	moved := row
	moved.Pin = 2
	if recorder.Fingerprint(row) == recorder.Fingerprint(moved) {
		t.Fatal("a moved run has the fingerprint it had before")
	}
}

// At shutdown every buffered notice is written, whichever branch of the loop
// takes it.
func TestShutdownWritesBuffered(t *testing.T) {
	for range 50 { // the loop picks at random between the ended ctx and the buffer
		rec, err := recorder.New(&ctxStore{MemoryStore: recorder.NewMemoryStore()})
		if err != nil {
			t.Fatal(err)
		}
		notices(rec, "a", "b", "c", "d")
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := rec.Run(ctx); err != nil {
			t.Fatal(err)
		}
		if st := rec.Stats(); st.Written != 4 || st.Failed != 0 {
			t.Fatalf("stats %+v", st)
		}
	}
}

// A write under way when ctx ends is finished, not lost.
func TestShutdownFinishesWriteUnderWay(t *testing.T) {
	s := &ctxStore{MemoryStore: recorder.NewMemoryStore(), entered: make(chan struct{}), release: make(chan struct{})}
	rec, err := recorder.New(s)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- rec.Run(ctx) }()
	notices(rec, "a")
	<-s.entered
	cancel()
	s.release <- struct{}{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := rec.Stats(); st.Written != 1 || st.Failed != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// Redaction leaves every other number as it was written.
func TestJSONPathsKeepsNumbers(t *testing.T) {
	red, err := recorder.JSONPaths("secret")
	if err != nil {
		t.Fatal(err)
	}
	got := string(red.Redact(recorder.PayloadInfo{}, []byte(`{"big":9007199254740993,"dec":1.10,"exp":1e400,"secret":"x"}`)))
	if want := `{"big":9007199254740993,"dec":1.10,"exp":1e400,"secret":"[REDACTED]"}`; got != want {
		t.Fatalf("got %s\nwant %s", got, want)
	}
}

// TestANilOptionIsPassedOver: an app may give the nil it has for an option it does not use.
func TestANilOptionIsPassedOver(t *testing.T) {
	rec, err := recorder.New(recorder.NewMemoryStore(), nil, recorder.WithEvents(100))
	if err != nil {
		t.Fatal(err)
	}
	src, err := recorder.FromEngine(newRig(t, rigOpts{}).eng)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconciler(src, nil, recorder.WithPages(1)); err != nil {
		t.Fatal(err)
	}
}

// Of two flows with a bad retention the same one is named each time.
func TestABadRetentionNamesTheSameFlow(t *testing.T) {
	bad := recorder.Rule{Runs: -1}
	for range 50 {
		_, err := recorder.Retention{PerFlow: map[string]recorder.Rule{"b": bad, "a": bad}}.BatchSize()
		if err == nil || !strings.Contains(err.Error(), "of a has a negative age") {
			t.Fatalf("%v, want it to name flow a", err)
		}
	}
}
