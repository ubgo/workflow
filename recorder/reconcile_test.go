package recorder_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
)

// bug is the error the body of buggy returns; "": none.
var bug atomic.Value

var buggy = workflow.Define("buggy", func(ctx workflow.Ctx, in order) (receipt, error) {
	r, err := workflow.Run(ctx, "work", func(context.Context) (receipt, error) { return receipt{Total: 1}, nil })
	if msg, _ := bug.Load().(string); err == nil && msg != "" {
		return receipt{}, workflow.Permanent(errors.New(msg))
	}
	return r, err
})

// A failed run resumed that failed again with another error is copied again:
// nothing but the error differs on the engine's row.
func TestResumedFailureCopiesNewError(t *testing.T) {
	bug.Store("first bug")
	r := newRig(t, rigOpts{}, buggy) // no observer: only the copies tell
	h, err := buggy.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	rc := r.reconciler()
	r.once(rc)
	if run := r.run(h.Ref().ID); run.Err == nil || !strings.Contains(run.Err.Msg, "first bug") {
		t.Fatalf("first copy %+v", run.Err)
	}
	bug.Store("second bug")
	if err := r.eng.Resume(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.settle()
	r.c.Advance(time.Second)
	if rep := r.once(rc); rep.Copied != 1 {
		t.Fatalf("the new failure was not copied: %+v", rep)
	}
	if run := r.run(h.Ref().ID); run.Err == nil || !strings.Contains(run.Err.Msg, "second bug") {
		t.Fatalf("the history kept the old error %+v", run.Err)
	}
	if rep := r.once(rc); rep.Copied != 0 {
		t.Fatalf("copied again with nothing changed: %+v", rep)
	}
}

// Every part of a row that says it changed is in the fingerprint; the error
// only as a hash.
func TestFingerprintParts(t *testing.T) {
	base := func() backend.RunRow {
		return backend.RunRow{ID: "r", Pin: 1, Instance: "i1", Generation: 1, Attempt: 1, Records: 3, Status: workflow.StatusFailed,
			Err: &journal.SavedError{Msg: "card 4242 declined", Code: "permanent"}}
	}
	fp := recorder.Fingerprint(base())
	if fp != recorder.Fingerprint(base()) {
		t.Fatal("one row, two fingerprints")
	}
	if strings.Contains(fp, "4242") || len(fp) > 200 {
		t.Fatalf("fingerprint %q", fp)
	}
	for name, change := range map[string]func(*backend.RunRow){
		"status":     func(r *backend.RunRow) { r.Status = workflow.StatusChanged },
		"version":    func(r *backend.RunRow) { r.Pin++ },
		"instance":   func(r *backend.RunRow) { r.Instance = "i2" },
		"generation": func(r *backend.RunRow) { r.Generation++ },
		"attempt":    func(r *backend.RunRow) { r.Attempt++ },
		"records":    func(r *backend.RunRow) { r.Records++ },
		"ended":      func(r *backend.RunRow) { r.Ended = t0 },
		"message":    func(r *backend.RunRow) { r.Err.Msg = "card 4243 declined" },
		"code":       func(r *backend.RunRow) { r.Err.Code = "timeout" },
		"no error":   func(r *backend.RunRow) { r.Err = nil },
	} {
		row := base()
		change(&row)
		if recorder.Fingerprint(row) == fp {
			t.Errorf("a row with another %s has the same fingerprint", name)
		}
	}
}

// The error in a kept sync mark is hashed after redaction, so the mark cannot
// be used to test guesses of what was redacted.
func TestSyncedHashesRedactedError(t *testing.T) {
	row := backend.RunRow{ID: "r1", Flow: "f", Status: workflow.StatusFailed, Err: &journal.SavedError{Msg: "card 4242 declined"}}
	mask := recorder.RedactFunc(func(_ recorder.PayloadInfo, b []byte) []byte {
		return []byte(strings.ReplaceAll(string(b), "4242", "****"))
	})
	r := newRig(t, rigOpts{noWorker: true, rec: []recorder.Option{recorder.Redact(mask)}})
	pass(t, r.rec, &viewSource{row: row, view: journal.View{Run: "r1", Flow: "f", Status: row.Status, Err: row.Err}})
	got := r.run("r1").Synced
	shown := row
	shown.Err = &journal.SavedError{Msg: "card **** declined"}
	if got == recorder.Fingerprint(row) || got != recorder.Fingerprint(shown) {
		t.Fatalf("sync mark %q", got)
	}
}

// The engine keeps no end time for a failed run: the copy keeps the notice's,
// a copy of the next failure does not.
func TestCopyKeepsNoticeEnded(t *testing.T) {
	bug.Store("first bug")
	r := newRig(t, rigOpts{observe: true, noWorker: true})
	stop := r.worker(buggy)
	h, err := buggy.Start(r.ctx, r.eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	stop()
	if row, err := r.eng.Get(r.ctx, h.Ref()); err != nil || !row.Ended.IsZero() {
		t.Fatalf("the engine's row %+v %v", row, err)
	}
	r.c.Advance(time.Minute)
	rc := r.reconciler()
	if rep := r.once(rc); rep.Copied != 1 {
		t.Fatalf("report %+v", rep)
	}
	if run := r.run(h.Ref().ID); run.Synced == "" || !run.Ended.Equal(t0) {
		t.Fatalf("the copy erased when it failed: %+v", run)
	}
	// another failure whose notice was lost: its time is not known
	src := &viewSource{}
	if src.row, err = r.eng.Get(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	src.row.Err = &journal.SavedError{Msg: "second bug", Code: "permanent"}
	src.view = journal.View{Run: src.row.ID, Flow: src.row.Flow, Status: src.row.Status, Instance: src.row.Instance, Generation: src.row.Generation,
		Attempt: src.row.Attempt, Err: src.row.Err}
	r.c.Advance(time.Minute)
	pass(t, r.rec, src)
	if run := r.run(h.Ref().ID); !run.Ended.IsZero() {
		t.Fatalf("the second failure has the first one's time: %+v", run)
	}
}

var goAhead = workflow.NewSignal[order]("go-ahead")

var renewing = workflow.Define("renewing", func(ctx workflow.Ctx, n int) (int, error) {
	if n == 1 {
		if _, err := workflow.Run(ctx, "work", func(context.Context) (int, error) { return 1, nil }); err != nil {
			return 0, err
		}
		if msg, _ := bug.Load().(string); msg != "" {
			return 0, workflow.Permanent(errors.New(msg))
		}
		return 0, workflow.Ref[int, int]("renewing").ContinueAsNew(ctx, 2)
	}
	_, err := workflow.Wait(ctx, "ok", goAhead)
	return n, err
}, workflow.Accepts(goAhead))

// A kept signal copied while the run stood failed is one row after
// ContinueAsNew moved it to the next generation.
func TestKeptSignalMovedAlongIsOneRow(t *testing.T) {
	bug.Store("not yet")
	r := newRig(t, rigOpts{observe: true}, renewing)
	h, err := renewing.Start(r.ctx, r.eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), goAhead, order{ID: "s1"}); err != nil {
		t.Fatal(err)
	}
	rc := r.reconciler()
	r.once(rc)
	signals := func() (out []recorder.Call) {
		for _, c := range r.run(h.Ref().ID).Calls {
			if c.Kind == journal.KindSignal {
				out = append(out, c)
			}
		}
		return out
	}
	if s := signals(); len(s) != 1 || s[0].Instance != "" {
		t.Fatalf("copied while failed: %+v", s)
	}
	bug.Store("")
	if err := r.eng.Resume(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	if n, err := h.Result(r.ctx); err != nil || n != 2 {
		t.Fatalf("result %d %v", n, err)
	}
	r.settle()
	r.c.Advance(time.Second)
	if rep := r.once(rc); rep.Copied != 1 {
		t.Fatalf("report %+v", rep)
	}
	if run := r.run(h.Ref().ID); run.Generation != 2 || len(signals()) != 1 {
		t.Fatalf("generation %d, signals %+v", run.Generation, signals())
	}
}

// ctxStore refuses a write whose ctx ended, as a database does. entered, when
// set, tells of each run write and holds it until release.
type ctxStore struct {
	*recorder.MemoryStore
	entered, release chan struct{}
}

func (s *ctxStore) PutRun(ctx context.Context, w recorder.Run) error {
	if s.entered != nil {
		s.entered <- struct{}{}
		<-s.release
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.MemoryStore.PutRun(ctx, w)
}

func notices(rec *recorder.Recorder, ids ...workflow.RunID) {
	obs := rec.Observer()
	for _, id := range ids {
		obs(workflow.Observed{Run: id, Flow: "f", Status: workflow.StatusDone})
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

// A line the library wrote on the run's page is copied, with no instance.
func TestPageLinesCopied(t *testing.T) {
	r := newRig(t, rigOpts{noWorker: true, rec: []recorder.Option{recorder.Events(1 << 10)}})
	row := backend.RunRow{ID: "r1", Flow: "f", Instance: "i1", Status: workflow.StatusDone, Ended: t0}
	pass(t, r.rec, &viewSource{row: row, view: journal.View{Run: "r1", Flow: "f", Instance: "i1", Status: row.Status, Ended: t0,
		Page: []journal.Record{{Key: "~page#0", Kind: journal.KindEvent, Status: journal.StatusDone, Attempt: 1, Output: []byte(`{"msg":"child r2 cancelled"}`)}}}})
	line, ok := call(r.run("r1"), "~page#0")
	if !ok || line.Instance != "" || string(line.Output) != `{"msg":"child r2 cancelled"}` {
		t.Fatalf("page line %+v (found %v)", line, ok)
	}
}
