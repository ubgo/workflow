package recorder_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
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
	r := newRig(t, rigOpts{noWorker: true, rec: []recorder.Option{recorder.WithRedactor(mask)}})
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

func (s *ctxStore) PutRun(ctx context.Context, w recorder.RunWrite) error {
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

// A line the library wrote on the run's page is copied, with no instance.
func TestPageLinesCopied(t *testing.T) {
	r := newRig(t, rigOpts{noWorker: true, rec: []recorder.Option{recorder.WithEvents(1 << 10)}})
	row := backend.RunRow{ID: "r1", Flow: "f", Instance: "i1", Status: workflow.StatusDone, Ended: t0}
	pass(t, r.rec, &viewSource{row: row, view: journal.View{Run: "r1", Flow: "f", Instance: "i1", Status: row.Status, Ended: t0,
		Page: []journal.Record{{Key: "~page#0", Kind: journal.KindEvent, Status: journal.StatusDone, Attempt: 1, Output: []byte(`{"msg":"child r2 cancelled"}`)}}}})
	line, ok := call(r.run("r1"), "~page#0")
	if !ok || line.Instance != "" || string(line.Output) != `{"msg":"child r2 cancelled"}` {
		t.Fatalf("page line %+v (found %v)", line, ok)
	}
}

// The start input is kept with the codec that wrote it, also when a later generation,
// after a deploy with another codec, wrote its own input.
func TestACopyNamesTheCodecOfTheStartInput(t *testing.T) {
	var seen []recorder.PayloadInfo
	look := recorder.RedactFunc(func(info recorder.PayloadInfo, b []byte) []byte {
		if info.Kind == recorder.PayloadInput {
			seen = append(seen, info)
		}
		return b
	})
	key := func(id string) codec.Key { return codec.Key{ID: id, Secret: bytes.Repeat([]byte(id), 16)} }
	sealed, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: []codec.Key{key("s1")}, Hash: []codec.Key{key("h1")}})
	if err != nil {
		t.Fatal(err)
	}
	var pages workflow.Flow[int, int]
	pages = workflow.Define("pages", func(ctx workflow.Ctx, page int) (int, error) {
		if page < 2 {
			return 0, pages.ContinueAsNew(ctx, page+1)
		}
		return page, nil
	})
	r := newRig(t, rigOpts{noWorker: true, rec: []recorder.Option{recorder.WithInputs(100), recorder.WithRedactor(look)}})
	h, err := pages.Start(r.ctx, r.eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	r.eng = engine.New(r.be, engine.Clock(r.c), engine.Codec(sealed)) // the deploy
	r.worker(pages)
	r.settle()
	r.once(r.reconciler())
	if run := r.run(h.Ref().ID); run.Generation != 2 || string(run.Input) != "1" || run.InputCodec != journal.JSONCodec {
		t.Errorf("kept in generation %d: input %q of codec %q, want 1 of json", run.Generation, run.Input, run.InputCodec)
	}
	if len(seen) == 0 || seen[0].Codec != journal.JSONCodec {
		t.Errorf("the Redactor was asked about %+v, want json", seen)
	}
}

// halfRead is a source that cannot read some of its runs.
type halfRead struct {
	recorder.Source
	bad map[workflow.RunID]bool
}

func (s halfRead) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	page, err := s.Source.Query(ctx, q)
	damaged := &backend.DamagedError{Err: errors.New("bad row")}
	page.Runs = slices.DeleteFunc(page.Runs, func(r backend.RunRow) bool {
		if s.bad[r.ID] {
			damaged.Names = append(damaged.Names, string(r.ID))
		}
		return s.bad[r.ID]
	})
	if err != nil || len(damaged.Names) == 0 {
		return page, err
	}
	return page, damaged
}

// TestADamagedRunStopsNoPass: a run that cannot be read is told once and counted in
// each pass. The other runs of its page and the pages after it are copied, and so is
// the run once it can be read.
func TestADamagedRunStopsNoPass(t *testing.T) {
	bug.Store("")
	r := newRig(t, rigOpts{}, buggy)
	var ids []workflow.RunID
	for _, id := range []string{"o1", "o2", "o3", "o4", "o5"} {
		h, err := buggy.Start(r.ctx, r.eng, order{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, h.Ref().ID)
	}
	r.settle()
	slices.Sort(ids)
	src, err := recorder.FromEngine(r.eng)
	if err != nil {
		t.Fatal(err)
	}
	bad := map[workflow.RunID]bool{ids[1]: true}
	rc, err := r.rec.Reconciler(halfRead{src, bad}, recorder.WithPageSize(2))
	if err != nil {
		t.Fatal(err)
	}
	pass := func(what string, told bool, damaged, copied int) {
		t.Helper()
		rep, err := rc.Once(r.ctx)
		var de *backend.DamagedError
		if errors.As(err, &de) != told || !told && err != nil || rep.Damaged != damaged || rep.Copied != copied || !rep.Wrapped {
			t.Errorf("%s: %+v, %v; want %d damaged (told %v), %d copied and every page read", what, rep, err, damaged, told, copied)
		}
	}
	pass("the first pass", true, 1, 4)
	pass("the second pass", false, 1, 0)
	delete(bad, ids[1])
	pass("the run can be read", false, 0, 1)
	bad[ids[1]] = true
	pass("and then not", true, 1, 0)
}
