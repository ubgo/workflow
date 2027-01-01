package recordertest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
)

// StoreSuite runs every case, as a subtest with a name of its own, each on a
// store newStore makes: an empty one, that no other case writes to.
func StoreSuite(t *testing.T, newStore func(t *testing.T) recorder.Store) {
	cases := []struct {
		name string
		fn   func(t *testing.T, s recorder.Store)
	}{
		{"run-merge", runMerge},
		{"run-id-used-again", runIDUsedAgain},
		{"run-stale-status", runStaleStatus},
		{"run-skewed-clocks", runSkewedClocks},
		{"run-copies-converge", runCopiesConverge},
		{"run-ended", runEnded},
		{"run-not-found", runNotFound},
		{"calls-merge", callsMerge},
		{"calls-skewed-clocks", callsSkewedClocks},
		{"calls-before-run", callsBeforeRun},
		{"heads", heads},
		{"copies", copies},
		{"query-filters", queryFilters},
		{"query-pages", queryPages},
		{"query-refused", queryRefused},
		{"prune-stages", pruneStages},
		{"prune-per-flow", prunePerFlow},
		{"prune-archive", pruneArchive},
		{"prune-archive-fails", pruneArchiveFails},
		{"prune-archive-late-write", pruneArchiveLateWrite},
		{"prune-batches", pruneBatches},
		{"prune-trim-again", pruneTrimAgain},
		{"prune-orphans", pruneOrphans},
		{"prune-concurrent", pruneConcurrent},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.fn(t, newStore(t)) })
	}
}

var t0 = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func put(t *testing.T, s recorder.Store, w recorder.RunWrite) {
	t.Helper()
	if err := s.PutRun(context.Background(), w); err != nil {
		t.Fatalf("PutRun %s: %v", w.ID, err)
	}
}

// putNotice writes what an observer was told, by a writer that says nothing of
// its clock.
func putNotice(t *testing.T, s recorder.Store, r recorder.Run) {
	t.Helper()
	put(t, s, recorder.RunWrite{Run: r, Kind: recorder.FromNotice})
}

func putCalls(t *testing.T, s recorder.Store, run workflow.RunID, calls ...recorder.Call) {
	t.Helper()
	if err := s.PutCalls(context.Background(), run, calls); err != nil {
		t.Fatalf("PutCalls %s: %v", run, err)
	}
}

func get(t *testing.T, s recorder.Store, id workflow.RunID) recorder.Run {
	t.Helper()
	r, err := s.Run(context.Background(), id)
	if err != nil {
		t.Fatalf("Run %s: %v", id, err)
	}
	return r
}

// An id is used again after the engine pruned its run. The row is then all of the later
// run, and a late copy of the first one changes nothing.
func runIDUsedAgain(t *testing.T, s recorder.Store) {
	first := recorder.RunWrite{Kind: recorder.FromCopy, Run: recorder.Run{ID: "r1", Flow: "order", Key: "k", Source: "api",
		Labels:  map[string]string{"shop": "oslo", "old": "1"},
		Created: t0, Status: workflow.StatusDone, Instance: "i1", Generation: 1, Attempt: 1,
		At: t0.Add(time.Second), Copied: t0.Add(time.Second), Ended: t0.Add(time.Second),
		Input: []byte(`1`), InputSize: 1, InputCodec: "json", Output: []byte(`2`), OutputSize: 1, OutputCodec: "json", Synced: "fp1"}}
	put(t, s, first)
	born := t0.Add(time.Hour)
	later := recorder.RunWrite{Kind: recorder.FromCopy, Run: recorder.Run{ID: "r1", Flow: "order", Labels: map[string]string{"shop": "rome"}, Source: "cron",
		Created: born, Status: workflow.StatusWaiting, Instance: "i2", Generation: 1, Attempt: 1, At: born.Add(time.Second), Copied: born.Add(time.Second)}}
	put(t, s, later) // a live run is copied without its input
	check := func(when, input string) {
		t.Helper()
		r := get(t, s, "r1")
		if r.Key != "" || r.Source != "cron" || len(r.Labels) != 1 || r.Labels["shop"] != "rome" || !r.Created.Equal(born) || r.Instance != "i2" ||
			string(r.Input) != input || r.InputSize != len(input) || r.Output != nil || !r.Ended.IsZero() {
			t.Fatalf("%s: %+v", when, r)
		}
		for v, want := range map[string]int{"oslo": 0, "rome": 1} {
			p, err := s.Runs(context.Background(), recorder.Query{Labels: map[string]string{"shop": v}})
			if err != nil || len(p.Runs) != want {
				t.Fatalf("%s: %d runs with the label %s, %v; want %d", when, len(p.Runs), v, err, want)
			}
		}
	}
	check("the later run", "")
	later.Input, later.InputSize, later.At, later.Copied = []byte(`3`), 1, born.Add(2*time.Second), born.Add(2*time.Second)
	put(t, s, later)
	check("its input", "3")
	later.Input, later.InputSize, later.At, later.Copied = nil, 0, born.Add(3*time.Second), born.Add(3*time.Second)
	put(t, s, later)
	check("the same run without the input", "3")
	first.Wrote = born.Add(time.Minute)
	put(t, s, first)
	check("a late copy of the first run", "3")
}

func runMerge(t *testing.T, s recorder.Store) {
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusRunning, Version: 1, Instance: "i1", At: t0, Created: t0})
	// the reconciler's copy: it names the run and corrects Created
	put(t, s, recorder.RunWrite{Kind: recorder.FromCopy, Run: recorder.Run{ID: "r1", Flow: "order", Key: "k", Labels: map[string]string{"a": "1"}, Source: "api",
		Created: t0.Add(-time.Minute),
		Status:  workflow.StatusDone, At: t0.Add(time.Second), Copied: t0.Add(time.Second), Ended: t0.Add(time.Second), Output: []byte(`{"n":1}`),
		OutputSize: 7, OutputCodec: "json", Input: []byte(`{"in":1}`), InputSize: 8, Generation: 2, Attempt: 3, Synced: "fp1"}})
	// a second writer names the run again: what names it is filled once
	putNotice(t, s, recorder.Run{ID: "r1", Flow: "other", Key: "k2", Labels: map[string]string{"b": "2"}, Source: "cron", Created: t0})
	r := get(t, s, "r1")
	if r.Flow != "order" || r.Key != "k" || r.Source != "api" || r.Labels["a"] != "1" || len(r.Labels) != 1 || !r.Created.Equal(t0.Add(-time.Minute)) {
		t.Fatalf("names replaced: %+v", r)
	}
	// labels that came with a later write are searchable
	if p, err := s.Runs(context.Background(), recorder.Query{Labels: map[string]string{"a": "1"}}); err != nil || len(p.Runs) != 1 {
		t.Fatalf("labels of a later write not searchable: %+v %v", p, err)
	}
	if r.Status != workflow.StatusDone || string(r.Output) != `{"n":1}` || r.OutputSize != 7 || r.OutputCodec != "json" || string(r.Input) != `{"in":1}` {
		t.Fatalf("status write lost: %+v", r)
	}
	if r.Version != 1 || r.Instance != "i1" || r.Generation != 2 || r.Attempt != 3 || r.Synced != "fp1" || !r.Ended.Equal(t0.Add(time.Second)) ||
		!r.Copied.Equal(t0.Add(time.Second)) {
		t.Fatalf("fields: %+v", r)
	}
	// a done notice after the copy keeps the output, and clears the sync
	// mark and the progress: a notice writes generation and attempt as
	// unknown (0)
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusDone, At: t0.Add(2 * time.Second), Generation: 5, Attempt: 6})
	if r := get(t, s, "r1"); string(r.Output) != `{"n":1}` || r.Synced != "" || r.Attempt != 0 || r.Generation != 0 || !r.Copied.Equal(t0.Add(time.Second)) {
		t.Fatalf("a done notice dropped the output or kept what it does not know: %+v", r)
	}
	// a copy after a reset: the old result goes, the error is the new one
	put(t, s, recorder.RunWrite{Kind: recorder.FromCopy, Run: recorder.Run{ID: "r1", Status: workflow.StatusFailed, Err: &recorder.Error{Msg: "boom", Code: "permanent"},
		At: t0.Add(3 * time.Second), Copied: t0.Add(3 * time.Second), Generation: 2, Attempt: 4, Synced: "fp2"}})
	if r := get(t, s, "r1"); r.Status != workflow.StatusFailed || r.Output != nil || r.Err == nil || r.Err.Msg != "boom" || r.Err.Code != "permanent" ||
		r.Attempt != 4 || r.Synced != "fp2" {
		t.Fatalf("failed after done: %+v", r)
	}
	// a run first seen by a notice sorts by the notice's time
	putNotice(t, s, recorder.Run{ID: "r2", Status: workflow.StatusRunning, At: t0, Created: t0})
	if r := get(t, s, "r2"); !r.Created.Equal(t0) {
		t.Fatalf("a notice-first run has no Created: %+v", r)
	}
}

// Between two notices the status orders them, then the clock.
func runStaleStatus(t *testing.T, s recorder.Store) {
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusDone, At: t0, Ended: t0})
	// a live notice never takes an ended run back, even stamped later
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusRunning, At: t0.Add(time.Minute)})
	if r := get(t, s, "r1"); r.Status != workflow.StatusDone || !r.At.Equal(t0) {
		t.Fatalf("a stale status took the run back: %+v", r)
	}
	// between two notices of an equal rank the clock decides, a tie to the
	// write
	putNotice(t, s, recorder.Run{ID: "r2", Status: workflow.StatusRunning, At: t0.Add(time.Minute)})
	putNotice(t, s, recorder.Run{ID: "r2", Status: workflow.StatusWaiting, At: t0})
	if r := get(t, s, "r2"); r.Status != workflow.StatusRunning {
		t.Fatalf("an older notice won: %+v", r)
	}
	putNotice(t, s, recorder.Run{ID: "r2", Status: workflow.StatusQueued, At: t0.Add(time.Minute)})
	if r := get(t, s, "r2"); r.Status != workflow.StatusQueued {
		t.Fatalf("a notice seen at the same time did not win: %+v", r)
	}
	// a write is a copy by its kind, not by what it holds
	putNotice(t, s, recorder.Run{ID: "r3", Status: workflow.StatusDone, At: t0.Add(time.Second), Ended: t0})
	putNotice(t, s, recorder.Run{ID: "r3", Status: workflow.StatusRunning, At: t0.Add(time.Minute), Copied: t0.Add(time.Minute)})
	putNotice(t, s, recorder.Run{ID: "r4", Status: workflow.StatusRunning, At: t0, Copied: t0})
	if r3, r4 := get(t, s, "r3"), get(t, s, "r4"); r3.Status != workflow.StatusDone || !r3.Copied.IsZero() || !r4.Copied.IsZero() {
		t.Fatalf("a notice passed for a copy: %+v and %+v", r3, r4)
	}
}

// copyOf is the reconciler's copy of an engine state, read at at.
func copyOf(id workflow.RunID, st workflow.RunStatus, gen, attempt int, at time.Time) recorder.RunWrite {
	w := recorder.RunWrite{Kind: recorder.FromCopy, Wrote: at, Run: recorder.Run{ID: id, Status: st, Generation: gen, Attempt: attempt, At: at, Copied: at,
		Synced: fmt.Sprintf("%s|%d|%d|%d", st, gen, attempt, at.UnixNano())}}
	if st.Stopped() {
		w.Ended = at
	}
	if st == workflow.StatusFailed || st == workflow.StatusChanged {
		w.Err = &recorder.Error{Msg: string(st)}
	}
	return w
}

func sameAsCopy(t *testing.T, s recorder.Store, w recorder.RunWrite, what string) {
	t.Helper()
	r := get(t, s, w.ID)
	if r.Status != w.Status || r.Generation != w.Generation || r.Attempt != w.Attempt || r.Synced != w.Synced || (r.Err == nil) != (w.Err == nil) {
		t.Fatalf("%s: the history is %s g%d a%d %q err %v, the engine %s g%d a%d", what, r.Status, r.Generation, r.Attempt, r.Synced, r.Err,
			w.Status, w.Generation, w.Attempt)
	}
}

// A copy is the engine's state when it was read: writers' clocks differ and
// a notice writes no generation or attempt, so the history follows the newest
// copy whatever its status, and a notice never beats a copy read after it.
func runSkewedClocks(t *testing.T, s recorder.Store) {
	// a done notice from a replica whose clock runs a second ahead, then
	// the reconciler's copy read at t0
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusDone, At: t0.Add(time.Second), Ended: t0.Add(time.Second)})
	c1 := copyOf("r1", workflow.StatusDone, 1, 1, t0)
	c1.Output, c1.OutputSize, c1.OutputCodec = []byte(`42`), 2, "json"
	put(t, s, c1)
	if r := get(t, s, "r1"); string(r.Output) != "42" || r.Attempt != 1 || r.Synced != c1.Synced || !r.Ended.Equal(t0) {
		t.Fatalf("a copy lost to a notice stamped later: %+v", r)
	}
	// a copy with no output is the engine's state too: an earlier attempt's
	// output goes
	c2 := copyOf("r1", workflow.StatusDone, 1, 2, t0.Add(time.Minute))
	put(t, s, c2)
	if r := get(t, s, "r1"); r.Output != nil || r.OutputSize != 0 || r.OutputCodec != "" || r.Synced != c2.Synced {
		t.Fatalf("a done copy with no output kept an earlier attempt's: %+v", r)
	}
	// a notice from before that copy never lands
	put(t, s, recorder.RunWrite{Run: recorder.Run{ID: "r1", Status: workflow.StatusRunning, At: t0.Add(30 * time.Second)}, Wrote: t0.Add(2 * time.Minute)})
	sameAsCopy(t, s, c2, "a notice before the copy")
	// a copy read earlier than the one the row took never lands, and
	// leaves the sync mark alone
	old := copyOf("r1", workflow.StatusFailed, 1, 1, t0.Add(30*time.Second))
	old.Wrote = t0.Add(2 * time.Minute)
	put(t, s, old)
	sameAsCopy(t, s, c2, "an older copy")
	// nor does a write that says nothing of its clock
	old.Wrote = time.Time{}
	put(t, s, old)
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusRunning, At: t0.Add(30 * time.Second)})
	sameAsCopy(t, s, c2, "writes with no clock")

	// a copy from a reconciler whose clock runs an hour ahead does not
	// freeze the row: a copy or a notice written before that time on its
	// writer's clock still lands
	fast := copyOf("r2", workflow.StatusRunning, 1, 1, t0.Add(time.Hour))
	put(t, s, fast)
	failed := copyOf("r2", workflow.StatusFailed, 1, 1, t0.Add(time.Minute))
	put(t, s, failed)
	sameAsCopy(t, s, failed, "a copy after one from a fast clock")
	put(t, s, copyOf("r3", workflow.StatusFailed, 1, 1, t0.Add(time.Hour)))
	put(t, s, recorder.RunWrite{Run: recorder.Run{ID: "r3", Status: workflow.StatusDone, At: t0.Add(time.Minute), Ended: t0}, Wrote: t0.Add(time.Minute)})
	if r := get(t, s, "r3"); r.Status != workflow.StatusDone {
		t.Fatalf("a notice after a copy from a fast clock did not land: %+v", r)
	}
}

// The engine's transitions a notice misses or misorders: the history comes
// to the engine at the next copy and stays there.
func runCopiesConverge(t *testing.T, s recorder.Store) {
	// reset after a done notice: the row has no attempt (a notice's numbers
	// are stored as 0); attempt 2 fails
	putNotice(t, s, recorder.Run{ID: "reset", Status: workflow.StatusDone, At: t0, Ended: t0, Generation: 1, Attempt: 1})
	if r := get(t, s, "reset"); r.Generation != 0 || r.Attempt != 0 {
		t.Fatalf("a notice stored its generation and attempt: %+v", r)
	}
	failed := copyOf("reset", workflow.StatusFailed, 1, 2, t0.Add(time.Minute))
	put(t, s, failed)
	sameAsCopy(t, s, failed, "failed after a done notice and a reset")
	// the late done notice of attempt 1 never takes it back
	put(t, s, recorder.RunWrite{Run: recorder.Run{ID: "reset", Status: workflow.StatusDone, At: t0.Add(30 * time.Second), Ended: t0}, Wrote: t0.Add(2 * time.Minute)})
	sameAsCopy(t, s, failed, "a late done notice of the first attempt")

	// resume of a failed run keeps its generation and attempt: the copy of
	// the live run lands over the failed copy
	put(t, s, copyOf("resume", workflow.StatusFailed, 1, 1, t0))
	live := copyOf("resume", workflow.StatusQueued, 1, 1, t0.Add(time.Minute))
	put(t, s, live)
	sameAsCopy(t, s, live, "a resumed run")
	if r := get(t, s, "resume"); r.Err != nil || !r.Ended.IsZero() {
		t.Fatalf("a resumed run kept the old error: %+v", r)
	}
	// and a notice after the failed copy lands too
	put(t, s, copyOf("resume2", workflow.StatusFailed, 1, 1, t0))
	putNotice(t, s, recorder.Run{ID: "resume2", Status: workflow.StatusRunning, At: t0.Add(time.Second)})
	if r := get(t, s, "resume2"); r.Status != workflow.StatusRunning || r.Err != nil || r.Synced != "" || r.Attempt != 0 {
		t.Fatalf("a notice after a copy did not land: %+v", r)
	}

	// a late done notice of attempt 1, stamped after the copy of attempt 2
	// running on a clock ahead, lands for a moment; it neither keeps nor
	// borrows the attempt, and clears the sync mark, so the next copy
	// restores the engine's state
	put(t, s, copyOf("late", workflow.StatusRunning, 1, 2, t0))
	putNotice(t, s, recorder.Run{ID: "late", Status: workflow.StatusDone, At: t0.Add(time.Second), Ended: t0})
	if r := get(t, s, "late"); r.Status != workflow.StatusDone || r.Attempt != 0 || r.Synced != "" {
		t.Fatalf("a late notice kept the copy's attempt or sync mark: %+v", r)
	}
	running := copyOf("late", workflow.StatusRunning, 1, 2, t0.Add(time.Minute))
	put(t, s, running)
	sameAsCopy(t, s, running, "the copy after a late notice")

	// a slow pass's copy, read after the last copy but before a newer
	// notice, lands over that notice; the next pass corrects it
	put(t, s, copyOf("slow", workflow.StatusRunning, 1, 1, t0))
	putNotice(t, s, recorder.Run{ID: "slow", Status: workflow.StatusDone, At: t0.Add(2 * time.Minute), Ended: t0.Add(2 * time.Minute)})
	stale := copyOf("slow", workflow.StatusRunning, 1, 1, t0.Add(time.Minute))
	put(t, s, stale)
	sameAsCopy(t, s, stale, "a slow pass's copy")
	done := copyOf("slow", workflow.StatusDone, 1, 1, t0.Add(3*time.Minute))
	put(t, s, done)
	sameAsCopy(t, s, done, "the next pass")

	// every transition between any two statuses, from a row a notice or a
	// copy made, with a late notice of the old status after it: one copy
	// of the new status brings the history there, and it stays
	statuses := []workflow.RunStatus{workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting, workflow.StatusDone,
		workflow.StatusFailed, workflow.StatusChanged, workflow.StatusCancelled}
	n := 0
	for _, from := range statuses {
		for _, to := range statuses {
			for _, byCopy := range []bool{false, true} {
				id := workflow.RunID(fmt.Sprintf("t%d", n))
				n++
				at := t0.Add(time.Duration(n) * time.Hour)
				if byCopy {
					put(t, s, copyOf(id, from, 1, 1, at))
				} else {
					putNotice(t, s, recorder.Run{ID: id, Status: from, At: at.Add(time.Second)})
				}
				// passes: the engine moved through attempts on its way to to
				var last recorder.RunWrite
				for pass := 1; pass <= 3; pass++ {
					last = copyOf(id, to, 1, 1+pass, at.Add(time.Duration(pass)*time.Minute))
					put(t, s, last)
					// a late notice and a slow pass's copy, both read before
					// that copy and written after it
					put(t, s, recorder.RunWrite{Run: recorder.Run{ID: id, Status: from, At: last.Copied.Add(-time.Second)}, Wrote: last.Copied.Add(time.Second)})
					stale := copyOf(id, from, 1, 1, last.Copied.Add(-time.Second))
					stale.Wrote = last.Copied.Add(time.Second)
					put(t, s, stale)
					sameAsCopy(t, s, last, fmt.Sprintf("%s -> %s (copy %v) pass %d", from, to, byCopy, pass))
				}
			}
		}
	}
}

// The engine keeps no end time for a failed or changed run: a copy with none
// keeps the one a notice of the same stop gave, and never an earlier stop's.
func runEnded(t *testing.T, s recorder.Store) {
	n := 0
	for _, st := range []workflow.RunStatus{workflow.StatusFailed, workflow.StatusChanged} {
		// what the engine's row holds, as a copy, and the notice of that stop
		stop := func(id workflow.RunID, at time.Time) recorder.RunWrite {
			w := copyOf(id, st, 1, 1, at)
			w.Instance, w.Ended, w.Err = "i1", time.Time{}, &recorder.Error{Msg: "boom", Code: "permanent"}
			return w
		}
		notice := func(id workflow.RunID) {
			putNotice(t, s, recorder.Run{ID: id, Status: st, Instance: "i1", At: t0, Ended: t0, Err: &recorder.Error{Msg: "boom", Code: "permanent+changed"}})
		}
		for _, c := range []struct {
			name   string
			copied bool // a copy of the first stop landed in between
			change func(w *recorder.Run)
			keeps  bool
		}{
			{"the notice's stop", false, func(*recorder.Run) {}, true},
			{"the notice's stop, its attempt unknown", false, func(w *recorder.Run) { w.Generation, w.Attempt = 2, 3 }, true},
			{"the notice's stop, an error with no message", false, func(w *recorder.Run) { w.Err = nil }, true},
			{"another error after the notice", false, func(w *recorder.Run) { w.Err.Msg = "other" }, false},
			{"another instance after the notice", false, func(w *recorder.Run) { w.Instance = "i2" }, false},
			{"another status after the notice", false, func(w *recorder.Run) {
				w.Status = workflow.StatusChanged
				if st == workflow.StatusChanged {
					w.Status = workflow.StatusFailed
				}
			}, false},
			{"the engine's own time", false, func(w *recorder.Run) { w.Ended = t0.Add(time.Hour) }, false},
			{"the same stop copied again", true, func(w *recorder.Run) { w.Synced = "more records" }, true},
			{"another error after a copy", true, func(w *recorder.Run) { w.Err.Msg = "other" }, false},
			{"another code after a copy", true, func(w *recorder.Run) { w.Err.Code = "other" }, false},
			{"another attempt after a copy", true, func(w *recorder.Run) { w.Attempt = 2 }, false},
			{"another generation after a copy", true, func(w *recorder.Run) { w.Generation = 2 }, false},
			{"another instance after a copy", true, func(w *recorder.Run) { w.Instance = "i2" }, false},
		} {
			id := workflow.RunID(fmt.Sprintf("e%d", n))
			n++
			notice(id)
			if c.copied {
				put(t, s, stop(id, t0.Add(time.Second)))
				if r := get(t, s, id); !r.Ended.Equal(t0) {
					t.Fatalf("%s, %s: the first copy lost the end time: %+v", st, c.name, r)
				}
			}
			w := stop(id, t0.Add(time.Minute))
			c.change(&w.Run)
			put(t, s, w)
			want := w.Ended
			if c.keeps {
				want = t0
			}
			if r := get(t, s, id); !r.Ended.Equal(want) || r.Synced != w.Synced {
				t.Fatalf("%s, %s: ended %v, want %v", st, c.name, r.Ended, want)
			}
		}
		// a run that went on and stopped again with no notice keeps nothing
		id := workflow.RunID(fmt.Sprintf("e%d", n))
		n++
		notice(id)
		put(t, s, copyOf(id, workflow.StatusRunning, 1, 1, t0.Add(time.Second)))
		put(t, s, stop(id, t0.Add(time.Minute)))
		if r := get(t, s, id); !r.Ended.IsZero() {
			t.Fatalf("%s after a live copy kept an earlier stop's time: %+v", st, r)
		}
	}
}

func runNotFound(t *testing.T, s recorder.Store) {
	if _, err := s.Run(context.Background(), "nope"); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
}

func call(key string, attempt int, st journal.Status, at time.Time) recorder.Call {
	return recorder.Call{Instance: "i1", Attempt: attempt, Key: key, ID: key, Kind: journal.KindDo, Status: st, At: at}
}

func callsMerge(t *testing.T, s recorder.Store) {
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusRunning, At: t0})
	done := call("a#0", 1, journal.StatusDone, t0)
	done.Output, done.OutputSize, done.Seq, done.Tries = []byte(`1`), 1, 1, 1
	done.Err = nil
	putCalls(t, s, "r1", call("a#0", 1, journal.StatusRunning, t0), done)
	// a late running notice never takes a finished call back, even when newer
	putCalls(t, s, "r1", call("a#0", 1, journal.StatusRunning, t0.Add(time.Hour)))
	// nor one that counts more tries (a notice from a skewed replica)
	late := call("a#0", 1, journal.StatusRunning, t0.Add(time.Hour))
	late.Tries = 5
	putCalls(t, s, "r1", late)
	// a retry then a newer done; a stale retry after it is ignored
	putCalls(t, s, "r1", call("b#0", 1, journal.StatusRetry, t0.Add(time.Second)))
	putCalls(t, s, "r1", call("b#0", 1, journal.StatusRunning, t0))
	// the same key in the next attempt is another call
	failed := call("a#0", 2, journal.StatusFailed, t0)
	failed.Err, failed.Seq = &recorder.Error{Msg: "no", Code: "permanent"}, 3
	failed.Unknown, failed.Unsure = true, true
	putCalls(t, s, "r1", failed)
	r := get(t, s, "r1")
	if len(r.Calls) != 3 {
		t.Fatalf("calls %d, want 3: %+v", len(r.Calls), r.Calls)
	}
	byID := map[recorder.CallIdentity]recorder.Call{}
	for _, c := range r.Calls {
		if c.Run != "r1" {
			t.Fatalf("call run %q", c.Run)
		}
		byID[c.Identity()] = c
	}
	if c := byID[recorder.CallIdentity{Instance: "i1", Attempt: 1, Key: "a#0"}]; c.Status != journal.StatusDone || string(c.Output) != "1" || c.Seq != 1 {
		t.Fatalf("finished call taken back: %+v", c)
	}
	if c := byID[recorder.CallIdentity{Instance: "i1", Attempt: 1, Key: "b#0"}]; c.Status != journal.StatusRetry {
		t.Fatalf("stale call write won: %+v", c)
	}
	if c := byID[recorder.CallIdentity{Instance: "i1", Attempt: 2, Key: "a#0"}]; c.Err == nil || c.Err.Code != "permanent" || !c.Unknown || !c.Unsure {
		t.Fatalf("second attempt: %+v", c)
	}
	if r.Calls[0].Seq != 0 || r.Calls[1].Seq != 1 || r.Calls[2].Seq != 3 {
		t.Fatalf("calls not in Seq order: %+v", r.Calls)
	}
}

// A call read from the journal (it has a Seq) wins over a notice stamped
// later; more tries are ahead whatever the clock.
func callsSkewedClocks(t *testing.T, s recorder.Store) {
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusRunning, At: t0})
	note := call("a#0", 1, journal.StatusDone, t0.Add(time.Second))
	note.Output, note.OutputSize = []byte(`"n"`), 3
	putCalls(t, s, "r1", note)
	cp := call("a#0", 1, journal.StatusDone, t0)
	cp.Output, cp.OutputSize, cp.Seq = []byte(`"c"`), 3, 7
	putCalls(t, s, "r1", cp)
	late := note
	late.At, late.Output = t0.Add(time.Hour), []byte(`"n2"`)
	putCalls(t, s, "r1", late)
	r := get(t, s, "r1")
	if len(r.Calls) != 1 || string(r.Calls[0].Output) != `"c"` || r.Calls[0].Seq != 7 {
		t.Fatalf("a notice stamped later won over the journal: %+v", r.Calls)
	}
	retry := call("b#0", 1, journal.StatusRetry, t0)
	retry.Tries = 2
	putCalls(t, s, "r1", retry)
	stale := call("b#0", 1, journal.StatusRetry, t0.Add(time.Hour))
	stale.Tries, stale.Seq = 1, 3
	putCalls(t, s, "r1", stale)
	for _, c := range get(t, s, "r1").Calls {
		if c.Key == "b#0" && (c.Tries != 2 || c.Seq != 3) {
			t.Fatalf("fewer tries won, or the kept call did not learn its Seq: %+v", c)
		}
	}
}

func callsBeforeRun(t *testing.T, s recorder.Store) {
	putCalls(t, s, "r1", call("a#0", 1, journal.StatusDone, t0))
	if _, err := s.Run(context.Background(), "r1"); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("a run with only calls: %v", err)
	}
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusDone, At: t0})
	if r := get(t, s, "r1"); len(r.Calls) != 1 {
		t.Fatalf("calls written before the run were lost: %+v", r.Calls)
	}
}

func heads(t *testing.T, s recorder.Store) {
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusDone, At: t0, Synced: "x"})
	putNotice(t, s, recorder.Run{ID: "r2", Status: workflow.StatusWaiting, At: t0.Add(time.Second)})
	live := copyOf("r4", workflow.StatusRunning, 5, 6, t0)
	live.Version, live.Instance = 3, "i4"
	put(t, s, live)
	h, err := s.Heads(context.Background(), []workflow.RunID{"r1", "r2", "r3", "r4"})
	if err != nil {
		t.Fatal(err)
	}
	if r := h["r4"]; r.Status != workflow.StatusRunning || r.Version != 3 || r.Instance != "i4" || r.Generation != 5 || r.Attempt != 6 {
		t.Fatalf("head of a live copy %+v", r)
	}
	if len(h) != 3 || h["r1"].Synced != "x" || h["r1"].Status != workflow.StatusDone || h["r2"].Status != workflow.StatusWaiting ||
		!h["r2"].At.Equal(t0.Add(time.Second)) {
		t.Fatalf("heads %+v", h)
	}
}

func copies(t *testing.T, s recorder.Store) {
	in := recorder.Run{ID: "r1", Labels: map[string]string{"a": "1"}, Status: workflow.StatusDone, At: t0, Output: []byte("x"), OutputSize: 1}
	putNotice(t, s, in)
	in.Labels["a"], in.Output[0] = "changed", 'y'
	r := get(t, s, "r1")
	if r.Labels["a"] != "1" || string(r.Output) != "x" {
		t.Fatalf("the store kept the caller's maps or slices: %+v", r)
	}
	r.Labels["a"], r.Output[0] = "changed", 'y'
	if r := get(t, s, "r1"); r.Labels["a"] != "1" || string(r.Output) != "x" {
		t.Fatalf("a read shares the store's state: %+v", r)
	}
}

func seed(t *testing.T, s recorder.Store, n int, mk func(i int) recorder.Run) {
	for i := range n {
		putNotice(t, s, mk(i))
	}
}

func queryFilters(t *testing.T, s recorder.Store) {
	seed(t, s, 6, func(i int) recorder.Run {
		r := recorder.Run{ID: workflow.RunID(fmt.Sprintf("r%d", i)), Flow: []string{"a", "b"}[i%2], Created: t0.Add(time.Duration(i) * time.Minute), At: t0,
			Status: []workflow.RunStatus{workflow.StatusDone, workflow.StatusFailed, workflow.StatusWaiting}[i%3], Source: []string{"api", "cron"}[i/3]}
		if i < 4 {
			r.Labels = map[string]string{"tenant": fmt.Sprint(i % 2), "x": "y"}
		}
		return r
	})
	cases := []struct {
		q    recorder.Query
		want []workflow.RunID
	}{
		{recorder.Query{}, []workflow.RunID{"r5", "r4", "r3", "r2", "r1", "r0"}},
		{recorder.Query{Flow: "a"}, []workflow.RunID{"r4", "r2", "r0"}},
		{recorder.Query{Statuses: []workflow.RunStatus{workflow.StatusDone, workflow.StatusWaiting}}, []workflow.RunID{"r5", "r3", "r2", "r0"}},
		{recorder.Query{Labels: map[string]string{"tenant": "1", "x": "y"}}, []workflow.RunID{"r3", "r1"}},
		{recorder.Query{Source: "cron"}, []workflow.RunID{"r5", "r4", "r3"}},
		{recorder.Query{From: t0.Add(time.Minute), To: t0.Add(3 * time.Minute)}, []workflow.RunID{"r2", "r1"}},
		{recorder.Query{From: t0.Add(4 * time.Minute), To: time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)}, []workflow.RunID{"r5", "r4"}},
		{recorder.Query{Flow: "b", Source: "api"}, []workflow.RunID{"r1"}},
	}
	for i, c := range cases {
		p, err := s.Runs(context.Background(), c.q)
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if got := ids(p.Runs); fmt.Sprint(got) != fmt.Sprint(c.want) || p.Next != "" {
			t.Fatalf("case %d: got %v next %q, want %v", i, got, p.Next, c.want)
		}
	}
}

func ids(runs []recorder.Run) []workflow.RunID {
	out := make([]workflow.RunID, len(runs))
	for i, r := range runs {
		out[i] = r.ID
		if r.Calls != nil {
			panic("a listing carries calls")
		}
	}
	return out
}

func queryPages(t *testing.T, s recorder.Store) {
	// ties on Created are ordered by id, descending, and a run with no
	// created time (seen only through notices) is listed last
	seed(t, s, 7, func(i int) recorder.Run {
		r := recorder.Run{ID: workflow.RunID(fmt.Sprintf("r%d", i)), Created: t0.Add(time.Duration(i/2) * time.Minute), Status: workflow.StatusDone, At: t0}
		if i == 6 {
			r.Created = time.Time{}
		}
		return r
	})
	putCalls(t, s, "r1", call("a#0", 1, journal.StatusDone, t0))
	var got []workflow.RunID
	q := recorder.Query{Limit: 2}
	for pages := 0; ; pages++ {
		if pages > 10 {
			t.Fatal("paging does not end")
		}
		p, err := s.Runs(context.Background(), q)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ids(p.Runs)...)
		if p.Next == "" {
			break
		}
		q.Cursor = p.Next
	}
	want := []workflow.RunID{"r5", "r4", "r3", "r2", "r1", "r0", "r6"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("pages %v, want %v", got, want)
	}
}

func queryRefused(t *testing.T, s recorder.Store) {
	for i, q := range []recorder.Query{{Limit: -1}, {Limit: recorder.MaxLimit + 1}, {Cursor: "!!"}, {From: t0, To: t0}} {
		if _, err := s.Runs(context.Background(), q); !errors.Is(err, workflow.ErrMisuse) {
			t.Fatalf("case %d: got %v, want ErrMisuse", i, err)
		}
	}
}

// ended seeds a run that ended at t0 with one call.
func ended(t *testing.T, s recorder.Store, id workflow.RunID, flow string, st workflow.RunStatus, endedAt time.Time) {
	putNotice(t, s, recorder.Run{ID: id, Flow: flow, Status: st, At: endedAt, Ended: endedAt})
	putCalls(t, s, id, call("a#0", 1, journal.StatusDone, endedAt))
}

func pruneStages(t *testing.T, s recorder.Store) {
	ctx := context.Background()
	ended(t, s, "old", "f", workflow.StatusDone, t0)
	ended(t, s, "mid", "f", workflow.StatusCancelled, t0.Add(20*time.Hour))
	ended(t, s, "new", "f", workflow.StatusDone, t0.Add(47*time.Hour))
	ended(t, s, "failed", "f", workflow.StatusFailed, t0)
	ended(t, s, "changed", "f", workflow.StatusChanged, t0)
	putNotice(t, s, recorder.Run{ID: "live", Flow: "f", Status: workflow.StatusWaiting, At: t0})
	ret := recorder.Retention{Rule: recorder.Rule{Calls: time.Hour, Runs: 40 * time.Hour}}
	now := t0.Add(48 * time.Hour)
	res, err := s.Prune(ctx, now, ret)
	if err != nil {
		t.Fatal(err)
	}
	if res.Deleted != 1 || res.Trimmed != 2 || res.Archived != 0 {
		t.Fatalf("result %+v", res)
	}
	if _, err := s.Run(ctx, "old"); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("old run kept: %v", err)
	}
	// a dropped run takes its calls along: one written again under its id
	// starts empty
	putNotice(t, s, recorder.Run{ID: "old", Flow: "f", Status: workflow.StatusRunning, At: now})
	if r := get(t, s, "old"); len(r.Calls) != 0 {
		t.Fatalf("calls of a dropped run kept: %+v", r.Calls)
	}
	for _, id := range []workflow.RunID{"mid", "new"} {
		if r := get(t, s, id); !r.Trimmed || len(r.Calls) != 0 {
			t.Fatalf("%s not trimmed: %+v", id, r)
		}
	}
	for _, id := range []workflow.RunID{"failed", "changed"} {
		if r := get(t, s, id); r.Trimmed || len(r.Calls) != 1 {
			t.Fatalf("a %s run was pruned: %+v", id, r)
		}
	}
	// a second prune finds nothing more to do
	if res, err := s.Prune(ctx, now, ret); err != nil || res != (recorder.PruneResult{}) {
		t.Fatalf("second prune %+v %v", res, err)
	}
	if _, err := s.Prune(ctx, now, recorder.Retention{Rule: recorder.Rule{Runs: -1}}); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("negative age: %v", err)
	}
}

func prunePerFlow(t *testing.T, s recorder.Store) {
	ctx := context.Background()
	ended(t, s, "a", "audit", workflow.StatusDone, t0)
	ended(t, s, "b", "other", workflow.StatusDone, t0)
	ret := recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}, PerFlow: map[string]recorder.Rule{"audit": {}}}
	if _, err := s.Prune(ctx, t0.Add(48*time.Hour), ret); err != nil {
		t.Fatal(err)
	}
	if r := get(t, s, "a"); r.Trimmed || len(r.Calls) != 1 {
		t.Fatalf("the per-flow rule did not keep it: %+v", r)
	}
	if _, err := s.Run(ctx, "b"); !errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("the default rule did not apply: %v", err)
	}
}

func pruneArchive(t *testing.T, s recorder.Store) {
	ctx := context.Background()
	ended(t, s, "a", "f", workflow.StatusDone, t0)
	ended(t, s, "b", "f", workflow.StatusDone, t0)
	var got []recorder.Run
	ret := recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}, Archive: func(_ context.Context, runs []recorder.Run) error {
		got = append(got, runs...)
		return nil
	}}
	res, err := s.Prune(ctx, t0.Add(2*time.Hour), ret)
	if err != nil || res.Archived != 2 || res.Deleted != 2 {
		t.Fatalf("prune %+v %v", res, err)
	}
	if len(got) != 2 || len(got[0].Calls) != 1 || len(got[1].Calls) != 1 {
		t.Fatalf("archive got %+v", got)
	}
}

// A call written while Archive holds the run is not deleted unseen: the run is
// handed over again, with it.
func pruneArchiveLateWrite(t *testing.T, s recorder.Store) {
	putNotice(t, s, recorder.Run{ID: "r1", Status: workflow.StatusDone, At: t0, Ended: t0})
	putCalls(t, s, "r1", call("a#0", 1, journal.StatusDone, t0))
	var handed []int
	ret := recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}, Archive: func(_ context.Context, runs []recorder.Run) error {
		handed = append(handed, len(runs[0].Calls))
		if len(handed) == 1 {
			putCalls(t, s, "r1", call("b#0", 1, journal.StatusDone, t0.Add(time.Second)))
		}
		return nil
	}}
	deleted := 0
	for range 2 { // this prune or the next
		res, err := s.Prune(context.Background(), t0.Add(2*time.Hour), ret)
		if err != nil {
			t.Fatal(err)
		}
		deleted += res.Deleted
	}
	if deleted != 1 || len(handed) != 2 || handed[0] != 1 || handed[1] != 2 {
		t.Fatalf("%d deleted, handed over with %v calls, want 1 deleted and 1 then 2 calls", deleted, handed)
	}
}

func pruneArchiveFails(t *testing.T, s recorder.Store) {
	ctx := context.Background()
	ended(t, s, "a", "f", workflow.StatusDone, t0)
	boom := errors.New("archive down")
	ret := recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}, Archive: func(context.Context, []recorder.Run) error { return boom }}
	if _, err := s.Prune(ctx, t0.Add(2*time.Hour), ret); !errors.Is(err, boom) {
		t.Fatalf("got %v, want the archive's error", err)
	}
	if r := get(t, s, "a"); len(r.Calls) != 1 {
		t.Fatalf("a run was deleted although its archive failed: %+v", r)
	}
}

func pruneBatches(t *testing.T, s recorder.Store) {
	ctx := context.Background()
	for i := range 5 {
		ended(t, s, workflow.RunID(fmt.Sprintf("r%d", i)), "f", workflow.StatusDone, t0)
	}
	var sizes []int
	ret := recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}, Batch: 2, Archive: func(_ context.Context, runs []recorder.Run) error {
		sizes = append(sizes, len(runs))
		return nil
	}}
	res, err := s.Prune(ctx, t0.Add(2*time.Hour), ret)
	if err != nil || res.Deleted != 5 {
		t.Fatalf("prune %+v %v", res, err)
	}
	if fmt.Sprint(sizes) != "[2 2 1]" {
		t.Fatalf("batches %v, want [2 2 1]", sizes)
	}
}

// Calls written to a trimmed run (it ran again, or was copied again) make it
// untrimmed, so the next prune trims them again.
func pruneTrimAgain(t *testing.T, s recorder.Store) {
	ctx := context.Background()
	ended(t, s, "r1", "f", workflow.StatusDone, t0)
	ret := recorder.Retention{Rule: recorder.Rule{Calls: time.Hour}}
	now := t0.Add(2 * time.Hour)
	if res, err := s.Prune(ctx, now, ret); err != nil || res.Trimmed != 1 {
		t.Fatalf("prune %+v %v", res, err)
	}
	putCalls(t, s, "r1", call("b#0", 1, journal.StatusDone, now))
	if r := get(t, s, "r1"); r.Trimmed || len(r.Calls) != 1 {
		t.Fatalf("calls came back but the run stayed trimmed: %+v", r)
	}
	if res, err := s.Prune(ctx, now, ret); err != nil || res.Trimmed != 1 {
		t.Fatalf("second prune %+v %v", res, err)
	}
	if r := get(t, s, "r1"); !r.Trimmed || len(r.Calls) != 0 {
		t.Fatalf("not trimmed again: %+v", r)
	}
}

// Calls of a run the store holds no row for go after the longest run age,
// counted from their latest write; a rule that keeps runs forever keeps
// them.
func pruneOrphans(t *testing.T, s recorder.Store) {
	ctx := context.Background()
	putCalls(t, s, "ghost", call("a#0", 1, journal.StatusDone, t0), call("b#0", 1, journal.StatusDone, t0))
	putCalls(t, s, "young", call("a#0", 1, journal.StatusDone, t0.Add(30*time.Hour)))
	now := t0.Add(48 * time.Hour)
	forever := recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}, PerFlow: map[string]recorder.Rule{"keep": {}}}
	if res, err := s.Prune(ctx, now, forever); err != nil || res.Orphans != 0 {
		t.Fatalf("a rule keeping runs forever pruned orphans: %+v %v", res, err)
	}
	ret := recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}, PerFlow: map[string]recorder.Rule{"long": {Runs: 40 * time.Hour}}}
	res, err := s.Prune(ctx, now, ret)
	if err != nil || res.Orphans != 2 {
		t.Fatalf("prune %+v %v", res, err)
	}
	putNotice(t, s, recorder.Run{ID: "ghost", Status: workflow.StatusRunning, At: now})
	putNotice(t, s, recorder.Run{ID: "young", Status: workflow.StatusRunning, At: now})
	if r := get(t, s, "ghost"); len(r.Calls) != 0 {
		t.Fatalf("orphan calls kept: %+v", r.Calls)
	}
	if r := get(t, s, "young"); len(r.Calls) != 1 {
		t.Fatalf("calls younger than the longest run age pruned: %+v", r.Calls)
	}
}

// Prunes that run at once never fail and delete each run once.
func pruneConcurrent(t *testing.T, s recorder.Store) {
	ctx := context.Background()
	for i := range 40 {
		ended(t, s, workflow.RunID(fmt.Sprintf("r%02d", i)), "f", workflow.StatusDone, t0)
	}
	// Each archive waits a moment for another prune's, so that two that hold
	// one batch at once, which no store may allow, both go on to delete it.
	var wg, begun sync.WaitGroup
	begun.Add(4)
	meet := make(chan struct{})
	ret := recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}, Batch: 7, Archive: func(context.Context, []recorder.Run) error {
		begun.Wait()
		select {
		case meet <- struct{}{}:
		case <-meet:
		case <-time.After(20 * time.Millisecond):
		}
		return nil
	}}
	var mu sync.Mutex
	deleted := 0
	errs := make(chan error, 4)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			begun.Done()
			res, err := s.Prune(ctx, t0.Add(2*time.Hour), ret)
			errs <- err
			mu.Lock()
			deleted += res.Deleted
			mu.Unlock()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if deleted != 40 {
		t.Fatalf("deleted %d, want each of 40 once", deleted)
	}
	if p, err := s.Runs(ctx, recorder.Query{}); err != nil || len(p.Runs) != 0 {
		t.Fatalf("left %d runs, %v", len(p.Runs), err)
	}
}
