package backendtest

import (
	"maps"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("create/keeps-every-field", createKeepsFields)
	register("create/delayed-start-waits-for-its-time", createDelayed)
	register("create/first-signal-is-kept", createSignal)
	register("create/key-after-the-end", createKeyAfterEnd)
}

// check is one thing a case reads, by name.
type check struct {
	what string
	ok   bool
}

// all fails the case for each check that is false.
func (f *fixture) all(in string, got any, checks ...check) {
	f.t.Helper()
	for _, c := range checks {
		if !c.ok {
			f.t.Errorf("%s: wrong %s in %+v", in, c.what, got)
		}
	}
	if f.t.Failed() {
		f.t.FailNow()
	}
}

// createKeepsFields: the row and the view of a new run hold every field the
// NewRun gave it; the reserved ones only on a backend that declares them.
func createKeepsFields(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := newRun("kf", "order-1")
	nr.KeepKey, nr.Dry, nr.Label, nr.Source, nr.Writer = true, true, "try-1", "alice", "v1 main.Order"
	nr.Tick = start
	if backend.Has(f.be, backend.CapLabels) {
		nr.Labels = map[string]string{"tenant": "acme", "tier": "gold"}
	}
	if backend.Has(f.be, backend.CapQueue) {
		nr.Queue = "slow"
	}
	if backend.Has(f.be, backend.CapPriority) {
		nr.Priority = 7
	}
	id := f.create(nr)[0]
	r := f.get(id)
	f.all("the new run's row", r,
		check{"id", r.ID == nr.ID && id == nr.ID}, check{"flow", r.Flow == "kf"}, check{"key", r.Key == "order-1"},
		check{"KeepKey", r.KeepKey}, check{"LibraryKey", !r.LibraryKey}, check{"status", r.Status == journal.RunQueued},
		check{"pin", r.Pin == 1 && r.Version == 1}, check{"InputFP", r.InputFP == nr.InputFP}, check{"KeyHash", r.KeyHash == nr.KeyHash},
		check{"instance", r.Instance == nr.Instance && r.FirstInstance == nr.Instance}, check{"generation", r.Generation == 1}, check{"attempt", r.Attempt == 1},
		check{"Dry", r.Dry}, check{"Labels", maps.Equal(r.Labels, nr.Labels)}, check{"Tick", r.Tick.Equal(nr.Tick)},
		check{"Source", r.Source == nr.Source}, check{"Queue", r.Queue == nr.Queue}, check{"Priority", r.Priority == nr.Priority},
		check{"Created", !r.Created.IsZero()}, check{"Ended", r.Ended.IsZero()}, check{"Parent", r.Parent == nil})
	if !backend.Has(f.be, backend.CapView) {
		return
	}
	v, err := f.be.(backend.Viewer).View(f.ctx, id)
	f.no("view", err)
	f.all("the new run's view", v, check{"start input", string(v.StartInput) == string(nr.Input)}, check{"start fingerprint", v.StartFP == nr.InputFP},
		check{"input", string(v.Input) == string(nr.Input)}, check{"codec", v.InputCodec == nr.Codec}, check{"writer", v.Writer == nr.Writer},
		check{"label", v.Label == nr.Label}, check{"Dry", v.Dry})
}

// createDelayed: a run with a due time ahead is queued, and no claim takes it
// before that time by the backend's clock.
func createDelayed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := newRun("dl", "")
	wait := 2 * time.Second
	nr.DueAt = f.now().Add(wait).Truncate(time.Microsecond)
	id := f.create(nr)[0]
	if r := f.get(id); r.Status != journal.RunQueued || !r.DueAt.Equal(nr.DueAt) {
		t.Fatalf("a delayed start is %s, due %v; want queued, due %v", r.Status, r.DueAt, nr.DueAt)
	}
	if cs := f.claim("n1", 10, "dl"); len(cs) != 0 {
		t.Fatal("claim took a run before its due time")
	}
	f.wait(wait)
	f.claimOne("dl", id)
}

// createSignal: NewRun.Signal is kept in the write that makes the run, so the
// first pass reads it.
func createSignal(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := newRun("ws", "")
	nr.Signal = &journal.Record{ID: "approve", Output: []byte(`true`), DeliveryID: "d-1"}
	id := f.create(nr)[0]
	f.claimOne("ws", id)
	if got := f.signals(id, "approve"); len(got) != 1 || string(got[0].Output) != "true" || got[0].Status != journal.StatusDone {
		t.Fatalf("the first pass reads the signals %+v, want approve", got)
	}
	f.no("deliver", only(f.be.Deliver(f.ctx, id, *nr.Signal)))
	if got := f.signals(id, "approve"); len(got) != 1 {
		t.Fatalf("a second delivery of the start's own signal was kept: %+v", got)
	}
}

// createKeyAfterEnd: once a run is final its author's key is free, and a
// start makes a new run; under KeepKey the key names the ended run for good.
// A failed run is not final, and holds its key until it is cancelled.
func createKeyAfterEnd(t *testing.T, h Harness) {
	f := newFixture(t, h)
	start := func(keep bool) backend.Created {
		t.Helper()
		nr := newRun("ke", "order-1")
		if keep {
			nr = newRun("ke", "order-2")
			nr.KeepKey = true
		}
		c, err := f.createOne(nr)
		f.no("create", err)
		return c
	}
	for _, end := range []workflow.RunStatus{journal.RunDone, journal.RunCancelled} {
		first := start(false)
		c := f.claimOne("ke", first.ID)
		if end == journal.RunDone {
			f.done(c)
		} else {
			f.settle(c, journal.Settlement{Status: journal.RunFailed})
			if again := start(false); again.ID != first.ID || again.Status != journal.RunFailed {
				t.Fatalf("a start of a failed run's key: %+v, want the failed run %s", again, first.ID)
			}
			f.cancel("a failed run", first.ID, true, nil)
		}
		next := start(false)
		if next.Existing || next.ID == first.ID {
			t.Fatalf("a start of a %s run's key: %+v, want a new run", end, next)
		}
		f.cancel("a queued run", next.ID, true, nil)
	}
	kept := start(true)
	f.done(f.claimOne("ke", kept.ID))
	if again := start(true); !again.Existing || again.ID != kept.ID || again.Status != journal.RunDone {
		t.Fatalf("a start of a kept key: %+v, want the done run %s", again, kept.ID)
	}
	f.is("a start of a kept key with another input", func() error {
		nr := newRun("ke", "order-2")
		nr.Input, nr.InputFP = []byte(`{"n":2}`), "sha256:other"
		_, err := f.createOne(nr)
		return err
	}(), journal.ErrKeyConflict)
}
