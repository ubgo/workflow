package backendtest

import (
	"errors"
	"fmt"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var createCases = []testCase{
	{"create/several-runs-all-or-none", createAllOrNone},
	{"create/a-group-all-or-none", createGroupAllOrNone},
	{"create/racing-starts-of-one-key", createRace},
	{"create/one-id-is-one-run", createSameID},
	{"create/existing-or-key-conflict", createExisting},
	{"create/library-key-holds-its-identity", createLibraryKey},
	{"create/key-after-the-end", createKeyAfterEnd},
	{"create/an-old-id-leaves-the-key", createOldIDKey},
	{"create/a-free-key-names-its-newest-run", createFreeKey},
	{"create/many-runs-in-one-call", createMany},
	{"create/keeps-every-field", createKeepsFields},
	{"create/keeps-the-longest-names", createLongestNames},
	{"create/delayed-start-waits-for-its-time", createDelayed},
	{"create/a-far-time-is-not-now", createFar},
	{"create/first-signal-is-kept", createSignal},
	{"create/version-0-takes-the-current", createCurrent},
	{"create/version-0-takes-the-defaults", createDefaults},
	{"create/a-ref-of-a-version-takes-its-defaults", createRefOfVersion},
	{"create/version-0-follows-a-ramp", createRamp},
	{"create/skip-when-full-is-one-write", createSkipWhenFull},
	{"create/skip-when-full-reads-the-stored-cap", createSkipStored},
}

// createAllOrNone: a Create of several runs is one transaction. When one of
// them is refused the call makes none, and the keys of the others are free.
func createAllOrNone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.create(newRun("am", "taken"))
	first, other := newRun("am", "first"), newRun("am", "taken")
	other.Input, other.InputFP = []byte(`{"n":2}`), "sha256:other"
	last := newRun("am", "last")
	cs, err := f.be.Create(f.ctx, first, other, last)
	f.wantErr("a create whose second run is refused", err, journal.ErrKeyConflict)
	if len(cs) != 0 {
		t.Fatalf("a refused create answered %+v, want nothing", cs)
	}
	f.wantGone("the run before the refused one", workflow.RunRef{ID: first.ID})
	f.wantGone("its key", workflow.RunRef{Flow: "am", Key: "first"})
	f.wantGone("the run after the refused one", workflow.RunRef{ID: last.ID})
	cs, err = f.be.Create(f.ctx, first, last)
	if err != nil || len(cs) != 2 || cs[0].ID != first.ID || cs[0].Existing || cs[1].ID != last.ID || cs[1].Existing {
		t.Fatalf("the create made again without the refused run: %+v, %v; want both runs, new", cs, err)
	}
}

// createGroupAllOrNone: the children of one Spawn are created together or not at
// all. A refused create leaves nothing at the parent, so the same Spawn made
// again starts every child, and the group closes when each has ended.
func createGroupAllOrNone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	p := f.createRun("parent")
	pc := f.claimOne("parent", p)
	f.noErr("put the spawn", f.be.Put(f.ctx, p, pc.Lease, journal.Record{Key: "kids#0", ID: "kids", Kind: journal.KindSpawn, Action: "child",
		Status: journal.StatusWaiting, Attempt: 1}))
	full := journal.LimitKey{Key: "am:full", Max: 0, SkipWhenFull: true}
	kid := func(i int, key string, limits ...journal.LimitKey) backend.NewRun {
		return f.child(pc, "kids#0", "child", key, func(nr *backend.NewRun) {
			nr.Parent.Index, nr.Parent.Size, nr.Limits = i, 2, limits
		})
	}
	_, err := f.be.Create(f.ctx, kid(0, "k0"), kid(1, "k1", full))
	f.wantErr("a group whose second child is refused", err, workflow.ErrSkipped)
	f.wantGone("the first child", workflow.RunRef{Flow: "child", Key: "k0"})
	cs, err := f.be.Create(f.ctx, kid(0, "k0"), kid(1, "k1"))
	if err != nil || len(cs) != 2 || cs[0].Existing || cs[1].Existing {
		t.Fatalf("the group made again: %+v, %v; want two new children", cs, err)
	}
	f.settle(pc, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{
		{Kind: journal.KindWait, Key: "all#0", Signal: address(pc, "kids#0").GroupSignal()},
	}})
	kids := f.claim("n1", 10, "child")
	if len(kids) != 2 {
		t.Fatalf("claim took %d children, want 2", len(kids))
	}
	f.done(kids[0])
	f.wantStatus(p, journal.RunWaiting)
	f.done(kids[1])
	f.wantStatus(p, journal.RunQueued)
	if n := len(f.signals(p, address(pc, "kids#0").GroupSignal())); n != 1 {
		t.Fatalf("the parent holds %d Done signals, want 1", n)
	}
}

// createRace: starts of one key that race make one run, and each start
// learns its id: the key is judged in the write that makes the run.
func createRace(t *testing.T, h Harness) {
	f := newFixture(t, h)
	const starts = 32
	var mu sync.Mutex
	var wg sync.WaitGroup
	made, named := 0, map[workflow.RunID]bool{}
	start := make(chan struct{})
	for range starts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			c, err := f.tryCreate(newRun("rk", "order-1"))
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				t.Errorf("create: %v", err)
				return
			}
			named[c.ID] = true
			if !c.Existing {
				made++
			}
		}()
	}
	close(start)
	wg.Wait()
	if made != 1 || len(named) != 1 {
		t.Fatalf("%d racing starts of one key made %d runs and named %d, want one run", starts, made, len(named))
	}
}

// createSameID: a start sent again with the id of a run that is there, as
// after an answer that was lost, finds that run and leaves it as it is. With
// another input it is refused.
func createSameID(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := newRun("id", "")
	f.create(nr)
	c := f.claimOne("id", nr.ID)
	cs, err := f.be.Create(f.ctx, nr)
	if err != nil || len(cs) != 1 || cs[0].ID != nr.ID || !cs[0].Existing || cs[0].Status != journal.RunRunning {
		t.Fatalf("the start sent again: %+v, %v; want the run %s, existing and running", cs, err, nr.ID)
	}
	other := nr
	other.Input, other.InputFP = []byte(`{"n":2}`), "sha256:other"
	_, err = f.be.Create(f.ctx, other)
	f.wantErr("the id with another input", err, journal.ErrKeyConflict)
	f.settle(c, journal.Settlement{Status: journal.RunDone})
}

// createExisting: an author's key that names a run returns it as Existing
// when the start input matches, and ErrKeyConflict when it does not.
func createExisting(t *testing.T, h Harness) {
	f := newFixture(t, h)
	first := f.create(newRun("k", "order-1"))[0]
	again := newRun("k", "order-1")
	c, err := f.tryCreate(again)
	if err != nil || !c.Existing || c.ID != first {
		t.Fatalf("same key, same input: %+v, %v; want run %s, Existing", c, err, first)
	}
	other := newRun("k", "order-1")
	other.Input, other.InputFP = []byte(`{"n":2}`), "sha256:other"
	_, err = f.tryCreate(other)
	f.wantErr("same key, other input", err, journal.ErrKeyConflict)
}

// createLibraryKey: a key the library made is not compared by its input, and is
// kept after its run ends: a Create repeated with it returns the ended run and
// never makes a new one.
func createLibraryKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lib := func(fp string) backend.NewRun {
		r := newRun("lk", "tick:1")
		r.LibraryKey, r.InputFP, r.Input = true, fp, []byte(`{"fp":"`+fp+`"}`)
		return r
	}
	first := f.create(lib("sha256:a"))[0]
	c, err := f.tryCreate(lib("sha256:b"))
	if err != nil || !c.Existing || c.ID != first {
		t.Fatalf("library key, other input: %+v, %v; want run %s, Existing", c, err, first)
	}
	f.done(f.claimOne("lk", first))
	c, err = f.tryCreate(lib("sha256:c"))
	if err != nil || !c.Existing || c.ID != first || c.Status != journal.RunDone {
		t.Fatalf("library key after its run ended: %+v, %v; want run %s done, Existing", c, err, first)
	}
}

// createKeyAfterEnd: when a run has ended, the key its author gave it is free
// and a start makes a new run. With KeepKey the key names the ended run for
// good. A failed run has not ended: it holds its key until it is cancelled.
func createKeyAfterEnd(t *testing.T, h Harness) {
	f := newFixture(t, h)
	start := func(keep bool) backend.Created {
		t.Helper()
		nr := newRun("ke", "order-1")
		if keep {
			nr = newRun("ke", "order-2")
			nr.KeepKey = true
		}
		c, err := f.tryCreate(nr)
		f.noErr("create", err)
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
	f.wantErr("a start of a kept key with another input", func() error {
		nr := newRun("ke", "order-2")
		nr.Input, nr.InputFP = []byte(`{"n":2}`), "sha256:other"
		_, err := f.tryCreate(nr)
		return err
	}(), journal.ErrKeyConflict)
}

// createKeepsFields: the row and the view of a new run hold every field the
// NewRun gave it. Labels, queue and priority are asked only of a backend that
// says it has them.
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
	f.check("the new run's row", r,
		fact{"id", r.ID == nr.ID && id == nr.ID}, fact{"flow", r.Flow == "kf"}, fact{"key", r.Key == "order-1"},
		fact{"KeepKey", r.KeepKey}, fact{"LibraryKey", !r.LibraryKey}, fact{"status", r.Status == journal.RunQueued},
		fact{"pin", r.Pin == 1 && r.Version == 1}, fact{"InputFP", r.InputFP == nr.InputFP}, fact{"KeyHash", r.KeyHash == nr.KeyHash},
		fact{"instance", r.Instance == nr.Instance && r.FirstInstance == nr.Instance}, fact{"generation", r.Generation == 1}, fact{"attempt", r.Attempt == 1},
		fact{"Dry", r.Dry}, fact{"Labels", maps.Equal(r.Labels, nr.Labels)}, fact{"Tick", r.Tick.Equal(nr.Tick)},
		fact{"Source", r.Source == nr.Source}, fact{"Queue", r.Queue == nr.Queue}, fact{"Priority", r.Priority == nr.Priority},
		fact{"Created", !r.Created.IsZero()}, fact{"Ended", r.Ended.IsZero()}, fact{"Parent", r.Parent == nil})
	made := newRun("kf", "made-1")
	made.LibraryKey = true
	if r := f.get(f.create(made)[0]); !r.LibraryKey || r.KeepKey {
		t.Fatalf("a run under a key of the library: LibraryKey %v, KeepKey %v; want true and false", r.LibraryKey, r.KeepKey)
	}
	if !backend.Has(f.be, backend.CapView) {
		return
	}
	v, err := f.viewer().View(f.ctx, id)
	f.noErr("view", err)
	f.check("the new run's view", v, fact{"start input", string(v.StartInput) == string(nr.Input)}, fact{"start fingerprint", v.StartFP == nr.InputFP},
		fact{"input", string(v.Input) == string(nr.Input)}, fact{"codec", v.InputCodec == nr.Codec}, fact{"writer", v.Writer == nr.Writer},
		fact{"label", v.Label == nr.Label}, fact{"Dry", v.Dry})
}

// createLongestNames: the longest labels and queue that workflow.Labels and
// workflow.Queue let through are kept, and a query finds the run by them. Their text
// is random, or a database could press it into a small row of its index.
func createLongestNames(t *testing.T, h Harness) {
	f := newFixture(t, h)
	text := func(n int) string {
		var s string
		for len(s) < n {
			s += string(journal.NewRunID())
		}
		return s[:n]
	}
	nr := newRun("ln", "")
	if backend.Has(f.be, backend.CapLabels) {
		nr.Labels = map[string]string{text(128): text(1000), "team": "ü"}
	}
	if backend.Has(f.be, backend.CapQueue) {
		nr.Queue = text(128)
	}
	id := f.create(nr)[0]
	r := f.get(id)
	f.check("the run's row", r, fact{"Labels", maps.Equal(r.Labels, nr.Labels)}, fact{"Queue", r.Queue == nr.Queue})
	if len(nr.Labels) > 0 && backend.Has(f.be, backend.CapQuery) {
		if ids, _ := f.query(backend.RunQuery{Flow: "ln", Labels: nr.Labels, Limit: 2}); len(ids) != 1 || ids[0] != id {
			t.Fatalf("a query by its labels found %v, want %s", ids, id)
		}
	}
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

// farAway is in the last second that a run may be given to start at, and later than the last time that 64 bits of nanoseconds hold, in 2262.
var farAway = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)

// createFar: a time that somebody gives may be as late as the end of the year 9999. A run that is to
// start then, and one whose wait ends then, are not due now, and a filter up to then
// finds what has ended.
func createFar(t *testing.T, h Harness) {
	f := newFixture(t, h)
	later := newRun("far", "")
	later.DueAt = farAway
	id := f.create(later)[0]
	if r := f.get(id); r.DueAt.Before(f.now().AddDate(100, 0, 0)) {
		t.Fatalf("a run that is to start at %v is due %v", farAway, r.DueAt)
	}
	waits := f.create(newRun("far-wait", ""))[0]
	f.settle(f.claimOne("far-wait", waits), journal.Settlement{Status: journal.RunWaiting, DueAt: farAway})
	if cs := f.claim("n1", 10, "far", "far-wait"); len(cs) != 0 {
		t.Fatalf("claim took %s, which has nothing to do before %v", cs[0].Row.ID, farAway)
	}
	done := f.create(newRun("far-done", ""))[0]
	f.settle(f.claimOne("far-done", done), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	if backend.Has(f.be, backend.CapQuery) {
		if ids, _ := f.query(backend.RunQuery{Flow: "far-done", EndedBefore: farAway, Limit: 2}); len(ids) != 1 {
			t.Fatalf("a query of what ended before %v found %v, want %s", farAway, ids, done)
		}
	}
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
	f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, *nr.Signal)))
	if got := f.signals(id, "approve"); len(got) != 1 {
		t.Fatalf("a second delivery of the start's own signal was kept: %+v", got)
	}
}

// ref is a start that names no version: a Ref start, or with tick a
// schedule's.
func ref(flow string, tick bool) backend.NewRun {
	nr := newRun(flow, "")
	nr.Version = 0
	if tick {
		nr.Key, nr.LibraryKey, nr.Tick = "tick:"+string(nr.ID), true, start
	}
	return nr
}

// createCurrent: Version 0 pins the run to the flow row's current version, in
// the write that makes it; a flow no worker ever served has none, and the
// start is refused, a tick's too.
func createCurrent(t *testing.T, h Harness) {
	f := newFixture(t, h)
	for _, tick := range []bool{false, true} {
		_, err := f.tryCreate(ref("cv", tick))
		f.wantErr(fmt.Sprintf("a start with no version (tick %v) of a flow nobody serves", tick), err, journal.ErrUnsupported)
	}
	f.claimAs("n1", "cv", 0, backend.ServedVersion{Version: 2}, backend.ServedVersion{Version: 3})
	for _, tick := range []bool{false, true} {
		id := f.create(ref("cv", tick))[0]
		if r := f.get(id); r.Pin != 3 || r.Version != 3 {
			t.Fatalf("a start with no version (tick %v) is pinned to %d, want the current version 3", tick, r.Pin)
		}
	}
}

// createDefaults: a Version 0 run takes the queue its version's
// body declared, unless the start names its own; a Ref start of a
// version that skips when full is refused, since only a host with the body
// can judge it, and a tick of one is made.
func createDefaults(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQueue)
	f.need(backend.CapPriority)
	f.claimAs("n1", "df", 0, backend.ServedVersion{Version: 1, Queue: "slow"})
	if r := f.get(f.create(ref("df", false))[0]); r.Queue != "slow" || r.Priority != 0 {
		t.Fatalf("a start with no version is in queue %q with priority %d, want slow and 0", r.Queue, r.Priority)
	}
	own := ref("df", false)
	own.Queue, own.Priority = "fast", 9
	if r := f.get(f.create(own)[0]); r.Queue != "fast" || r.Priority != 9 {
		t.Fatalf("a start that names queue fast and priority 9 got %q and %d", r.Queue, r.Priority)
	}
	f.claimAs("n1", "dg", 0, backend.ServedVersion{Version: 1, SkipWhenFull: true})
	_, err := f.tryCreate(ref("dg", false))
	f.wantErr("a Ref start of a version that skips when full", err, journal.ErrUnsupported)
	if _, err := f.tryCreate(ref("dg", true)); err != nil {
		t.Fatalf("a tick of a version that skips when full: %v, want a queued run", err)
	}
}

// createRefOfVersion: a run with FlowDefaults takes the queue of the
// version it names, not of the current one. A run without it takes none,
// and a version nobody has served has none.
func createRefOfVersion(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQueue)
	f.need(backend.CapPriority)
	f.claimAs("n1", "dv", 0, backend.ServedVersion{Version: 1, Queue: "slow"}, backend.ServedVersion{Version: 2, Queue: "new"})
	start := func(flow string, version int, edit func(*backend.NewRun)) (backend.Created, error) {
		nr := newRun(flow, "")
		nr.Version, nr.FlowDefaults = version, true
		edit(&nr)
		return f.tryCreate(nr)
	}
	for _, c := range []struct {
		what, flow string
		version    int
		edit       func(*backend.NewRun)
		queue      string
		priority   int
	}{
		{"of version 1", "dv", 1, func(*backend.NewRun) {}, "slow", 0},
		{"that names its own", "dv", 1, func(nr *backend.NewRun) { nr.Queue, nr.Priority = "fast", 9 }, "fast", 9},
		{"of a program that knows the flow", "dv", 1, func(nr *backend.NewRun) { nr.FlowDefaults = false }, "", 0},
		{"of a version nobody serves", "dv", 7, func(*backend.NewRun) {}, "", 0},
		{"of a flow nobody serves", "dv-none", 7, func(*backend.NewRun) {}, "", 0},
	} {
		cr, err := start(c.flow, c.version, c.edit)
		f.noErr("a start "+c.what, err)
		if r := f.get(cr.ID); r.Queue != c.queue || r.Priority != c.priority || r.Pin != c.version {
			t.Errorf("a start %s: queue %q, priority %d, version %d; want %q, %d and %d", c.what, r.Queue, r.Priority, r.Pin, c.queue, c.priority, c.version)
		}
	}
	f.claimAs("n1", "dw", 0, backend.ServedVersion{Version: 1, SkipWhenFull: true})
	_, err := start("dw", 1, func(*backend.NewRun) {})
	f.wantErr("a start of a version that skips when full", err, journal.ErrUnsupported)
}

// createRamp: a ramp gives its share of the Version 0 runs the ramp version,
// all at 100 and none at 0, and the rest the current one.
func createRamp(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.versioner()
	f.claimAs("n1", "rp", 0, backend.ServedVersion{Version: 1}, backend.ServedVersion{Version: 2})
	const starts = 200
	for _, tc := range []struct{ pct, min, max int }{{0, 0, 0}, {100, starts, starts}, {50, starts / 4, 3 * starts / 4}} {
		f.changeVersions(backend.FlowVersionOp{Flow: "rp", Mode: "set", Current: 1, Ramp: 2, RampPct: tc.pct, By: "alice"})
		on := map[int]int{}
		for range starts {
			on[f.get(f.create(ref("rp", false))[0]).Pin]++
		}
		if on[1]+on[2] != starts || on[2] < tc.min || on[2] > tc.max {
			t.Fatalf("a ramp of %d%% to version 2 pinned %v of %d runs", tc.pct, on, starts)
		}
	}
}

// createSkipWhenFull: starts that race for the one slot of a SkipWhenFull key
// make one run, and the others are ErrSkipped. Create must judge the limit in
// its own write: a read before the write lets two through.
func createSkipWhenFull(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "sk:1", Max: 1, SkipWhenFull: true}
	const starts = 64
	var made, skipped int
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range starts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nr := newRun("sk", "")
			nr.Limits = []journal.LimitKey{key}
			<-start
			_, err := f.be.Create(f.ctx, nr)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				made++
			case errors.Is(err, workflow.ErrSkipped):
				skipped++
			default:
				t.Errorf("create: %v, want nil or ErrSkipped", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if made != 1 || skipped != starts-1 {
		t.Fatalf("%d concurrent starts under a SkipWhenFull key of 1: %d runs, %d skipped; want 1 and %d", starts, made, skipped, starts-1)
	}
}

// createSkipStored: a start that skips when full is judged by the stored cap,
// else by its LimitBy maximum, and after its key: a start whose key names a
// run finds that run, however full the limit is.
func createSkipStored(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	start := func(key string) (backend.Created, error) {
		nr := newRun("ss", key)
		nr.Limits = []journal.LimitKey{{Key: "repo:7", Max: 1, SkipWhenFull: true}}
		return f.tryCreate(nr)
	}
	first, err := start("a")
	f.noErr("the first start", err)
	_, err = start("b")
	f.wantErr("a start under a full LimitBy maximum", err, workflow.ErrSkipped)
	if c, err := start("a"); err != nil || c.ID != first.ID || !c.Existing {
		t.Fatalf("a start whose key names a run, under a full limit: %+v, %v; want run %s", c, err, first.ID)
	}
	f.noErr("set limit", lim.SetLimit(f.ctx, "repo:7", backend.MaxRuns(2)))
	_, err = start("b")
	f.noErr("a start under a stored cap of 2", err)
	_, err = start("c")
	f.wantErr("a start over a stored cap of 2", err, workflow.ErrSkipped)
}

// An old run created again, by its id, leaves its key with the newest run of
// that key.
func createOldIDKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	x, y := newRun("idk", "k"), newRun("idk", "k")
	for _, run := range []backend.NewRun{x, y} {
		f.create(run)
		f.settle(f.claimOne("idk", run.ID), journal.Settlement{Status: journal.RunDone, Output: []byte("1")})
		f.wait(time.Second)
	}
	cs, err := f.be.Create(f.ctx, x)
	if err != nil || !cs[0].Existing || cs[0].ID != x.ID {
		t.Fatalf("%+v %v", cs, err)
	}
	if r, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "idk", Key: "k"}); err != nil || r.ID != y.ID {
		t.Fatalf("the key names %s, %v; want the newest run %s", r.ID, err, y.ID)
	}
}

// createFreeKey: a key that no run holds any more names the newest run that had it, and a
// key that no run ever had names none.
func createFreeKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.wantGone("a key no run had", workflow.RunRef{Flow: "fk", Key: "k"})
	for _, end := range []workflow.RunStatus{journal.RunDone, journal.RunCancelled, journal.RunDone} {
		id := f.create(newRun("fk", "k"))[0]
		f.settle(f.claimOne("fk", id), journal.Settlement{Status: end})
		if r, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "fk", Key: "k"}); err != nil || r.ID != id || r.Status != end {
			t.Fatalf("a free key names %s, %s, %v; want its newest run %s, %s", r.ID, r.Status, err, id, end)
		}
		f.wait(time.Second)
	}
}

// createMany: one call makes up to 500 runs, and it is one transaction as with a few: a
// last run that is refused leaves none of the others.
func createMany(t *testing.T, h Harness) {
	const most = 500
	f := newFixture(t, h)
	f.create(newRun("cm", "taken"))
	runs := make([]backend.NewRun, most)
	for i := range runs {
		runs[i] = newRun("cm", fmt.Sprint("k", i))
	}
	good := runs[most-1]
	runs[most-1] = newRun("cm", "taken")
	runs[most-1].Input, runs[most-1].InputFP = []byte(`{"n":2}`), "sha256:other"
	f.wantErr("a create whose last run is refused", errOfCreate(f.be.Create(f.ctx, runs...)), journal.ErrKeyConflict)
	if v := f.versionCount("cm", 1); v.Runs != 1 {
		t.Fatalf("a refused create of %d runs left %d, want the one that was there", most, v.Runs)
	}
	runs[most-1] = good
	cs, err := f.be.Create(f.ctx, runs...)
	f.noErr("a create of many runs", err)
	for i, c := range cs {
		if c.ID != runs[i].ID || c.Existing {
			t.Fatalf("run %d of %d is answered as %+v, want %s, new", i, most, c, runs[i].ID)
		}
	}
	if v := f.versionCount("cm", 1); len(cs) != most || v.Runs != most+1 {
		t.Fatalf("a create of %d runs answered %d, and the flow has %d; want them all and the one before", most, len(cs), v.Runs)
	}
}

// errOfCreate is the error of a Create alone.
func errOfCreate(_ []backend.Created, err error) error { return err }
