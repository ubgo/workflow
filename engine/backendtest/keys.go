package backendtest

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var keyCases = []testCase{
	{"keys/a-new-hash-key-keeps-every-run", keysChanged},
	{"keys/a-run-given-back-waits-for-its-key", keysGivenBack},
	{"keys/runs-nobody-opens-are-listed", keysLacked},
	{"keys/a-run-that-goes-on-moves-to-the-new-key", keysOfALongRun},
}

// key is a key of the codec, whose secret is 32 times the letter b.
func key(id string, b byte) codec.Key {
	return codec.Key{ID: id, Secret: bytes.Repeat([]byte{b}, 32)}
}

// host starts a program with the keys: an engine whose codec has them, and a
// worker for the flow. stop ends the worker; the engine can still start runs and
// send signals.
func (f *fixture) host(fl workflow.Definition, keys codec.Keys) (eng *engine.Engine, stop func()) {
	f.t.Helper()
	c, err := codec.Encrypted(codec.JSON(), keys)
	f.noErr("the codec", err)
	eng = engine.New(f.be, engine.Poll(5*time.Millisecond), engine.Observe(f.observe), engine.Codec(c), engine.GiveBackDelay(time.Second))
	w := eng.Worker()
	f.noErr("register", w.Register(fl))
	ctx, cancel := context.WithCancel(f.ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); _ = w.Start(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-ended })
	f.t.Cleanup(stop)
	return eng, stop
}

// keysChanged: the hash key of a fleet is changed while one run is queued, one
// sleeping and one waiting for a signal. A worker with the new key alone leaves
// them and runs what is behind them; one that kept the old key ends them all.
func keysChanged(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sig := workflow.NewSignal[string]("go")
	fl := workflow.Define("rotated", func(c workflow.Ctx, how string) (string, error) {
		switch how {
		case "sleeping":
			if err := workflow.Sleep(c, "nap", time.Hour); err != nil {
				return "", err
			}
		case "waiting":
			if _, err := workflow.Wait(c, "w", sig); err != nil {
				return "", err
			}
		}
		return workflow.Run(c, "last", func(context.Context) (string, error) { return how, nil })
	}, workflow.Accepts(sig))
	h1, h2, seal := key("h1", 1), key("h2", 2), []codec.Key{key("s1", 3)}
	start := func(eng *engine.Engine, how string) workflow.RunRef {
		t.Helper()
		hd, err := fl.Start(f.ctx, eng, how)
		f.noErr("start "+how, err)
		return hd.Ref()
	}

	before, stop := f.host(fl, codec.Keys{Seal: seal, Hash: []codec.Key{h1}})
	old := []workflow.RunRef{start(before, "sleeping"), start(before, "waiting")}
	f.reach(journal.RunWaiting, old...)
	stop()
	f.noErr("send", workflow.Send(f.ctx, before, old[1], sig, "x"))
	old = append(old, start(before, "queued"))
	f.wait(2 * time.Hour)
	for _, ref := range old {
		if r := f.get(ref.ID); r.KeyHash != "hmac-sha256/h1" {
			t.Fatalf("a run started under h1 has the key hash %q", r.KeyHash)
		}
	}

	only, stop := f.host(fl, codec.Keys{Seal: seal, Hash: []codec.Key{h2}})
	f.reach(journal.RunDone, start(only, "behind them"))
	stop()
	for _, ref := range old {
		if r := f.get(ref.ID); r.Status.Ended() || len(r.NeedsKey) != 0 {
			t.Fatalf("a worker without h1 took a run started under it: %+v", r)
		}
	}

	f.host(fl, codec.Keys{Seal: seal, Hash: []codec.Key{h2, h1}})
	f.reach(journal.RunDone, old...)
}

// keysGivenBack: a worker meets a payload under a seal key it does not have. The
// run goes back, and this worker leaves it and runs others, until one that has the
// key ends it.
func keysGivenBack(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fl := workflow.Define("sealed", func(c workflow.Ctx, in string) (string, error) {
		return workflow.Run(c, "step", func(context.Context) (string, error) { return in, nil })
	})
	s1, s2, hash := key("s1", 1), key("s2", 2), []codec.Key{key("h1", 3)}
	ahead, stop := f.host(fl, codec.Keys{Seal: []codec.Key{s2, s1}, Hash: hash})
	stop()
	behind, _ := f.host(fl, codec.Keys{Seal: []codec.Key{s1}, Hash: hash})
	hd, err := fl.Start(f.ctx, ahead, "under s2")
	f.noErr("start", err)
	id := hd.Ref().ID
	lacks := func() bool { return slices.Equal(f.get(id).NeedsKey, []string{"seal:s2"}) }
	f.news.until(t, 20*time.Second, "the run is given back for the key s2", lacks)

	f.wait(time.Minute) // past the give-back delay: it is due
	next, err := fl.Start(f.ctx, behind, "under s1")
	f.noErr("start", err)
	f.reach(journal.RunDone, next.Ref())
	if r := f.get(id); r.Status != journal.RunQueued || !lacks() {
		t.Fatalf("beside a worker without s2 the run is %s and needs %q, want queued and seal:s2", r.Status, r.NeedsKey)
	}
	f.host(fl, codec.Keys{Seal: []codec.Key{s2, s1}, Hash: hash})
	f.reach(journal.RunDone, hd.Ref())
}

// keysOfALongRun: a run that lives for years meets a new seal key. Its next generation
// is saved under that one, and it goes on without the old key, also when somebody starts
// its key again. A signal that came before the change stays under the old key, and so do
// the input it was started with and the signals it took: the wait that takes the first, and
// a child that starts again because its parent was reset, need a worker that has that key.
// The hash key it began under it keeps in every generation.
func keysOfALongRun(t *testing.T, h Harness) {
	f := newFixture(t, h)
	views := f.viewer()
	sig, kept := workflow.NewSignal[string]("next"), workflow.NewSignal[string]("kept")
	car := workflow.Define("car", func(c workflow.Ctx, n int) (int, error) {
		what, err := workflow.Wait(c, "w", sig)
		if err == nil && what == "take the kept one" {
			_, err = workflow.Wait(c, "k", kept)
		}
		if err != nil || what != "on" {
			return n, err
		}
		return 0, workflow.Ref[int, int]("car").ContinueAsNew(c, n+1)
	}, workflow.Accepts(sig, kept))
	garage := workflow.Define("garage", func(c workflow.Ctx, n int) (int, error) { return workflow.Call(c, "car", car, n) })
	s1, s2, h1, h2 := key("s1", 1), key("s2", 2), key("h1", 3), key("h2", 4)
	hash := []codec.Key{h1, h2}
	hosts := func(seal ...codec.Key) (eng *engine.Engine, stop func()) {
		t.Helper()
		keys := codec.Keys{Seal: seal, Hash: hash}
		eng, stopCars := f.host(car, keys)
		_, stopGarages := f.host(garage, keys)
		return eng, func() { stopCars(); stopGarages() }
	}
	send := func(eng *engine.Engine, what string, refs ...workflow.RunRef) {
		t.Helper()
		for _, ref := range refs {
			f.noErr("send", workflow.Send(f.ctx, eng, ref, sig, what))
		}
	}
	lacksOld := func(what string, ref workflow.RunRef) {
		t.Helper()
		f.news.until(t, 20*time.Second, what+" waits for the key s1", func() bool {
			return slices.Equal(f.get(ref.ID).NeedsKey, []string{"seal:s1"})
		})
	}
	waitsIn := func(generation int, refs ...workflow.RunRef) {
		t.Helper()
		for _, ref := range refs {
			f.news.until(t, 20*time.Second, "the next generation waits", func() bool {
				r := f.get(ref.ID)
				return r.Generation == generation && r.Status == journal.RunWaiting
			})
		}
	}

	// Deploy 1 is everywhere, and deploy 2 has reached the web server alone.
	web, stop := hosts(s2, s1)
	stop()
	first, stop := hosts(s1, s2)
	old, err := car.Start(f.ctx, first, 0, workflow.Key("before"))
	f.noErr("start a car", err)
	parent, err := garage.Start(f.ctx, web, 0)
	f.noErr("start a garage", err)
	f.reach(journal.RunWaiting, old.Ref(), parent.Ref())
	v, err := views.View(f.ctx, parent.Ref().ID)
	f.noErr("view", err)
	if len(v.Children) != 1 {
		t.Fatalf("the garage has the children %+v, want its car", v.Children)
	}
	child := workflow.RunRef{Flow: car.Name(), ID: v.Children[0].Run}
	waitsIn(1, child)
	f.noErr("send", workflow.Send(f.ctx, first, old.Ref(), kept, "x"))
	stop()

	hash = []codec.Key{h2, h1}
	eng, stop := hosts(s2, s1)
	send(eng, "on", child, old.Ref())
	waitsIn(2, child, old.Ref())
	stop()
	v, err = views.View(f.ctx, child.ID)
	f.noErr("view", err)
	if now, start := sealedUnder(v.Input), sealedUnder(v.StartInput); now != "s2" || start != "s1" {
		t.Errorf("in generation 2 the input is under %s and the start input under %s, want s2 and s1", now, start)
	}

	// The old key is taken away.
	eng, _ = hosts(s2)
	send(eng, "on", child, old.Ref())
	waitsIn(3, child, old.Ref())
	if r := f.get(old.Ref().ID); r.KeyHash != "hmac-sha256/h1" {
		t.Errorf("in generation 3 the run has the key hash %q, want that of h1", r.KeyHash)
	}
	again, err := car.Start(f.ctx, eng, 0, workflow.Key("before"))
	if same := errors.Is(err, workflow.ErrExists) && !errors.Is(err, workflow.ErrKeyConflict); !same || again.Ref().ID != old.Ref().ID {
		t.Errorf("the same start without the old key gives run %s and %v, want run %s and ErrExists", again.Ref().ID, err, old.Ref().ID)
	}
	send(eng, "take the kept one", old.Ref())
	lacksOld("the car that takes a signal of before", old.Ref())
	send(eng, "end", child)
	f.reach(journal.RunDone, child, parent.Ref())
	f.noErr("reset the garage", eng.Reset(f.ctx, parent.Ref(), journal.ResetRequest{From: "car#0"}))
	lacksOld("the car that starts again", child)

	f.wait(time.Minute) // past the give-back delay: they are due
	hosts(s2, s1)
	f.reach(journal.RunDone, old.Ref(), child, parent.Ref()) // the signals the child took are there again
}

// sealedUnder is the id of the seal key that a payload names.
func sealedUnder(payload []byte) string {
	if len(payload) < 2 || len(payload) < 2+int(payload[1]) {
		return "no key"
	}
	return string(payload[2 : 2+int(payload[1])])
}

// keysLacked: Lacked names the runs a claim could hand out but for a key, once
// for each flow and need, with the one that is due longest. A run that no claim
// would hand out now, whatever keys its worker has, is not in the answer.
func keysLacked(t *testing.T, h Harness) {
	f := newFixture(t, h)
	list := f.needLister()
	under := func(flow, key string, dueIn time.Duration) workflow.RunID {
		t.Helper()
		nr := newRun(flow, "")
		nr.KeyHash = "hmac-sha256/" + key
		if dueIn > 0 {
			nr.DueAt = f.now().Add(dueIn)
		}
		id := f.create(nr)[0]
		f.wait(time.Millisecond)
		return id
	}
	claimed := func(key string) backend.Claimed {
		t.Helper()
		id := under("lk", key, 0)
		cs := f.claimWith("lk", holding(journal.NeedHash(key)))
		if len(cs) != 1 || cs[0].Row.ID != id {
			t.Fatalf("a worker with the key %s claimed %v, want %s", key, ids(cs), id)
		}
		return cs[0]
	}
	under("lk", "asleep", time.Hour)
	f.settle(claimed("waiting"), journal.Settlement{Status: journal.RunWaiting})
	f.done(claimed("ended"))
	working := claimed("working").Row.ID
	f.operatorLease(under("lk", "held", 0))
	if backend.Has(f.be, backend.CapLimits) {
		full := journal.LimitKey{Key: "acct:lk", Max: 1}
		f.holdAndPark("lkh", full)
		c := claimed("refused")
		if f.admit(c, nil, full) {
			t.Fatal("a second run was admitted under a full key of 1")
		}
		f.giveBack(c)
	}
	paused := workflow.RunID("")
	if backend.Has(f.be, backend.CapPause) {
		paused = under("lkp", "paused", 0)
		f.noErr("pause", f.pauser().SetPaused(f.ctx, backend.PauseTarget{Flow: "lkp"}, true))
	}

	old := under("lk", "gone", 0)
	under("lk", "gone", 0)
	given := claimed("here")
	f.settle(given, journal.Settlement{Abandon: true, NeedsKey: []string{"seal:gone"}})
	f.wait(time.Millisecond)
	under("lk", "here", 0)
	f.createRun("lk")
	other := under("lko", "gone", 0)
	before := f.now()
	f.wait(time.Millisecond)
	late := under("lk", "late", 0)

	entry := func(need string, id workflow.RunID) backend.LackedRuns {
		t.Helper()
		row := f.get(id)
		since := row.DueAt
		if row.Status == journal.RunRunning {
			since = row.LeaseEnd
		}
		return backend.LackedRuns{Flow: row.Flow, Need: need, Run: id, OldestDue: since}
	}
	check := func(what string, q backend.LackedQuery, want ...backend.LackedRuns) {
		t.Helper()
		got, err := list.Lacked(f.ctx, q)
		f.noErr("lacked", err)
		if got.Partial || !slices.EqualFunc(got.Runs, want, func(x, y backend.LackedRuns) bool {
			same := x.OldestDue.Equal(y.OldestDue)
			x.OldestDue, y.OldestDue = time.Time{}, time.Time{}
			return same && x == y
		}) {
			t.Fatalf("%s lacks\n%+v, want, and no part left out,\n%+v", what, got, want)
		}
	}
	here := func(need string) bool { return need == "hash:here" }
	gone, sealed, others := entry("hash:gone", old), entry("seal:gone", given.Row.ID), entry("hash:gone", other)
	check("a worker with one key", backend.LackedQuery{Holds: here, Before: before}, gone, sealed, others)
	check("it, asked for two flows", backend.LackedQuery{Holds: here, Flows: []string{"none", "lko"}, Before: before}, others)
	check("a worker with no key", backend.LackedQuery{Before: before}, gone, entry("hash:here", given.Row.ID), sealed, others)
	check("a worker with every key", backend.LackedQuery{Holds: func(string) bool { return true }, Before: before})

	f.wait(f.lease + time.Millisecond) // the worker of one run is dead
	check("later, a worker with one key", backend.LackedQuery{Holds: here, Flows: []string{"lk"}, Before: f.now()},
		gone, entry("hash:late", late), entry("hash:working", working), sealed)
	if paused != "" {
		f.noErr("resume", f.pauser().SetPaused(f.ctx, backend.PauseTarget{Flow: "lkp"}, false))
		check("after the pause", backend.LackedQuery{Holds: here, Flows: []string{"lkp"}, Before: f.now()}, entry("hash:paused", paused))
	}
}
