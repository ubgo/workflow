package backendtest

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

var keyCases = []testCase{
	{"keys/a-new-hash-key-keeps-every-run", keysChanged},
	{"keys/a-run-given-back-waits-for-its-key", keysGivenBack},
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
