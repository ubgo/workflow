package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// notices records what the observers get.
type notices struct {
	mu  sync.Mutex
	got []journal.Observed
}

func (n *notices) observe(o journal.Observed) {
	defer changed() // after the unlock
	n.mu.Lock()
	defer n.mu.Unlock()
	n.got = append(n.got, o)
}

// count is how many notices of run had status.
func (n *notices) count(run workflow.RunID, s workflow.RunStatus) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := 0
	for _, o := range n.got {
		if o.Run == run && o.Status == s {
			c++
		}
	}
	return c
}

func (n *notices) first(run workflow.RunID, s workflow.RunStatus) journal.Observed {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, o := range n.got {
		if o.Run == run && o.Status == s {
			return o
		}
	}
	return journal.Observed{}
}

// A Start tells the observers the run was created, once, and a start the
// key sends to a run that exists tells them nothing; an operator's Cancel of
// a waiting run tells them it ended cancelled, once.
func TestStartAndCancelNotices(t *testing.T) {
	var ns notices
	r := newRig(t, engine.Observe(ns.observe))
	sig := workflow.NewSignal[string]("go")
	fl := workflow.Define("nt-wait", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "w", sig)
		return out{N: 1}, err
	}, workflow.Accepts(sig))
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("k"))
	if err != nil {
		t.Fatal(err)
	}
	id := h.Ref().ID
	if o := ns.first(id, journal.RunCreated); o.Flow != "nt-wait" || o.Instance == "" || o.Generation != 1 || o.Attempt != 1 || ns.count(id, journal.RunCreated) != 1 {
		t.Fatalf("created notices %d, first %+v", ns.count(id, journal.RunCreated), o)
	}
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("k")); !errors.Is(err, workflow.ErrExists) {
		t.Fatalf("second start: %v", err)
	}
	if n := ns.count(id, journal.RunCreated); n != 1 {
		t.Fatalf("a start the key sent to the run made %d created notices, want 1", n)
	}
	r.eventually("the run waiting", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if n := ns.count(id, journal.RunCancelled); n != 1 {
		t.Fatalf("cancel of a waiting run made %d cancelled notices, want 1", n)
	}
	if o := ns.first(id, journal.RunCancelled); o.Generation != 1 || o.Attempt != 1 || o.Instance == "" {
		t.Fatalf("the cancel notice does not name its generation and attempt: %+v", o)
	}
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil && !errors.Is(err, workflow.ErrRunEnded) {
		t.Fatal(err)
	}
	if n := ns.count(id, journal.RunCancelled); n != 1 {
		t.Fatalf("a cancel of a cancelled run made %d cancelled notices, want 1", n)
	}
}

// Resume and Reset of a failed run each tell the observers it is queued
// again; ResetAt of a run that moved on changes nothing and tells nothing.
func TestResumeAndResetNotices(t *testing.T) {
	var ns notices
	r := newRig(t, engine.Observe(ns.observe))
	var broken atomic.Bool
	broken.Store(true)
	fl := workflow.Define("nt-fail", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "work", func(context.Context) (out, error) {
			if broken.Load() {
				return out{}, errors.New("upstream down")
			}
			return out{N: 1}, nil
		})
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	id := h.Ref().ID
	failed := func(n int) {
		t.Helper()
		r.eventually("the run failed", func() bool { return ns.count(id, journal.RunFailed) == n })
	}
	failed(1)
	if err := r.eng.Resume(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	failed(2)
	if n := ns.count(id, journal.RunQueued); n != 1 {
		t.Fatalf("resume made %d queued notices, want 1", n)
	}
	row, err := r.eng.Get(r.ctx, h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	stale := engine.RunAt{Attempt: row.Attempt + 1}
	if err := r.eng.ResetAt(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}, stale); !errors.Is(err, engine.ErrMovedOn) {
		t.Fatalf("ResetAt at a later attempt: %v, want ErrMovedOn", err)
	}
	if s := r.status(h.Ref()); s != journal.RunFailed || ns.count(id, journal.RunQueued) != 1 {
		t.Fatalf("a refused ResetAt left the run %s with %d queued notices", s, ns.count(id, journal.RunQueued))
	}
	broken.Store(false)
	if err := r.eng.ResetAt(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}, engine.RunAt{Attempt: row.Attempt}); err != nil {
		t.Fatal(err)
	}
	if o, err := h.Result(r.ctx); err != nil || o.N != 1 {
		t.Fatalf("after the reset: %v %v", o, err)
	}
	if n := ns.count(id, journal.RunQueued); n != 2 {
		t.Fatalf("resume and reset made %d queued notices, want 2", n)
	}
}

// An observer that panics on a start's notice leaves the start done and the
// engine working; the panic is logged.
func TestCreatedNoticePanicLogged(t *testing.T) {
	obs := func(o journal.Observed) {
		if o.Status == journal.RunCreated {
			panic("observer broke")
		}
	}
	r := newRig(t, engine.Observe(obs))
	var n atomic.Int32
	fl := plain("nt-panic", &n)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if o, err := h.Result(r.ctx); err != nil || o.N != 1 {
		t.Fatalf("result %v %v", o, err)
	}
	if !strings.Contains(r.log.String(), "observer panicked") {
		t.Fatalf("no panic line in the log:\n%s", r.log.String())
	}
}

// An Observer sees errors only in their saved form. A decoder's
// failure quotes the payload; the save leaves that text out, and so
// must every notice an Observer gets, since an Observer may send it on (an
// error reporter). The stored row holds the same text, whether the decode
// failed in the pass or before it, at the admission of a flow with a limit.
func TestObserverSeesNoPayloadText(t *testing.T) {
	sealed := sealingCodec(t)
	for name, c := range map[string]journal.Codec{"plain": codec.JSON(), "sealed": sealed} {
		t.Run(name+" in the pass", func(t *testing.T) { payloadTextStaysIn(t, c, false) })
		t.Run(name+" at admission", func(t *testing.T) { payloadTextStaysIn(t, c, true) })
	}
}

func sealingCodec(t *testing.T) journal.Codec {
	key := func(id string, b byte) codec.Key {
		return codec.Key{ID: id, Secret: []byte(strings.Repeat(string(b), 32))}
	}
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: []codec.Key{key("s1", 1)}, Hash: []codec.Key{key("h1", 9)}})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func payloadTextStaysIn(t *testing.T, c journal.Codec, limited bool) {
	const secret = "12 May 1980"
	var mu sync.Mutex
	var seen []journal.Observed
	obs := func(o journal.Observed) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, o)
	}
	r := newRig(t, engine.Codec(c), engine.Observe(obs))
	type was struct{ Born string }
	type now struct{ Born time.Time }
	started := workflow.Define("sec", func(ctx workflow.Ctx, in was) (int, error) { return 1, nil })
	runs := workflow.Define("sec", func(ctx workflow.Ctx, in now) (int, error) { return 1, nil })
	if limited {
		runs = runs.LimitBy(1, func(now) string { return "k" })
	}
	r.worker(r.eng, []workflow.Definition{runs})
	h, err := started.Start(r.ctx, r.engine(engine.Codec(c)), was{Born: secret}) // an engine that has not registered runs
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the run to stop", func() bool {
		s := r.status(h.Ref())
		return s == journal.RunChanged || s == journal.RunFailed
	})
	r.idle(r.eng)
	row, err := r.eng.Get(r.ctx, h.Ref())
	if err != nil || row.Err == nil {
		t.Fatalf("the row keeps no error: %+v, %v", row.Err, err)
	}
	if strings.Contains(row.Err.Msg, secret) {
		t.Errorf("the payload was saved in plain: %s", row.Err.Msg)
	}
	mu.Lock()
	defer mu.Unlock()
	withErr := 0
	for _, o := range seen {
		if o.Err != nil {
			withErr++
			if o.Status == journal.RunChanged && !errors.Is(o.Err, workflow.ErrChanged) {
				t.Errorf("the saved form lost its code: %v", o.Err)
			}
			if strings.Contains(o.Err.Error(), secret) {
				t.Errorf("an Observer got the payload in a %s notice: %v", o.Status, o.Err)
			}
		}
		b, _ := json.Marshal(o.Record)
		if strings.Contains(string(b), secret) {
			t.Errorf("an Observer got the payload in a record: %s", b)
		}
	}
	if withErr == 0 {
		t.Fatalf("no notice carried an error: %+v", seen)
	}
}
