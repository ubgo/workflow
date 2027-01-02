package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var (
	csPaid = workflow.NewSignal[string]("paid")
	csStop = workflow.NewSignal[string]("stop")
)

// signals are the status of a run and the keys of the signals saved for it.
func (r *rig) signals(ref workflow.RunRef) (workflow.RunStatus, []string) {
	r.t.Helper()
	v, err := history.Read(r.ctx, r.be, ref)
	if err != nil {
		r.t.Fatal(err)
	}
	var keys []string
	for _, rec := range v.Records {
		if rec.Kind == journal.KindSignal {
			keys = append(keys, rec.Key)
		}
	}
	return v.Status, keys
}

// csFlow is a body of flow cs that accepts the signals.
func csFlow(version int, signals ...workflow.Named) workflow.Definition {
	return workflow.Define("cs", func(workflow.Ctx, in) (out, error) { return out{}, nil }, workflow.Version(version), workflow.Accepts(signals...))
}

// A program that only has a Ref learns at its start that no live worker takes a
// signal it sends. What nobody can know is a line in the log, and no refusal.
func TestCheckSends(t *testing.T) {
	ref := workflow.Ref[in, out]("cs", workflow.Accepts(csPaid, csStop))
	old := func(v int) backend.ServedVersion { return backend.ServedVersion{Version: v} } // a release that did not say
	says := func(v int, signals ...string) backend.ServedVersion {
		return backend.ServedVersion{Version: v, Accepts: append([]string{}, signals...)}
	}
	for name, c := range map[string]struct {
		nodes [][]backend.ServedVersion
		ref   workflow.Definition
		no    []string // the error says each; none: no error
		log   string
	}{
		"the workers take both":           {[][]backend.ServedVersion{{says(1, "paid", "stop")}}, ref, nil, ""},
		"no worker takes one":             {[][]backend.ServedVersion{{says(1)}, {says(1), says(3, "paid")}}, ref, []string{"flow cs, signal stop", "[1 3]"}, `"signal":"paid","versions":[1]`},
		"no worker takes any":             {[][]backend.ServedVersion{{says(2)}}, ref, []string{"signal paid", "signal stop", "[2]"}, ""},
		"one version beside another does": {[][]backend.ServedVersion{{says(1, "paid")}, {says(2, "paid", "stop")}}, ref, nil, `"signal":"stop","versions":[1]`},
		"the version that takes over does": {[][]backend.ServedVersion{{{Version: 2, UpgradeFrom: 1, Accepts: []string{"paid", "stop"}}}},
			workflow.Ref[in, out]("cs", workflow.Version(1), workflow.Accepts(csStop)), nil, ""},
		"a worker does not say":      {[][]backend.ServedVersion{{says(2, "paid")}, {old(1)}}, ref, nil, "does not say what it accepts"},
		"no live worker":             {nil, ref, nil, "no live worker serves the flow"},
		"the Ref lists no signal":    {[][]backend.ServedVersion{{says(1)}}, workflow.Ref[in, out]("cs"), nil, ""},
		"another flow's worker does": {[][]backend.ServedVersion{{says(1, "paid", "stop")}}, workflow.Ref[in, out]("cs-other", workflow.Accepts(csPaid)), nil, "no live worker serves the flow"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t, engine.StartOnly())
			for i, vs := range c.nodes {
				req := backend.ClaimRequest{Node: string(rune('a' + i)), Lease: time.Minute, LiveWithin: time.Minute, Flows: map[string]backend.ServedFlow{"cs": {Versions: vs}}}
				if _, _, err := r.be.Claim(r.ctx, req); err != nil {
					t.Fatal(err)
				}
			}
			err := r.eng.CheckSends(r.ctx, c.ref)
			if errors.Is(err, workflow.ErrUnknownSignal) != (c.no != nil) || c.no == nil && err != nil {
				t.Fatalf("%v, refused must be %v", err, c.no != nil)
			}
			for _, want := range c.no {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%q does not say %q", err, want)
				}
			}
			if got := r.log.String(); c.log == "" && got != "" || !strings.Contains(got, c.log) {
				t.Errorf("the log is %q, want %q", got, c.log)
			}
			r.fk.Advance(2 * time.Minute) // the workers are gone: what they accepted refuses nobody
			if err := r.eng.CheckSends(r.ctx, c.ref); err != nil {
				t.Errorf("with no live worker: %v", err)
			}
		})
	}
}

// A real worker says what its bodies accept, a body registered with the asking
// engine counts, and what cannot be asked is an error.
func TestCheckSendsOfARealWorker(t *testing.T) {
	r := newFakeRig(t)
	web := r.engine(engine.StartOnly())
	ref := workflow.Ref[in, out]("cs", workflow.Accepts(csStop))
	r.worker(r.eng, []workflow.Definition{csFlow(1, csPaid)})
	r.idle(r.eng)
	if err := web.CheckSends(r.ctx, workflow.Ref[in, out]("cs", workflow.Accepts(csPaid)), ref); !errors.Is(err, workflow.ErrUnknownSignal) || strings.Contains(err.Error(), "paid") {
		t.Errorf("a signal version 1 does not accept: %v", err)
	}
	own := r.engine()
	if err := own.Worker().Register(csFlow(2, csPaid, csStop)); err != nil {
		t.Fatal(err)
	}
	if err := own.CheckSends(r.ctx, ref); err != nil {
		t.Errorf("a body of the engine's own accepts it: %v", err)
	}
	next := r.engine()
	r.worker(next, []workflow.Definition{csFlow(2, csPaid, csStop)})
	r.idle(next)
	if err := web.CheckSends(r.ctx, ref); err != nil {
		t.Errorf("a worker with the new body runs: %v", err)
	}
	if err := web.CheckSends(r.ctx, workflow.Ref[in, out]("bad name", workflow.Accepts(csStop))); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a Ref with a mistake: %v, want ErrMisuse", err)
	}
	bare := engine.New(struct{ backend.Backend }{memory.New()}, engine.Logger(nil))
	if err := bare.CheckSends(r.ctx, ref); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("a backend without versions: %v, want ErrUnsupported", err)
	}
}

// Maria is asked to approve build 1 of the api. Somebody cancels it, and build
// 2 starts under the same key. Her late yes, sent by the key, must not approve
// build 2, which she never saw.
func TestALateYesDoesNotApproveTheNextBuild(t *testing.T) {
	approve := workflow.NewSignal[string]("approve")
	deploy := workflow.Define("deploy", func(ctx workflow.Ctx, build string) (string, error) {
		who, err := workflow.Wait(ctx, "approve", approve)
		return build + " approved by " + who, err
	}, workflow.Accepts(approve))
	r := newRig(t)
	r.worker(r.eng, defs(deploy))
	start := func(build string, opts ...workflow.StartOption) workflow.Handle[string] {
		t.Helper()
		h, err := deploy.Start(r.ctx, r.eng, build, opts...)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	yes := func(to workflow.RunRef) error { return workflow.Send(r.ctx, r.eng, to, approve, "maria") }

	one := start("build 1", workflow.Key("api"))
	if err := one.Cancel(r.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := one.Result(r.ctx); !errors.Is(err, workflow.ErrCancelled) {
		t.Fatal(err)
	}
	two := start("build 2", workflow.Key("api"))

	err := yes(deploy.Key("api"))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "the run's id") || !strings.Contains(err.Error(), "KeepKey") {
		t.Errorf("a yes by a key that is not kept: %v", err)
	}
	if err := yes(one.Ref()); !errors.Is(err, workflow.ErrRunEnded) {
		t.Errorf("a yes to build 1: %v", err)
	}
	r.idle(r.eng)
	if status, kept := r.signals(two.Ref()); status != workflow.StatusWaiting || len(kept) != 0 {
		t.Errorf("build 2 is %s with the signals %v, want it waiting with none", status, kept)
	}
	if err := yes(two.Ref()); err != nil {
		t.Fatal(err)
	}
	if out, err := two.Result(r.ctx); out != "build 2 approved by maria" || err != nil {
		t.Error(out, err)
	}

	kept := start("build 3", workflow.Key("web"), workflow.KeepKey())
	if err := yes(deploy.Key("web")); err != nil {
		t.Fatal(err)
	}
	if out, err := kept.Result(r.ctx); out != "build 3 approved by maria" || err != nil {
		t.Error(out, err)
	}
	if err := yes(deploy.Key("web")); !errors.Is(err, workflow.ErrRunEnded) {
		t.Errorf("a yes by a kept key after the end: %v", err)
	}
}

// One rule for every operation that acts on a run or waits for it. A look by
// key is allowed and names the run it found.
func TestAnUnkeptKeyNamesNoRunToActOn(t *testing.T) {
	never := workflow.NewSignal[int]("never")
	fl := workflow.Define("stays", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", never) }, workflow.Accepts(never))
	r := newRig(t)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, 1, workflow.Key("k"))
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	key := fl.Key("k")
	for what, err := range map[string]error{
		"send":     workflow.Send(r.ctx, r.eng, key, never, 1),
		"cancel":   r.eng.Cancel(r.ctx, key),
		"resume":   r.eng.Resume(r.ctx, key),
		"reset":    r.eng.Reset(r.ctx, key, journal.ResetRequest{From: "~start"}),
		"reset at": r.eng.ResetAt(r.ctx, key, journal.ResetRequest{From: "~start"}, engine.RunAt{}),
		"move":     r.eng.Move(r.ctx, key, 1),
		"wait":     second(r.eng.Wait(r.ctx, key)),
		"plan":     second(r.eng.PlanReset(r.ctx, key, journal.ResetRequest{From: "~start"})),
	} {
		if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "not kept") {
			t.Errorf("%s by a key that is not kept: %v", what, err)
		}
	}
	info, err := r.eng.Info(r.ctx, key)
	if err != nil || info.Ref.ID != h.Ref().ID || info.Status != workflow.StatusWaiting || info.Attempt != 1 {
		t.Fatalf("%+v, %v", info, err)
	}
	// A typed handle made from a key keeps to the run it finds first.
	byKey := fl.Attach(r.eng, key)
	if _, err := byKey.Info(r.ctx); err != nil {
		t.Fatal(err)
	}
	if err := workflow.Send(r.ctx, r.eng, info.Ref, never, 7); err != nil {
		t.Fatal(err)
	}
	if out, err := byKey.Result(r.ctx); out != 7 || err != nil {
		t.Error(out, err)
	}
}

// Once the history of a run is pruned its kept key still names it: whoever acts
// on it learns that the run is over, not that the key was not kept.
func TestAKeptKeyOfAPrunedRun(t *testing.T) {
	never := workflow.NewSignal[int]("never")
	fl := workflow.Define("short", func(workflow.Ctx, int) (int, error) { return 7, nil }, workflow.Accepts(never))
	r := newRig(t)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, 1, workflow.Key("k"), workflow.KeepKey())
	if err != nil {
		t.Fatal(err)
	}
	if out, err := h.Result(r.ctx); out != 7 || err != nil {
		t.Fatal(out, err)
	}
	if n, err := r.eng.Prune(r.ctx, time.Now().Add(time.Hour), 10); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	key := fl.Key("k")
	for what, err := range map[string]error{
		"send":   workflow.Send(r.ctx, r.eng, key, never, 1),
		"cancel": r.eng.Cancel(r.ctx, key),
		"wait":   second(r.eng.Wait(r.ctx, key)),
		"handle": second(fl.Attach(r.eng, key).Result(r.ctx)),
	} {
		if !errors.Is(err, workflow.ErrRunEnded) || !strings.Contains(err.Error(), "pruned") {
			t.Errorf("%s: %v", what, err)
		}
	}
}

func second[T any](_ T, err error) error { return err }

// The names and delivery ids the library sends its own ends under are nobody
// else's, on an engine that knows the flow and on one that does not: a sender
// who used one could end a wait for a child, or have its real end dropped.
func TestTheLibrarysOwnNamesAreRefused(t *testing.T) {
	yes := workflow.NewSignal[bool]("yes")
	fl := workflow.Define("asks", func(ctx workflow.Ctx, _ int) (bool, error) { return workflow.Wait(ctx, "yes", yes) }, workflow.Accepts(yes))
	r := newRig(t)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	at := journal.Address{Instance: "i_1", Attempt: 1, Key: "kid#0"}
	for who, eng := range map[string]*engine.Engine{"with the body": r.eng, "start only": engine.New(r.be, engine.StartOnly())} {
		bad := []workflow.Delivery{{Signal: "yes", ID: at.DoneDelivery()}, {Signal: "yes", ID: at.String() + "~end/r_1/i_2@a1"}}
		for _, name := range []string{at.EndSignal(), at.GroupSignal(), at.EndedSignal(), "~in/yes#0", "~"} {
			bad = append(bad, workflow.Delivery{Signal: name})
		}
		for _, d := range bad {
			d.Payload = []byte("true")
			if err := eng.Deliver(r.ctx, h.Ref(), d); !errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("%s: signal %q, delivery id %q: %v", who, d.Signal, d.ID, err)
			}
			if _, err := eng.Start(r.ctx, workflow.StartRequest{Flow: "asks", Input: []byte("1"), Signal: &d}); !errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("%s: a start with signal %q, delivery id %q: %v", who, d.Signal, d.ID, err)
			}
		}
	}
	if status, kept := r.signals(h.Ref()); status != workflow.StatusWaiting || len(kept) != 0 {
		t.Errorf("the run is %s with the signals %v, want it waiting with none", status, kept)
	}
}

// A Send made inside a call gets a delivery id made from the call, which also
// holds "~": it arrives.
func TestASendInsideACallArrives(t *testing.T) {
	yes := workflow.NewSignal[bool]("yes")
	r := newRig(t)
	asks := workflow.Define("asks", func(ctx workflow.Ctx, _ int) (bool, error) { return workflow.Wait(ctx, "yes", yes) }, workflow.Accepts(yes))
	says := workflow.Define("says", func(ctx workflow.Ctx, to workflow.RunID) (bool, error) {
		return workflow.Run(ctx, "say", func(c context.Context) (bool, error) {
			return true, workflow.Send(c, r.eng, workflow.RunRef{ID: to}, yes, true)
		})
	})
	r.worker(r.eng, defs(asks, says))
	h, err := asks.Start(r.ctx, r.eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if _, err := says.Start(r.ctx, r.eng, h.Ref().ID); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if ok, err := h.Result(r.ctx); !ok || err != nil {
		t.Error(ok, err)
	}
	v, err := history.Read(r.ctx, r.eng.Backend(), h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	made := false
	for _, rec := range v.Records {
		made = made || rec.Kind == journal.KindSignal && strings.Contains(rec.DeliveryID, "~")
	}
	if !made {
		t.Errorf("no signal with a delivery id made from the call: %+v", v.Records)
	}
}

// A run is kept on version 1 while version 2, which asks under another name, is
// registered beside it: what it is sent is checked against version 1.
func TestASignalIsCheckedAgainstTheRunsOwnVersion(t *testing.T) {
	old, now := workflow.NewSignal[bool]("approval"), workflow.NewSignal[bool]("approved")
	flow := func(s workflow.Signal[bool], opts ...workflow.DefineOption) workflow.Flow[int, bool] {
		return workflow.Define("order", func(ctx workflow.Ctx, _ int) (bool, error) { return workflow.Wait(ctx, "ok", s) }, append(opts, workflow.Accepts(s))...)
	}
	v1, v2 := flow(old), flow(now, workflow.Version(2))
	r := newRig(t)
	first := engine.New(r.be)
	r.worker(first, defs(v1))
	h, err := v1.Start(r.ctx, first, 1)
	if err != nil {
		t.Fatal(err)
	}
	r.idle(first)
	r.worker(r.eng, defs(v1, v2))
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), now, true); !errors.Is(err, workflow.ErrUnknownSignal) {
		t.Errorf("version 2's name to a run on version 1: %v", err)
	}
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), old, true); err != nil {
		t.Errorf("version 1's name: %v", err)
	}
	r.idle(r.eng)
	if info, err := h.Info(r.ctx); err != nil || info.Status != workflow.StatusDone {
		t.Errorf("%+v, %v", info, err)
	}
}

// A signal sent to a run that stands as failed is kept, and the flow reads it when the run
// goes on after a reset: the way for a wish that must not be lost meanwhile.
func TestASignalToAFailedRunIsKept(t *testing.T) {
	r := newRig(t)
	var up atomic.Bool
	fl := workflow.Define("kept", func(ctx workflow.Ctx, _ in) (string, error) {
		if _, err := workflow.Run(ctx, "book", func(context.Context) (int, error) {
			if !up.Load() {
				return 0, errors.New("the airline is down")
			}
			return 1, nil
		}); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "stop", csStop)
	}, workflow.Accepts(csStop))
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err == nil {
		t.Fatal("setting: the run did not fail")
	}
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), csStop, "the customer cancels"); err != nil {
		t.Fatal(err)
	}
	up.Store(true)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "book#0"}); err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); err != nil || got != "the customer cancels" {
		t.Errorf("the mended run read %q, %v", got, err)
	}
}
