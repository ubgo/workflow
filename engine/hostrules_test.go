package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/journal"
)

// startNext is what a StartInterceptor is handed.
type startNext = func(context.Context, workflow.StartRequest) (workflow.RunRef, error)

// tenantCodec seals with the run's tenant label.
type tenantCodec struct{ journal.Codec }

func (tenantCodec) Name() string { return "tenant" }

func (c tenantCodec) Marshal(ctx context.Context, i journal.CodecInfo, v any) ([]byte, error) {
	b, err := json.Marshal(v)
	return append([]byte(i.Labels["tenant"]+"|"), b...), err
}

func (c tenantCodec) Unmarshal(ctx context.Context, i journal.CodecInfo, b []byte, v any) error {
	who, rest, _ := strings.Cut(string(b), "|")
	if who != i.Labels["tenant"] {
		return fmt.Errorf("sealed for tenant %q, opened for %q", who, i.Labels["tenant"])
	}
	return json.Unmarshal([]byte(rest), v)
}

func labelTenant(flow string) workflow.StartInterceptor {
	return func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow == flow {
			q.Labels = map[string]string{"tenant": "acme"}
		}
		return next(ctx, q)
	}
}

// A run a schedule's tick writes sends the created notice every start sends.
func TestTickSendsCreatedNotice(t *testing.T) {
	var ns notices
	r := newFakeRig(t, engine.Observe(ns.observe))
	fl := tickFlow("rv-tick")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	r.fk.Advance(time.Minute)
	r.idle(r.eng)
	runs := r.runsOf("rv-tick")
	if len(runs) != 1 {
		t.Fatal(len(runs))
	}
	if ns.count(runs[0].ID, journal.RunCreated) != 1 {
		t.Errorf("no created notice for the tick")
	}
}

// The input of a start, a tick and a child is sealed with the labels the
// interceptors settled, so a codec that picks its key by label opens it.
func TestLabelsAnInterceptorAddsSealTheInput(t *testing.T) {
	t.Run("direct", func(t *testing.T) {
		r := newRig(t, engine.Codec(tenantCodec{}), engine.InterceptStart(labelTenant("rv-d")))
		fl := tickFlow("rv-d")
		r.worker(r.eng, defs(fl))
		h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Result(r.ctx); err != nil {
			t.Error(err)
		}
	})
	t.Run("tick", func(t *testing.T) {
		r := newFakeRig(t, engine.Codec(tenantCodec{}), engine.InterceptStart(labelTenant("rv-t")))
		fl := tickFlow("rv-t")
		r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
		r.idle(r.eng)
		r.fk.Advance(time.Minute)
		r.idle(r.eng)
		run := r.runsOf("rv-t")[0]
		if run.Status != journal.RunDone {
			t.Errorf("tick run is %s: %+v", run.Status, run.Err)
		}
	})
	t.Run("child", func(t *testing.T) {
		r := newRig(t, engine.Codec(tenantCodec{}), engine.InterceptStart(labelTenant("rv-kid")))
		kid := tickFlow("rv-kid")
		par := workflow.Define("rv-par", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "k", kid, v) })
		r.worker(r.eng, defs(kid, par))
		if _, err := par.Start(r.ctx, r.eng, in{ID: "a"}); err != nil {
			t.Fatal(err)
		}
		r.eventually("child stopped", func() bool { rs := r.runsOf("rv-kid"); return len(rs) == 1 && rs[0].Status.Stopped() })
		run := r.runsOf("rv-kid")[0]
		if run.Status != journal.RunDone {
			t.Errorf("child run is %s: %+v", run.Status, run.Err)
		}
	})
}

// A start whose key names the run that fills the limit finds that run, and
// its signal is delivered.
func TestSkipWhenFullLooksAtTheKeyFirst(t *testing.T) {
	r := newRig(t)
	sig := workflow.NewSignal[string]("go")
	fl := workflow.Define("rv-k", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "w", sig)
		return out{N: 1}, err
	}, workflow.Accepts(sig)).LimitBy(1, func(in) string { return "one" }, workflow.SkipWhenFull())
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("k"))
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("waiting", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	h2, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("k"))
	if !errors.Is(err, workflow.ErrExists) || h2.Ref().ID != h.Ref().ID {
		t.Errorf("start again under the key: %v %v, want ErrExists with the run", h2.Ref(), err)
	}
	_, err = fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("k"), workflow.WithSignal(sig, "yes"))
	if !errors.Is(err, workflow.ErrExists) {
		t.Errorf("start with a signal: %v, want ErrExists", err)
	}
	r.eventually("the signal taken", func() bool { return r.status(h.Ref()) == journal.RunDone })
}

// A derived start made again after its first answer was lost finds the run
// the first one made, though that run fills the limit.
func TestDerivedStartAgainUnderSkipWhenFull(t *testing.T) {
	var tries atomic.Int32
	r := newRig(t)
	sig := workflow.NewSignal[string]("go")
	kid := workflow.Define("rv-dk", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "w", sig)
		return out{N: 1}, err
	}, workflow.Accepts(sig)).LimitBy(1, func(in) string { return "one" }, workflow.SkipWhenFull())
	fl := workflow.Define("rv-dp", func(ctx workflow.Ctx, v in) (string, error) {
		return workflow.Run(ctx, "start", func(ctx context.Context) (string, error) {
			h, err := kid.Start(ctx, r.eng, v)
			if tries.Add(1) == 1 {
				return "", errors.New("the network cut the reply")
			}
			if err != nil {
				return "", err
			}
			return string(h.Ref().ID), nil
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}))
	})
	r.worker(r.eng, defs(kid, fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if id, err := h.Result(r.ctx); err != nil || id != string(r.only("rv-dk").ID) {
		t.Errorf("the second try found %q, %v; want the run that the first made", id, err)
	}
}

// A batch full of schedules whose ticks cannot be created leaves the others
// their turn.
func TestFailingSchedulesStarveNoOther(t *testing.T) {
	r := newFakeRig(t)
	dead := tickFlow("a-dead") // no worker serves it
	live := tickFlow("z-live")
	var ss []workflow.ScheduleDef
	for i := range 32 {
		ss = append(ss, workflow.Schedule(dead, fmt.Sprintf("t%02d", i), hourly, in{ID: "x"}))
	}
	ss = append(ss, workflow.Schedule(live, "beat", everyMinute, in{ID: "x"}))
	r.scheduled(r.eng, live, ss...)
	r.idle(r.eng)
	for range 59 {
		r.advance(time.Minute)
	}
	before := len(r.runsOf("z-live"))
	for range 60 {
		r.advance(time.Minute)
	}
	t.Logf("live runs: %d in the first 59 minutes, %d in the next hour", before, len(r.runsOf("z-live"))-before)
	if len(r.runsOf("z-live"))-before < 59 {
		t.Error("starved")
	}
}

// An observer that panics hides no notice from the next one.
func TestObserverPanicHidesNoNotice(t *testing.T) {
	var ns notices
	bad := func(o journal.Observed) {
		if o.Left != "" {
			panic("bad")
		}
	}
	r := newRig(t, engine.Observe(bad), engine.Observe(ns.observe))
	fl := tickFlow("rv-obs")
	r.worker(r.eng, defs(fl))
	h, _ := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if ns.count(h.Ref().ID, journal.RunDone) != 1 {
		t.Errorf("the second observer never saw the end")
	}
}

// A run whose admission a shutdown cut short is due now, not after the
// give-back delay.
func TestStopDuringAdmissionIsDueNow(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("rv-adm").LimitBy(1, func(in) string { return "k" })
	entered := make(chan struct{})
	var once sync.Once
	w := r.eng.Worker(engine.HeldOutside(func(ctx context.Context, _ string) (int, error) {
		once.Do(func() { close(entered) })
		<-ctx.Done()
		return 0, ctx.Err()
	}))
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	r.run(w)
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the step")
	c, cancel := context.WithCancel(r.ctx)
	cancel()
	_ = w.Drain(c)
	var row backend.RunRow
	r.eventually("the run to be given back", func() bool {
		if row, err = r.eng.Get(r.ctx, h.Ref()); err != nil {
			t.Fatal(err)
		}
		return row.Status == journal.RunQueued
	})
	if d := row.DueAt.Sub(r.fk.Now()); d > 0 {
		t.Errorf("a run given back by a shutdown is due in %s, want now", d)
	}
}

// Two workers of one engine that serve different versions of a flow do not
// overwrite each other's record, so the current version stands still.
func TestTwoWorkersOfOneEngineAreTwoNodes(t *testing.T) {
	r, b := newLooksRig(t)
	mk := func(v int) workflow.Definition {
		return workflow.Define("rv-v", func(ctx workflow.Ctx, i in) (out, error) { return out{N: v}, nil }, workflow.Version(v))
	}
	r.worker(r.eng, defs(mk(1)))
	r.worker(r.eng, defs(mk(2)))
	const rounds = 30 // looks of the two together: each says which versions its node serves
	r.eventually("the looks of both workers", func() bool { return b.begun.Load() >= rounds })
	fv, err := versions.Read(r.ctx, r.eng.Backend(), "rv-v")
	if err != nil {
		t.Fatal(err)
	}
	var nodes []string
	for _, n := range fv.Nodes {
		nodes = append(nodes, n.Node)
	}
	if len(nodes) != 2 || nodes[0] == nodes[1] {
		t.Errorf("the nodes %q serve the flow, want the two workers", nodes)
	}
	if len(fv.Log) > 3 {
		t.Errorf("the current version flapped %d times in %d looks", len(fv.Log), rounds)
	}
}

// A poll longer than a minute loses no tick under Skip.
func TestLongPollLosesNoTick(t *testing.T) {
	r := newFakeRig(t)
	eng := r.engine(engine.Poll(5 * time.Minute))
	fl := tickFlow("rv-poll")
	r.scheduled(eng, fl, workflow.Schedule(fl, "beat", cron.Spec{Expr: "7 * * * *"}, in{ID: "x"}, workflow.Misfire(workflow.Skip, 0)))
	r.eng = eng
	r.idle(eng)
	for range 120 {
		r.fk.Advance(time.Minute)
		// what the minute made due is over and the loop waits for its next poll. An
		// Idle would wake it, and the test is about a worker nothing wakes.
		r.eventually("the loop's next poll", func() bool { return r.fk.Pending() == 1 })
		if err := engine.Resting(r.ctx, eng); err != nil {
			t.Fatal(err)
		}
	}
	r.idle(eng)
	if n := len(r.runsOf("rv-poll")); n != 2 {
		t.Errorf("%d of 2 ticks fired", n)
	}
}

// Children of one Spawn share no label map with each other or the parent.
func TestSiblingsShareNoLabels(t *testing.T) {
	ic := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if strings.HasPrefix(q.Flow, "rv-kid") {
			q.Labels["only-"+string(q.Input)] = "yes"
		}
		return next(ctx, q)
	}
	r := newRig(t, engine.InterceptStart(ic))
	kid := workflow.Define("rv-kid", func(ctx workflow.Ctx, v int) (int, error) { return v, nil })
	kid2 := workflow.Define("rv-later", func(ctx workflow.Ctx, v int) (int, error) { return v, nil })
	par := workflow.Define("rv-ip", func(ctx workflow.Ctx, v in) (int, error) {
		g, err := workflow.Spawn(ctx, "s", kid, []int{1, 2})
		if err != nil {
			return 0, err
		}
		if _, err := workflow.Wait(ctx, "d", g.Done()); err != nil {
			return 0, err
		}
		return workflow.Call(ctx, "l", kid2, 3)
	})
	r.worker(r.eng, defs(kid, kid2, par))
	h, err := par.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Labels(map[string]string{"tenant": "acme"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	for _, run := range append(r.runsOf("rv-kid"), append(r.runsOf("rv-later"), r.runsOf("rv-ip")...)...) {
		t.Logf("%s %v", run.Flow, run.Labels)
		if len(run.Labels) > 2 {
			t.Errorf("a label meant for one child is on others: %v", run.Labels)
		}
	}
}

// A Spawn of no items starts nothing. A run that is refused for good after one has left
// nothing, so its parent hears a plain no and may take another way to pay.
func TestASpawnOfNoItemsLeavesNothing(t *testing.T) {
	r := newRig(t)
	kid := workflow.Define("none-kid", func(workflow.Ctx, int) (int, error) { return 0, nil })
	pay := workflow.Define("none-pay", func(ctx workflow.Ctx, _ int) (int, error) {
		g, err := workflow.Spawn(ctx, "parcels", kid, []int{})
		if err != nil {
			return 0, err
		}
		if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
			return 0, err
		}
		return workflow.Run(ctx, "charge", func(context.Context) (int, error) { return 0, workflow.Permanent(errors.New("declined")) })
	})
	order := workflow.Define("none-order", func(ctx workflow.Ctx, _ int) (string, error) {
		_, err := workflow.Call(ctx, "pay", pay, 1)
		return fmt.Sprintf("permanent %v: %v", workflow.IsPermanent(err), err), nil
	})
	r.worker(r.eng, defs(kid, pay, order))
	h, err := order.Start(r.ctx, r.eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	heard, err := h.Result(r.ctx)
	if err != nil || !strings.HasPrefix(heard, "permanent true: ") || !strings.Contains(heard, "declined") {
		t.Errorf("the order heard %q, %v; want the bank's no, permanent", heard, err)
	}
}

// A limit key function that panics fails the run; it never runs in circles.
func TestLimitKeyPanicFailsTheRun(t *testing.T) {
	r := newRig(t, engine.GiveBackDelay(20*time.Millisecond))
	ref := workflow.Ref[in, out]("rv-lp")
	var n atomic.Int32
	fl := tickFlow("rv-lp").LimitBy(1, func(v in) string { n.Add(1); var p *in; return p.ID })
	r.worker(r.eng, defs(fl))
	r.idle(r.eng)
	h, err := ref.Start(r.ctx, r.engine(), in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the run failed", func() bool { return r.status(h.Ref()) == journal.RunFailed })
	if n.Load() != 1 {
		t.Errorf("the key function ran %d times, want 1", n.Load())
	}
}

// Drain returns after a panic inside a claim, be it the store's Claim that panics,
// which the engine catches at that call, or what the worker asks on its way to it.
func TestDrainAfterAPanicInClaim(t *testing.T) {
	for _, method := range []string{"Claim", "Has"} {
		t.Run(method, func(t *testing.T) {
			r := newRig(t)
			f := once(panics)
			be := &hooked{Backend: r.be, before: f.in(method)}
			if method == "Has" {
				var claimed atomic.Bool
				be.before = func(_ context.Context, m string) error {
					if m == "Claim" {
						claimed.Store(true)
					}
					return nil
				}
				be.has = func(c backend.Capability) bool {
					if c == backend.CapQueue && claimed.Load() { // the worker is past its start: its next claim asks
						_ = f.strike(r.ctx, "Has")
					}
					return r.be.Has(c)
				}
			}
			w := r.worker(r.engineOn(be), defs(tickFlow("rv-dp")), engine.Queues("q"))
			r.eventually("the panic", func() bool { return strings.Contains(r.log.String(), "backend broke in "+method) })
			done := make(chan error, 1)
			ctx, cancel := context.WithTimeout(r.ctx, 200*time.Millisecond)
			defer cancel()
			go func() { done <- w.Drain(ctx) }()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("drain: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Error("Drain hangs past its ctx")
			}
		})
	}
}

// A delayed run's whole-run timeout counts from its due time.
func TestTimeoutCountsFromTheDueTime(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("rv-dt", workflow.Timeout(time.Hour))
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.At(epoch.Add(2*time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.advance(2 * time.Hour)
	if s := r.status(h.Ref()); s != journal.RunDone {
		t.Errorf("the run ended %s without running", s)
	}
}
