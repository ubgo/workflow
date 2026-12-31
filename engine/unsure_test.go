package engine_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// gaveBacks keeps the give-backs a backend was sent.
type gaveBacks struct {
	backend.Backend
	sent chan journal.Settlement
}

func (g gaveBacks) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	if set.Abandon {
		g.sent <- set
	}
	return g.Backend.Settle(ctx, l, set)
}

// A worker that gives a job back after its body began says so, also when the
// body read its key: exactly one of BodyKeyed and BodyUnsure.
func TestAStoppedWorkerSaysWhatBodyItLeft(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		r := newRig(t)
		be := gaveBacks{r.be, make(chan journal.Settlement, 8)}
		entered := make(chan struct{}, 8)
		job := workflow.Define("left", func(ctx workflow.Ctx, _ string) (string, error) {
			if keyed {
				workflow.CallKey(ctx)
			}
			entered <- struct{}{}
			<-ctx.Done()
			return "", ctx.Err()
		})
		eng := engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.GiveBackDelay(time.Hour), engine.Grace(50*time.Millisecond))
		w := eng.Worker()
		if err := w.Register(job); err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(r.ctx)
		done := make(chan error, 1)
		go func() { done <- w.Start(ctx) }()
		if _, err := job.Start(r.ctx, eng, "x"); err != nil {
			t.Fatal(err)
		}
		recv(t, entered, "the body")
		stop()
		set := recv(t, be.sent, "the give-back")
		_ = stopped(t, done)
		if set.BodyKeyed != keyed || set.BodyUnsure == keyed || set.Unbegun {
			t.Errorf("it read its key %v: %+v", keyed, set)
		}
	}
}

// A job starts an order and its worker dies; the next try says a definite no.
// The operator resets the job: the start must go out under its old key.
// (A start again by a parent's call keeps it: journal/children.go:100.)
func TestAResetOfAnUnsureJobStartsTwice(t *testing.T) {
	r := newFakeRig(t)
	ship := workflow.Define("rv-ship", func(ctx workflow.Ctx, v in) (out, error) { return out{}, nil })
	var tries atomic.Int32
	job := workflow.Define("rv-job", func(ctx workflow.Ctx, v in) (out, error) {
		if tries.Add(1) == 2 {
			return out{}, workflow.Permanent(errors.New("the order is locked"))
		}
		_, err := ship.Start(ctx, r.eng, v)
		return out{}, err
	})
	h, err := job.Start(r.ctx, r.eng, in{ID: "j"})
	if err != nil {
		t.Fatal(err)
	}
	cs, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "dies", Max: 5, Lease: time.Minute, LiveWithin: time.Hour, Holds: []string{"codec:json"},
		Flows: map[string]backend.ServedFlow{"rv-job": {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(cs) != 1 {
		t.Fatalf("%v %v", cs, err)
	}
	res := job.Pass(r.ctx, journal.PassRequest{Run: cs[0].Row.ID, Pass: "p", Lease: cs[0].Lease, Journal: r.be, Begun: cs[0].Begun, Now: epoch}) // and the worker dies: no settle
	t.Logf("the dead worker's pass: %v %v", res.End, res.Err)
	if n := len(r.runsOf("rv-ship")); n != 1 {
		t.Fatalf("%d shipments after try 1", n)
	}
	r.fk.Advance(2 * time.Minute)
	r.worker(r.eng, defs(job, ship))
	_, err = h.Result(r.ctx)
	v, _ := r.be.View(r.ctx, h.Ref().ID)
	t.Logf("try 2: %v; body end %q", err, v.BodyEnd)
	if v.BodyEnd != journal.BodyUnknown {
		t.Fatalf("the store calls the body %q, want unknown", v.BodyEnd)
	}
	p, err := r.eng.PlanReset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromBody})
	t.Logf("plan: %+v %v", p, err)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromBody}); err != nil {
		t.Fatal(err)
	}
	_, err = h.Result(r.ctx)
	if n := len(r.runsOf("rv-ship")); n != 1 {
		t.Errorf("the job's reset shipped twice (%d runs, tries %d, %v): the key of a body that may have acted was raised", n, tries.Load(), err)
	}
}

// A refund flow that no worker ever began: its whole-run timeout passed while
// no worker served it. It sent nothing, so the refund is a definite no.
func TestAChildNeverBegunSentNothing(t *testing.T) {
	r := newFakeRig(t)
	card := &keyedCard{charges: map[string]int{}}
	var began atomic.Int32
	refund := workflow.Define("rv-refund", func(ctx workflow.Ctx, v in) (out, error) {
		began.Add(1)
		return out{}, nil
	}, workflow.Timeout(time.Hour))
	order := workflow.Define("rv-order", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "charge", card, v); err != nil {
			return out{}, err
		}
		ref, _ := workflow.LastCall(ctx)
		_, err := workflow.Run(ctx, "courier", func(context.Context) (out, error) { return out{}, workflow.Permanent(errors.New("no courier")) })
		_, _ = workflow.Call(workflow.Compensating(ctx, ref), "refund", refund, v)
		return out{}, err
	})
	r.worker(r.eng, defs(order))
	h, err := order.Start(r.ctx, r.eng, in{ID: "o"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the refund to be started", func() bool { return len(r.runsOf("rv-refund")) == 1 })
	r.idle(r.eng) // the order is parked: its own lease does not run out
	r.fk.Advance(2 * time.Hour)
	r.worker(r.eng, defs(refund))
	_, err = h.Result(r.ctx)
	v, _ := r.be.View(r.ctx, r.runsOf("rv-refund")[0].ID)
	t.Logf("order: %v; refund run %s, began %d, body end %q, stands %+v", err, v.Status, began.Load(), v.BodyEnd, v.Stands())
	if began.Load() != 0 {
		t.Fatal("the refund began")
	}
	if len(v.Stands()) != 0 {
		t.Errorf("a run whose worker never began a pass sent nothing, and is said to stand")
	}
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "courier#0"}); err != nil {
		t.Errorf("the reset asks about a refund that never began: %v", err)
	}
}

// The same for a run whose claim was refused by a full limit, and that was
// cancelled while it waited for its slot.
func TestARunRefusedByALimitThenCancelled(t *testing.T) {
	r := newFakeRig(t)
	id := journal.NewRunID()
	nr := backend.NewRun{ID: id, Flow: "f", Instance: journal.NewInstanceID(), Version: 1, Input: []byte(`{}`), InputFP: "sha256:x", Codec: "json", KeyHash: "sha256"}
	other := nr
	other.ID, other.Instance = journal.NewRunID(), journal.NewInstanceID()
	if _, err := r.be.Create(r.ctx, nr, other); err != nil {
		t.Fatal(err)
	}
	cs, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n", Max: 5, Lease: time.Minute, LiveWithin: time.Hour, Holds: []string{"codec:json"},
		Flows: map[string]backend.ServedFlow{"f": {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(cs) != 2 {
		t.Fatal(cs, err)
	}
	key := []journal.LimitKey{{Key: "one", Max: 1}}
	for _, c := range cs {
		ok, _, err := r.be.Admit(r.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: key})
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			continue
		}
		if _, err := r.be.Cancel(r.ctx, c.Row.ID); err != nil {
			t.Fatal(err)
		}
		v, _ := r.be.View(r.ctx, c.Row.ID)
		if s := v.Stands(); v.Status != journal.RunCancelled || len(s) != 0 {
			t.Errorf("%s, no pass ever began, and it is said to stand: %+v", v.Status, s)
		}
	}
}

type slowRefund struct{ f func() (out, error) }

func (slowRefund) Name() string                           { return "rv.refund" }
func (slowRefund) Keyed() bool                            { return true }
func (s slowRefund) Run(context.Context, in) (out, error) { return s.f() }

// A run of RunInline has no lease that ends, so no claim may end it.
func TestAClaimLeavesAnInlineRunAlone(t *testing.T) {
	r := newFakeRig(t)
	in := r.be.Inline()
	bg, err := in.Begin(r.ctx, journal.BeginRequest{Run: "i", Flow: "f", Version: 1, Input: []byte(`{}`), InputFP: "x", Now: epoch, Inline: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.be.Cancel(r.ctx, "i"); err != nil {
		t.Fatal(err)
	}
	for _, flow := range []string{"other", "f"} {
		r.fk.Advance(time.Hour)
		cs, ch, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n", Max: 5, Lease: time.Minute, LiveWithin: time.Hour, Holds: []string{"codec:json"},
			Flows: map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: 1}}}}})
		if err != nil {
			t.Fatal(err)
		}
		v, _ := r.be.View(r.ctx, "i")
		if v.Status != journal.RunRunning || len(cs)+len(ch) != 0 {
			t.Errorf("a claim that serves %q: the inline run is %s, handed out %d, changes %+v", flow, v.Status, len(cs), ch)
		}
	}
	_ = bg
}

// Design 6.2: "RunRow holds ... BodyUnsure".
func TestTheRunRowSaysBodyUnsure(t *testing.T) {
	if _, ok := reflect.TypeFor[backend.RunRow]().FieldByName("BodyUnsure"); !ok {
		t.Error("RunRow has BodyDefinite and no BodyUnsure: a job that may have acted reads as a definite no")
	}
}

// A run that its worker gave back is cancelled before anybody takes it again.
// What stands of it is what its body did, and that is what the give-back said:
// nothing when the body never began, and it may have acted when it did.
func TestAGiveBackSaysWhetherTheBodyBegan(t *testing.T) {
	for _, began := range []bool{false, true} {
		t.Run(map[bool]string{false: "an observer panicked first", true: "its worker was stopped in the body"}[began], func(t *testing.T) {
			r := newRig(t)
			entered, told := make(chan struct{}), make(chan struct{})
			var once sync.Once
			job := workflow.Define("rv-back", func(ctx workflow.Ctx, v in) (out, error) {
				workflow.CallKey(ctx)
				once.Do(func() { close(entered) })
				<-ctx.Done()
				return out{}, ctx.Err()
			})
			r.eng = engine.New(r.be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.GiveBackDelay(time.Hour), engine.Grace(50*time.Millisecond), engine.Observe(func(o journal.Observed) {
				if !began && o.Status == journal.RunRunning {
					defer once.Do(func() { close(told) })
					panic("a broken observer")
				}
			}))
			w := r.eng.Worker()
			if err := w.Register(job); err != nil {
				t.Fatal(err)
			}
			ctx, stop := context.WithCancel(r.ctx)
			done := make(chan error, 1)
			go func() { done <- w.Start(ctx) }()
			h, err := job.Start(r.ctx, r.eng, in{ID: "j"})
			if err != nil {
				t.Fatal(err)
			}
			if began {
				recv(t, entered, "the body")
			} else {
				recv(t, told, "the notice")
			}
			stop()
			_ = stopped(t, done)
			if _, err := r.be.Cancel(r.ctx, h.Ref().ID); err != nil {
				t.Fatal(err)
			}
			v, err := r.be.View(r.ctx, h.Ref().ID)
			if err != nil {
				t.Fatal(err)
			}
			if v.Status != journal.RunCancelled || (len(v.Stands()) > 0) != began {
				t.Errorf("%s; its body began %v, and what may stand is %+v", v.Status, began, v.Stands())
			}
		})
	}
}

// A refund is under way when the order is reset: whatever becomes of it, the
// payment is not made again. The refusal says that its run still acts, and once
// it ended, what to look up; a new order ships.
func TestAResetWhileTheRefundIsInFlight(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(fmt.Sprint("cancelled ", cancel), func(t *testing.T) { refundInFlight(t, cancel) })
	}
}

func refundInFlight(t *testing.T, cancel bool) {
	r := newRig(t)
	card := &keyedCard{charges: map[string]int{}}
	entered, release := make(chan struct{}), make(chan struct{})
	var phase, shipped atomic.Int32
	slow := workflow.Define("rv-pay", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "charge", card, v); err != nil {
			return out{}, err
		}
		if phase.Load() == 1 {
			return out{N: 100}, nil // the address is right now
		}
		ref, _ := workflow.LastCall(ctx)
		_, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", slowRefund{func() (out, error) {
			close(entered)
			hold(t, release)
			return out{}, errors.New("reply lost")
		}}, v)
		return out{}, err
	})
	order := workflow.Define("rv-order", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Call(ctx, "pay", slow, v, workflow.Timeout(50*time.Millisecond)); err != nil {
			return out{}, err
		}
		return workflow.Run(ctx, "ship", func(context.Context) (out, error) { shipped.Add(1); return out{}, nil })
	})
	r.worker(r.eng, defs(slow, order))
	h, err := order.Start(r.ctx, r.eng, in{ID: "o"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the refund")
	_, err = h.Result(r.ctx)
	t.Logf("the order: %v", err)
	phase.Store(1)
	refused := func(when string, states ...journal.EffectState) *journal.ForwardError {
		t.Helper()
		var no *journal.ForwardError
		if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0"}); !errors.As(err, &no) || !errors.Is(err, workflow.ErrMisuse) {
			t.Fatalf("%s: %v", when, err)
		}
		var got []journal.EffectState
		for _, e := range no.Effects {
			got = append(got, e.State)
		}
		if !slices.Equal(got, states) {
			t.Fatalf("%s: the list is %v, want %v", when, no.Effects, states)
		}
		return no
	}
	pay := refused("while the refund is under way", journal.EffectRuns, journal.EffectMayBeGivenBack).Effects[0]
	ref := workflow.RunRef{Flow: "rv-pay", ID: pay.Run}
	if cancel {
		if err := r.eng.Cancel(r.ctx, ref); err != nil && !errors.Is(err, workflow.ErrRunEnded) {
			t.Fatal(err)
		}
	}
	close(release)
	r.eventually("the refund's run ends", func() bool { return r.status(ref).Ended() })
	no := refused("after it ended", journal.EffectMayBeGivenBack)
	if !strings.Contains(no.Error(), "ask the provider what became of pay#0/charge#0") {
		t.Errorf("it does not say what to look up: %v", no)
	}
	again, err := order.Start(r.ctx, r.eng, in{ID: "o2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := again.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if shipped.Load() != 1 || len(card.charges) != 2 {
		t.Errorf("shipped %d times on charges %v, want the new order's own", shipped.Load(), card.charges)
	}
}

// A plain job's body acts, and its worker is stopped: the run is given back,
// and nobody knows what the body did. A later no settles it only when the body
// read its key.
func TestJobStoppedAfterItActed(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		r := newRig(t)
		entered, tries := make(chan struct{}), 0
		job := workflow.Define("job", func(ctx workflow.Ctx, v in) (out, error) {
			if keyed {
				workflow.CallKey(ctx)
			}
			if tries++; tries == 1 {
				close(entered)
				<-ctx.Done()
				return out{}, ctx.Err()
			}
			return out{}, workflow.Permanent(errors.New("no"))
		})
		w := r.eng.Worker()
		if err := w.Register(job); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(r.ctx)
		done := make(chan error, 1)
		go func() { done <- w.Start(ctx) }()
		h, err := job.Start(r.ctx, r.eng, in{ID: "j"})
		if err != nil {
			t.Fatal(err)
		}
		recv(t, entered, "the body")
		cancel()
		_ = stopped(t, done)
		r.worker(r.eng, defs(job))
		if _, err := h.Result(r.ctx); err == nil || tries < 2 { // the worker that stops may take it up once more
			t.Fatalf("the job ended %v after %d passes", err, tries)
		}
		v, err := r.be.View(r.ctx, h.Ref().ID)
		if err != nil {
			t.Fatal(err)
		}
		if s := v.Stands(); (len(s) == 0) != keyed {
			t.Errorf("reads its key %v: %+v may stand", keyed, s)
		}
	}
}
