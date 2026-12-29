package engine_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// replyBank is a provider that keeps its answers by key.
type replyBank struct {
	mu    sync.Mutex
	name  string
	acts  map[string]int // key: how often it was asked
	lose  func(in) bool  // the reply is lost, and nothing happened
	order []string
}

func (c *replyBank) Name() string { return c.name }
func (c *replyBank) Keyed() bool  { return true }
func (c *replyBank) Run(ctx context.Context, v in) (out, error) {
	k, _ := workflow.CallKey(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lose != nil && c.lose(v) {
		return out{}, errors.New("reply lost")
	}
	if c.acts[k] == 0 {
		c.order = append(c.order, k)
	}
	c.acts[k]++
	return out{N: len(c.order)}, nil
}

// An operator says a charge stands that a refund (done) and another refund
// (unknown) undid. Its next refund is another request. "ended": the child had
// continued as new since.
func TestReviewOwedRefundOfAnEndedGeneration(t *testing.T) {
	for _, ended := range []bool{false, true} {
		t.Run(map[bool]string{false: "control: one generation", true: "ended generation"}[ended], func(t *testing.T) {
			r := newRig(t)
			charge := &replyBank{name: "charge", acts: map[string]int{}}
			goods := &replyBank{name: "refund.goods", acts: map[string]int{}}
			fee := &replyBank{name: "refund.fee", acts: map[string]int{}, lose: func(in) bool { return true }}
			var self workflow.Flow[in, out]
			sub := workflow.Define("rv-sub", func(ctx workflow.Ctx, v in) (out, error) {
				if v.ID == "month2" {
					return out{}, nil
				}
				if _, err := workflow.Do(ctx, "charge", charge, v); err != nil {
					return out{}, err
				}
				ref, _ := workflow.LastCall(ctx)
				_, _ = workflow.Do(workflow.Compensating(ctx, ref), "goods", goods, v)
				_, _ = workflow.Do(workflow.Compensating(ctx, ref), "fee", fee, v)
				if ended {
					return out{}, self.ContinueAsNew(ctx, in{ID: "month2"})
				}
				return out{}, nil
			})
			self = sub
			order := workflow.Define("rv-order", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Call(ctx, "sub", sub, v); err != nil {
					return out{}, err
				}
				return out{}, errors.New("later step")
			})
			r.worker(r.eng, defs(sub, order))
			h, err := order.Start(r.ctx, r.eng, in{ID: "month1"})
			if err != nil {
				t.Fatal(err)
			}
			_, _ = h.Result(r.ctx)
			name := "sub#0/charge#0"
			if ended {
				name = "sub#0/g1/charge#0"
			}
			if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "sub#0"}); !errors.Is(err, workflow.ErrMisuse) {
				t.Fatalf("an unanswered reset: %v", err)
			}
			if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "sub#0", KeepCompensated: []string{name}}); err != nil {
				t.Fatal(err)
			}
			_, _ = h.Result(r.ctx)
			t.Logf("charges %v; goods refunds %v (asked %v)", charge.order, goods.order, goods.acts)
			if len(charge.order) != 1 {
				t.Fatalf("the kept charge got a new key")
			}
			if len(goods.order) != 2 {
				t.Errorf("the second refund of the goods went out under the first one's key: the provider gave back its stored answer, and the customer got nothing")
			}
		})
	}
}

// A job starts an order and its worker dies; the next try says a definite no.
// The operator resets the job: the start must go out under its old key.
// (A start again by a parent's call keeps it: journal/children.go:100.)
func TestReviewResetOfAnUnsureJobStartsTwice(t *testing.T) {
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
	cs, _, err := r.be.Claim(r.ctx, engine.ClaimRequest{Node: "dies", Max: 5, Lease: time.Minute, LiveWithin: time.Hour, Holds: []string{"codec:json"},
		Flows: map[string]engine.ServedFlow{"rv-job": {Versions: []engine.ServedVersion{{Version: 1}}}}})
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
func TestReviewChildNeverBegun(t *testing.T) {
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
func TestReviewAdmissionRefusedThenCancelled(t *testing.T) {
	r := newFakeRig(t)
	id := journal.NewRunID()
	nr := engine.NewRun{ID: id, Flow: "f", Instance: journal.NewInstanceID(), Version: 1, Input: []byte(`{}`), InputFP: "sha256:x", Codec: "json", KeyHash: "sha256"}
	other := nr
	other.ID, other.Instance = journal.NewRunID(), journal.NewInstanceID()
	if _, err := r.be.Create(r.ctx, nr, other); err != nil {
		t.Fatal(err)
	}
	cs, _, err := r.be.Claim(r.ctx, engine.ClaimRequest{Node: "n", Max: 5, Lease: time.Minute, LiveWithin: time.Hour, Holds: []string{"codec:json"},
		Flows: map[string]engine.ServedFlow{"f": {Versions: []engine.ServedVersion{{Version: 1}}}}})
	if err != nil || len(cs) != 2 {
		t.Fatal(cs, err)
	}
	key := []journal.LimitKey{{Key: "one", Max: 1}}
	for _, c := range cs {
		ok, _, err := r.be.Admit(r.ctx, engine.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: key})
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
func TestReviewClaimLeavesAnInlineRunAlone(t *testing.T) {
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
		cs, ch, err := r.be.Claim(r.ctx, engine.ClaimRequest{Node: "n", Max: 5, Lease: time.Minute, LiveWithin: time.Hour, Holds: []string{"codec:json"},
			Flows: map[string]engine.ServedFlow{flow: {Versions: []engine.ServedVersion{{Version: 1}}}}})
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
func TestReviewRunRowSaysBodyUnsure(t *testing.T) {
	if _, ok := reflect.TypeFor[engine.RunRow]().FieldByName("BodyUnsure"); !ok {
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

// The operator says "the refund did not happen" while a try of it is in
// flight: nobody has that answer yet, so the word is refused, with a way on that
// works to the letter.
func TestReviewAnswerWhileTheRefundIsInFlight(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(fmt.Sprint("cancelled ", cancel), func(t *testing.T) { answerInFlight(t, cancel) })
	}
}

func answerInFlight(t *testing.T, cancel bool) {
	r := newRig(t)
	card := &keyedCard{charges: map[string]int{}}
	entered, release := make(chan struct{}), make(chan struct{})
	var refunded, phase, shipped atomic.Int32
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
			refunded.Add(1)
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
	req := journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/charge#0"}} // the provider shows no refund
	err = r.eng.Reset(r.ctx, h.Ref(), req)
	if !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("an answer about a refund that is still under way: %v", err)
	}
	m := regexp.MustCompile(`run (\S+) still works on giving it back: wait for that run to end, or cancel it, then reset again`).FindStringSubmatch(err.Error())
	if m == nil {
		t.Fatalf("no way on in %q", err)
	}
	pay := workflow.RunRef{Flow: "rv-pay", ID: workflow.RunID(m[1])}
	if cancel {
		if err := r.eng.Cancel(r.ctx, pay); err != nil && !errors.Is(err, workflow.ErrRunEnded) {
			t.Fatal(err)
		}
	}
	close(release)
	r.eventually("the refund's run ends", func() bool { return r.status(pay).Ended() })
	if err := r.eng.Reset(r.ctx, h.Ref(), req); err != nil { // word for word: the same request again
		t.Fatalf("after that run ended: %v", err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if shipped.Load() != 1 || len(card.charges) != 1 {
		t.Errorf("shipped %d times on charges %v, want the operator's word taken once the refund had ended", shipped.Load(), card.charges)
	}
}
