package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/journal"
)

// A plain job that stopped is never told to resume, which the engine always
// refuses: the advice is the reset that works. One that may have done its
// work says so; one that said a definite no does not.
func TestAdviceForAPlainJob(t *testing.T) {
	for name, c := range map[string]struct {
		err     error
		unknown bool
	}{
		"no known result": {errors.New("reply lost"), true},
		"a definite no":   {workflow.Permanent(errors.New("no card on file")), false},
	} {
		t.Run(name, func(t *testing.T) {
			wd := newWorld(t)
			fail := true
			fl := workflow.Define("job", func(workflow.Ctx, order) (receipt, error) {
				if fail {
					return receipt{}, c.err
				}
				return receipt{OK: true}, nil
			}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
			eng := wd.serve(fl)
			h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			wd.idle()
			a := admin.New(eng)
			d, err := a.Run(wd.ctx, h.Ref().ID)
			if err != nil {
				t.Fatal(err)
			}
			if !d.Job || d.BodyUnknown != c.unknown || d.Advice == nil || strings.Contains(d.Advice.Summary, "may have happened") != c.unknown {
				t.Fatalf("job %v, may have happened %v, advice %+v; want %v", d.Job, d.BodyUnknown, d.Advice, c.unknown)
			}
			for _, s := range d.Advice.Steps {
				if s.Op == admin.OpResume {
					t.Errorf("advice to resume: %+v", s)
				}
			}
			if s := d.Advice.Steps[0]; s.Op != admin.OpReset || !strings.Contains(s.Title, journal.FromBody) {
				t.Fatalf("first step %+v", s)
			}
			if err := a.Resume(wd.ctx, d.ID); !errors.Is(err, workflow.ErrMisuse) {
				t.Fatalf("resume: %v", err)
			}
			fail = false
			if err := eng.Reset(wd.ctx, h.Ref(), journal.ResetRequest{From: journal.FromBody}); err != nil {
				t.Fatalf("the reset it advises: %v", err)
			}
			wd.idle()
			if d, err := a.Run(wd.ctx, d.ID); err != nil || d.Status != workflow.StatusDone || !d.Job || d.BodyUnknown || d.Advice != nil {
				t.Fatalf("after the reset %+v %v", d, err)
			}
		})
	}
	// a run with calls keeps its advice
	wd := newWorld(t)
	eng := wd.serve(failing)
	h, err := failing.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	if d, err := admin.New(eng).Run(wd.ctx, h.Ref().ID); err != nil || d.Job || d.Advice.Steps[1].Op != admin.OpResume {
		t.Fatalf("a run with calls: %+v %v", d, err)
	}
}

// A run stopped by a question about a child it has to make again is told to
// answer it, never to deploy old code or resume, which would stop it again.
func TestAdviceForAQuestionAboutAChild(t *testing.T) {
	wd := newWorld(t)
	// phase 0: the first attempt charges 90 and fails. phase 1: the second
	// charges 100, is reset while it runs, and gives back what it charged last.
	phase, reset := 0, func() error { return nil }
	charge := workflow.Define("charge", func(ctx workflow.Ctx, o order) (receipt, error) {
		q, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) { return fmt.Sprint(90 + 10*phase), nil }, workflow.ReadOnly())
		if err != nil {
			return receipt{}, err
		}
		r, err := workflow.Do(ctx, "card", payCard{}, order{ID: q})
		if err == nil && phase == 0 {
			err = workflow.Permanent(errors.New("no label"))
		}
		return r, err
	})
	pay := workflow.Define("pay", func(ctx workflow.Ctx, o order) (receipt, error) {
		r, err := workflow.Call(ctx, "charge", charge, o)
		if err != nil {
			return receipt{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Run(ctx, "courier", func(context.Context) (string, error) {
			return "", errors.Join(reset(), workflow.Permanent(errors.New("no courier")))
		}, workflow.ReadOnly()); err != nil {
			_, _ = workflow.Do(workflow.Compensating(ctx, paid), "back", payCard{}, o)
			return receipt{}, err
		}
		return r, nil
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) { return workflow.Call(ctx, "pay", pay, o) })
	outer := workflow.Define("month", func(ctx workflow.Ctx, o order) (receipt, error) { return workflow.Call(ctx, "order", fl, o) })
	parked := make(chan struct{}, 1) // the order waits for its payment
	wd.watch = func(o workflow.Observed) {
		if o.Flow == "order" && o.Status == workflow.StatusWaiting {
			select {
			case parked <- struct{}{}:
			default:
			}
		}
	}
	eng := wd.serve(charge, pay, fl, outer)
	h, err := outer.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	a := admin.New(eng)
	top, err := a.Run(wd.ctx, h.Ref().ID)
	if err != nil || len(top.Children) != 1 {
		t.Fatalf("%+v %v", top, err)
	}
	mid := workflow.RunRef{Flow: "order", ID: top.Children[0].Run}
	phase = 1
	select {
	case <-parked: // of the first attempt, unless its payment ended before it could wait
	default:
	}
	reset = func() error {
		select {
		case <-parked: // until then the order's own pass holds it
		case <-wd.ctx.Done():
			return wd.ctx.Err()
		}
		return eng.Reset(wd.ctx, mid, journal.ResetRequest{From: "pay#0"})
	}
	if err := eng.Reset(wd.ctx, h.Ref(), journal.ResetRequest{From: "order#0"}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	for _, id := range []workflow.RunID{mid.ID, h.Ref().ID} {
		d, err := a.Run(wd.ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if d.Error == nil || !strings.Contains(d.Error.Code, journal.CodeUnsettled) || d.Advice == nil {
			t.Fatalf("run %s: status %s, error %+v: no question", id, d.Status, d.Error)
		}
		if strings.Contains(d.Advice.Summary, "deployed") || !strings.Contains(d.Advice.Summary, "make a child again") {
			t.Errorf("run %s: %s", id, d.Advice.Summary)
		}
		var ops []admin.Operation
		for _, s := range d.Advice.Steps {
			ops = append(ops, s.Op)
		}
		want := "[reset cancel]"
		if id != mid.ID {
			want = "[ reset cancel]" // first the child, which has the question
			if d.Advice.Steps[0].Run != mid.ID || !strings.Contains(d.Advice.Steps[0].Title, "Answer it") {
				t.Errorf("first step %+v", d.Advice.Steps[0])
			}
		}
		if fmt.Sprint(ops) != want {
			t.Errorf("run %s: steps %v, want %s", id, ops, want)
		}
	}
	// The question names the way to what the child's child did. Somebody who may
	// not see the run in the middle reads none of its calls.
	path := "/runs/" + string(mid.ID)
	for _, hidden := range []string{"none", "pay"} {
		hd := hidesFlow(t, a, hidden)
		for _, s := range []string{
			do(t, hd, "GET", path+"/reset-plan?from=pay%230", "").Body.String(),
			do(t, hd, "POST", path+"/reset", `{"from":"pay#0"}`).Body.String(),
		} {
			if told := strings.Contains(s, "pay#0/charge#0"); told != (hidden == "none") || !told && !strings.Contains(s, "you may not see") {
				t.Errorf("runs of %s are hidden: %s", hidden, s)
			}
		}
	}
}

// payCard charges a card under a key.
type payCard struct{}

func (payCard) Name() string                                    { return "card" }
func (payCard) Keyed() bool                                     { return true }
func (payCard) Run(_ context.Context, o order) (receipt, error) { return receipt{OK: true}, nil }

// closedCard sends a charge under its key and loses the reply, and then says no before
// it reads the key.
type closedCard struct{ tries atomic.Int32 }

func (*closedCard) Name() string { return "card.closed" }
func (*closedCard) Keyed() bool  { return true }
func (c *closedCard) Run(ctx context.Context, _ string) (string, error) {
	if c.tries.Add(1) > 1 {
		return "", workflow.Permanent(errors.New("the customer is closed"))
	}
	workflow.CallKey(ctx)
	return "", errors.New("reply lost")
}

// doubtful makes four calls that end on a no, each letting the body go on:
// one whose first try lost its answer (no key: that try may have acted), one
// that says no at once, and one that only ever lost its answer.
func doubtful() workflow.Flow[order, receipt] {
	lost, no := errors.New("reply lost"), workflow.Permanent(errors.New("already refunded"))
	two := workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond})
	answers := map[string][]error{"unsure": {lost, no}, "plain": {no}, "lost": {lost, lost}}
	return workflow.Define("doubtful", func(ctx workflow.Ctx, _ order) (receipt, error) {
		for _, id := range []string{"unsure", "plain", "lost"} {
			_, _ = workflow.Run(ctx, id, func(context.Context) (string, error) {
				err := answers[id][0]
				answers[id] = answers[id][1:] // each try is made once: the call is saved
				return "", err
			}, two)
		}
		_, _ = workflow.Do(ctx, "closed", &closedCard{}, "o1", two)
		return receipt{}, nil
	})
}

// A no that does not speak for an earlier try is shown as one that may have
// happened, and never as a plain no.
func TestAnUnsureNoIsShown(t *testing.T) {
	wd := newWorld(t)
	fl := doubtful()
	eng := wd.serve(fl)
	h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		wd.idle()
		wd.clock.Advance(time.Second)
	}
	d, err := admin.New(eng).Run(wd.ctx, h.Ref().ID)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][2]bool{"unsure#0": {true, true}, "plain#0": {false, false}, "lost#0": {true, true}, "closed#0": {true, false}}
	for _, c := range d.Calls {
		w, ok := want[c.Key]
		if !ok || c.Status != "failed" || c.Unknown != w[0] || c.Unsure != w[1] {
			t.Errorf("%s is %s, unknown %v, unsure %v; want %v", c.Key, c.Status, c.Unknown, c.Unsure, w)
		}
		delete(want, c.Key)
		b, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil || (m["unknown"] == true) != w[0] {
			t.Errorf("%s on the API: %s (%v)", c.Key, b, err)
		}
	}
	if len(want) != 0 {
		t.Errorf("not shown: %v", want)
	}
}
