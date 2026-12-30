package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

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
	if info, err := h.Info(r.ctx); err != nil || info.Status != workflow.StatusWaiting || info.Kept != 0 {
		t.Errorf("something was kept: %+v, %v", info, err)
	}
}

// A Send made inside a call gets a delivery id made from the call, which also
// holds "~": it arrives, once.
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
