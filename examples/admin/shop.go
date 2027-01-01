package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// Order is what somebody bought.
type Order struct {
	ID    string `json:"id"`
	Shop  string `json:"shop"`
	Euros int    `json:"euros"`
}

// Packed says who packed an order.
var Packed = workflow.NewSignal[string]("packed")

// bank takes money, or gives it back. It knows a key it has seen.
type bank struct{ name string }

func (b bank) Name() string { return b.name }
func (bank) Keyed() bool    { return true }
func (b bank) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(b.name + ": called outside a flow, so there is no key")
	}
	return b.request(key, o)
}

// request stands for the request to the bank.
func (b bank) request(_ string, o Order) (string, error) { return b.name + " " + o.ID, nil }

// courier takes no key: nobody there would notice a second request, and the page
// warns before a reset. Send workflow.CallKey wherever the provider takes one.
type courier struct{}

func (courier) Name() string { return "courier.book" }
func (courier) Run(_ context.Context, o Order) (string, error) {
	switch o.ID {
	case "order-1003":
		return "", errors.New("no driver today")
	case "order-1004":
		return "", workflow.Permanent(errors.New("we do not go to this address"))
	}
	return "parcel-" + o.ID, nil
}

// order takes the money and sends the parcel. When the courier says a clear
// no, it gives the money back.
var order = workflow.Define("order", func(ctx workflow.Ctx, o Order) (string, error) {
	receipt, err := workflow.Do(ctx, "charge", bank{"bank.charge"}, o)
	if err != nil {
		return "", err
	}
	charged, _ := workflow.LastCall(ctx)
	if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
		return "", err
	}
	parcel, err := workflow.Do(ctx, "courier", courier{}, o)
	if workflow.IsPermanent(err) {
		if _, rerr := workflow.Do(workflow.Compensating(ctx, charged), "refund", bank{"bank.refund"}, Order{ID: receipt, Shop: o.Shop, Euros: o.Euros}); rerr != nil {
			return "", errors.Join(err, rerr)
		}
	}
	return parcel, err
}, workflow.Accepts(Packed), workflow.Queue("orders"))

// reminder asks a customer for an opinion after a week. thanks is the call
// somebody added without raising the version.
func reminder(thanks bool) workflow.Flow[Order, string] {
	return workflow.Define("reminder", func(ctx workflow.Ctx, o Order) (string, error) {
		if thanks {
			if _, err := workflow.Do(ctx, "thanks", bank{"mail.thanks"}, o); err != nil {
				return "", err
			}
		}
		if err := workflow.Sleep(ctx, "week", 7*24*time.Hour); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ask", bank{"mail.ask"}, o)
	}, workflow.Queue("mail"))
}

// report is a plain job that a schedule starts.
var report = workflow.Define("report", func(_ workflow.Ctx, shop string) (string, error) {
	return "the numbers of " + shop, nil
})

var monday = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

// shop is the running program: two workers on one store.
type shop struct {
	clk     *clock.Fake
	be      *memory.Backend
	eng     *engine.Engine // the first worker's
	workers []*running
	runs    map[string]workflow.RunID // by key
}

type running struct {
	eng   *engine.Engine
	w     *engine.Worker
	ended chan error
}

// deploy stops the workers that run and starts two with defs.
func (s *shop) deploy(ctx context.Context, defs ...workflow.Definition) error {
	if err := s.close(ctx); err != nil {
		return err
	}
	for i := range 2 {
		r := &running{ended: make(chan error, 1)}
		r.eng = engine.New(s.be, engine.Clock(s.clk), engine.Node(fmt.Sprintf("worker-%d", i+1)), engine.Logger(nil))
		r.w = r.eng.Worker()
		nightly := workflow.Schedule(report, "nightly", cron.Spec{Expr: "0 2 * * *"}, "all shops")
		if err := errors.Join(r.w.Register(defs...), r.w.Schedule(nightly)); err != nil {
			return err
		}
		go func() { r.ended <- r.w.Start(context.WithoutCancel(ctx)) }()
		s.workers = append(s.workers, r)
	}
	s.eng = s.workers[0].eng
	return s.idle(ctx)
}

// close stops the workers.
func (s *shop) close(ctx context.Context) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for _, r := range s.workers {
		err = errors.Join(err, r.w.Drain(ctx), <-r.ended)
	}
	s.workers = nil
	return err
}

func (s *shop) idle(ctx context.Context) (err error) {
	for _, r := range s.workers {
		err = errors.Join(err, r.eng.Idle(ctx))
	}
	return err
}

// buy starts the run of an order, or its reminder.
func (s *shop) buy(ctx context.Context, fl workflow.Flow[Order, string], o Order) error {
	h, err := fl.Start(ctx, s.eng, o, workflow.Key(o.ID), workflow.Labels(map[string]string{"shop": o.Shop}))
	if err != nil {
		return err
	}
	s.runs[o.ID] = h.Ref().ID
	return s.idle(ctx)
}

// open is a week at the shops, ready to be looked at.
func open(ctx context.Context) (*shop, error) {
	s := &shop{clk: clock.NewFake(monday), runs: map[string]workflow.RunID{}}
	s.be = memory.New(memory.WithClock(s.clk))
	if err := s.deploy(ctx, order, report, reminder(false)); err != nil {
		return nil, err
	}
	if err := s.buy(ctx, reminder(false), Order{ID: "remind-1001", Shop: "lisbon"}); err != nil {
		return nil, err
	}
	for _, o := range []Order{
		{"order-1001", "lisbon", 40}, {"order-1002", "oslo", 15}, {"order-1003", "lisbon", 60},
		{"order-1004", "oslo", 25}, {"order-1005", "oslo", 8}, {"order-1006", "lisbon", 120},
	} {
		s.clk.Advance(7 * time.Minute)
		if err := s.buy(ctx, order, o); err != nil {
			return nil, err
		}
	}
	s.clk.Advance(time.Hour)
	for _, id := range []string{"order-1001", "order-1002", "order-1003", "order-1004"} {
		if err := workflow.Send(ctx, s.eng, workflow.RunRef{ID: s.runs[id]}, Packed, "bob"); err != nil {
			return nil, err
		}
		if err := s.idle(ctx); err != nil {
			return nil, err
		}
	}
	// The deploy that forgot the version. The reminder's week is over later.
	if err := s.deploy(ctx, order, report, reminder(true)); err != nil {
		return nil, err
	}
	s.clk.Advance(7 * 24 * time.Hour)
	return s, s.idle(ctx)
}
