// Command schedules-and-limits shows when the ticks of a schedule start a run,
// and which runs a limit lets go on. It is the code of
// docs/concepts/schedules-and-limits.md. The clock is moved by hand.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// paper is an action that writes a line, for several runs at once. It writes the
// line of a key once.
type paper struct {
	mu    sync.Mutex
	known map[string]bool
	lines []string
}

// Name implements workflow.Action.
func (*paper) Name() string { return "paper.write" }

// Keyed implements workflow.Keyed.
func (*paper) Keyed() bool { return true }

// Run implements workflow.Action.
func (p *paper) Run(ctx context.Context, line string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("paper.write: called outside a flow, so there is no key")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.known[key] {
		p.known[key] = true
		p.lines = append(p.lines, line)
	}
	return line, nil
}

// show prints the lines in a fixed order: runs that go on at once end in any.
func (p *paper) show(w io.Writer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	slices.Sort(p.lines)
	if len(p.lines) == 0 {
		fmt.Fprintln(w, "(nothing)")
	}
	for _, line := range p.lines {
		fmt.Fprintln(w, line)
	}
	p.lines = nil
}

// town is one program on memory, with a clock moved by hand.
type town struct {
	w      io.Writer
	clk    *clock.Fake
	eng    *engine.Engine
	worker *engine.Worker
	paper  *paper
}

func newTown(w io.Writer, at time.Time, opts ...engine.WorkerOption) *town {
	clk := clock.NewFake(at)
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk), engine.Logger(nil))
	return &town{w: w, clk: clk, eng: eng, worker: eng.Worker(opts...), paper: &paper{known: map[string]bool{}}}
}

// work runs the worker while fn does.
func (t *town) work(ctx context.Context, fn func(ctx context.Context) error) error {
	ended := make(chan error, 1)
	go func() { ended <- t.worker.Start(context.WithoutCancel(ctx)) }()
	err := t.eng.Idle(ctx)
	if err == nil {
		err = fn(ctx)
	}
	return errors.Join(err, t.worker.Drain(ctx), <-ended)
}

// look lets the worker do what is due, and prints what it did.
func (t *town) look(ctx context.Context, what string) error {
	err := t.eng.Idle(ctx)
	fmt.Fprintln(t.w, "--", what)
	t.paper.show(t.w)
	return err
}

// snippet:schedules
var berlin = zone("Europe/Berlin")

func zone(name string) *time.Location {
	loc, err := cron.LoadZone(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// nightly is half past two at night, in Berlin.
var nightly = cron.Spec{Expr: "30 2 * * *", Loc: berlin}

// snippet:end

// report writes one line for a tick.
func report(p *paper) workflow.Flow[string, string] {
	return workflow.Define("report", func(ctx workflow.Ctx, what string) (string, error) {
		day := workflow.Info(ctx).Tick.In(berlin).Format(time.DateOnly)
		return workflow.Do(ctx, "write", p, what+": report for "+day)
	})
}

var friday = time.Date(2027, 1, 8, 18, 0, 0, 0, time.UTC)

func outage(ctx context.Context, w io.Writer) error {
	t := newTown(w, friday)
	fl := report(t.paper)
	err := errors.Join(t.worker.Register(fl), t.worker.Schedule(
		// snippet:misfire
		workflow.Schedule(fl, "newest", nightly, "FireOnce"),
		workflow.Schedule(fl, "none", nightly, "Skip", workflow.Misfire(workflow.Skip, 0)),
		workflow.Schedule(fl, "every", nightly, "FireAll", workflow.Misfire(workflow.FireAll, 0)),
		workflow.Schedule(fl, "recent", nightly, "FireAll, two days", workflow.Misfire(workflow.FireAll, 48*time.Hour)),
		// snippet:end
	))
	if err != nil {
		return err
	}
	return t.work(ctx, func(ctx context.Context) error {
		t.clk.Set(time.Date(2027, 1, 11, 9, 0, 0, 0, berlin))
		if err := t.look(ctx, "Monday 09:00, nobody looked since Friday evening"); err != nil {
			return err
		}
		t.clk.Set(time.Date(2027, 1, 12, 2, 30, 0, 0, berlin))
		return t.look(ctx, "Tuesday 02:30")
	})
}

func dst(_ context.Context, w io.Writer) error {
	// snippet:dst
	for _, expr := range []string{"30 2 * * *", "30 * * * *"} {
		s, err := cron.Parse(expr)
		if err != nil {
			return err
		}
		for _, night := range []time.Time{
			time.Date(2027, 3, 28, 1, 0, 0, 0, berlin),    // at 2 the clock goes to 3
			time.Date(2027, 10, 31, 1, 0, 0, 0, berlin)} { // at 3 the clock goes back to 2
			fmt.Fprintf(w, "%-10s %s:", expr, night.Format("2 Jan"))
			for _, at := range s.Between(night, night.Add(4*time.Hour), berlin, 10) {
				fmt.Fprint(w, " ", at.Format("15:04 MST"))
			}
			fmt.Fprintln(w)
		}
	}
	// snippet:end
	return nil
}

// Counted says that somebody counted the stock.
var Counted = workflow.NewSignal[int]("counted")

func overlap(ctx context.Context, w io.Writer) error {
	t := newTown(w, friday)
	stock := workflow.Define("stock", func(ctx workflow.Ctx, _ string) (string, error) {
		at := workflow.Info(ctx).Tick.Format("15:04")
		if _, err := workflow.Do(ctx, "ask", t.paper, "count, please, "+at); err != nil {
			return "", err
		}
		_, err := workflow.Wait(ctx, "counted", Counted)
		return at, err
	}, workflow.Accepts(Counted))
	err := errors.Join(t.worker.Register(stock), t.worker.Schedule(
		// snippet:overlap
		workflow.Schedule(stock, "hourly", cron.Spec{Expr: "@hourly"}, "lamps", workflow.SkipIfRunning()),
		// snippet:end
	))
	if err != nil {
		return err
	}
	return t.work(ctx, func(ctx context.Context) error {
		for range 3 {
			t.clk.Advance(time.Hour)
			if err := t.look(ctx, t.clk.Now().Format("15:04")); err != nil {
				return err
			}
		}
		page, err := t.eng.Query(ctx, backend.RunQuery{Flow: "stock", Statuses: []workflow.RunStatus{workflow.StatusWaiting}, Limit: 1})
		if err != nil {
			return err
		}
		if err := workflow.Send(ctx, t.eng, workflow.RunRef{ID: page.Runs[0].ID}, Counted, 12); err != nil {
			return err
		}
		if err := t.look(ctx, "the first count is done"); err != nil {
			return err
		}
		t.clk.Advance(time.Hour)
		return t.look(ctx, t.clk.Now().Format("15:04"))
	})
}

func operate(ctx context.Context, w io.Writer) error {
	t := newTown(w, friday)
	fl, eng := report(t.paper), t.eng
	if err := errors.Join(t.worker.Register(fl), t.worker.Schedule(workflow.Schedule(fl, "nightly", nightly, "acme"))); err != nil {
		return err
	}
	if err := t.work(ctx, func(ctx context.Context) error {
		// snippet:operate
		run, err := eng.TriggerSchedule(ctx, "report", "nightly") // now, once more
		if err != nil {
			return err
		}
		if err := eng.PauseSchedule(ctx, "report", "nightly"); err != nil {
			return err
		}
		all, err := eng.Schedules(ctx)
		if err != nil {
			return err
		}
		for _, s := range all {
			fmt.Fprintln(w, s.Def.Flow, s.Def.Name, "next", s.Next.In(berlin).Format("Mon 15:04"), "paused:", s.Paused)
		}
		// snippet:end
		_ = run
		return t.look(ctx, "the run that was triggered")
	}); err != nil {
		return err
	}
	// A deploy with another time, and the revision left as it was.
	t.worker = eng.Worker()
	early := workflow.Schedule(fl, "nightly", cron.Spec{Expr: "0 1 * * *", Loc: berlin}, "acme")
	if err := errors.Join(t.worker.Register(fl), t.worker.Schedule(early)); err != nil {
		return err
	}
	fmt.Fprintln(w, "-- another time, the same revision")
	fmt.Fprintln(w, t.worker.Start(ctx))
	return nil
}

// Payout pays a seller. A person says yes to it first.
type Payout struct {
	Seller string `json:"seller"`
	N      int    `json:"n"`
}

// Yes allows a payout.
var Yes = workflow.NewSignal[string]("yes")

func limits(ctx context.Context, w io.Writer) error {
	body := func(p *paper, name string) func(workflow.Ctx, Payout) (string, error) {
		return func(ctx workflow.Ctx, in Payout) (string, error) {
			if _, err := workflow.Do(ctx, "ask", p, fmt.Sprintf("%s: %s %d asks", name, in.Seller, in.N)); err != nil {
				return "", err
			}
			_, err := workflow.Wait(ctx, "yes", Yes)
			return "", err
		}
	}
	t := newTown(w, friday)
	seller := func(p Payout) string { return "seller:" + p.Seller }
	hold := workflow.Define("hold", body(t.paper, "hold"), workflow.Accepts(Yes)).
		LimitBy(1, func(p Payout) string { return "hold:" + p.Seller })
	release := workflow.Define("release", body(t.paper, "release"), workflow.Accepts(Yes)).
		LimitBy(1, func(p Payout) string { return "release:" + p.Seller }, workflow.ReleaseWhileWaiting())
	// snippet:two
	payout := workflow.Define("payout", body(t.paper, "payout"), workflow.Accepts(Yes)).
		LimitBy(1, seller).
		LimitBy(3, func(Payout) string { return "payouts" })
	// snippet:end
	// snippet:skip
	refresh := workflow.Define("refresh", body(t.paper, "refresh"), workflow.Accepts(Yes)).
		LimitBy(1, func(p Payout) string { return "refresh:" + p.Seller }, workflow.SkipWhenFull())
	// snippet:end
	if err := t.worker.Register(hold, release, payout, refresh); err != nil {
		return err
	}
	eng := t.eng
	return t.work(ctx, func(ctx context.Context) error {
		for _, fl := range []workflow.Flow[Payout, string]{hold, release} {
			for n := range 2 {
				if err := t.start(ctx, fl, Payout{"alice", n + 1}); err != nil {
					return err
				}
			}
		}
		if err := t.look(ctx, "two payouts of one seller, at most 1 at once"); err != nil {
			return err
		}
		for _, name := range []string{"alice", "bob", "carol", "dave"} {
			for n := range 2 {
				if err := t.start(ctx, payout, Payout{name, n + 1}); err != nil {
					return err
				}
			}
		}
		if err := t.look(ctx, "four sellers with two payouts each, at most 1 a seller and 3 in all"); err != nil {
			return err
		}
		fmt.Fprintln(w, "-- skip")
		// snippet:skipped
		if _, err := refresh.Start(ctx, eng, Payout{"alice", 1}); err != nil {
			return err
		}
		_, err := refresh.Start(ctx, eng, Payout{"alice", 1})
		fmt.Fprintln(w, "skipped:", errors.Is(err, workflow.ErrSkipped))
		// snippet:end
		return t.look(ctx, "refresh")
	})
}

// start starts a payout and lets the worker look at it, so the example prints
// the same each time.
func (t *town) start(ctx context.Context, fl workflow.Flow[Payout, string], in Payout) error {
	if _, err := fl.Start(ctx, t.eng, in); err != nil {
		return err
	}
	return t.eng.Idle(ctx)
}

func plans(ctx context.Context, w io.Writer) error {
	plan := map[string]int{"acme": 2, "globex": 1}
	readPlan := func(_ context.Context, shop string) (int, error) { return plan[shop], nil }
	// snippet:maxof
	byPlan := engine.MaxOf("shop:", func(ctx context.Context, key string) (backend.Limit, error) {
		n, err := readPlan(ctx, strings.TrimPrefix(key, "shop:")) // your own table
		if err != nil {
			return backend.Limit{}, err // the cap it had stays
		}
		return backend.MaxRuns(n), nil
	})
	// snippet:end
	t := newTown(w, friday, byPlan)
	job := workflow.Define("export", func(ctx workflow.Ctx, shop string) (string, error) {
		if _, err := workflow.Do(ctx, "begin", t.paper, shop+" exports"); err != nil {
			return "", err
		}
		return "", workflow.Sleep(ctx, "long", time.Hour)
	}).LimitBy(1, func(shop string) string { return "shop:" + shop })
	if err := t.worker.Register(job); err != nil {
		return err
	}
	return t.work(ctx, func(ctx context.Context) error {
		for _, shop := range []string{"acme", "acme", "acme", "globex", "globex"} {
			if _, err := job.Start(ctx, t.eng, shop); err != nil {
				return err
			}
		}
		return t.look(ctx, "three exports of acme, two of globex")
	})
}

// snippet:held
// Bill is money that a customer owes.
type Bill struct {
	Customer string `json:"customer"`
	N        int    `json:"n"`
}

// customer is the limit key of all payments of one customer.
func customer(b Bill) string { return "customer:" + b.Customer }

// Payment takes the money of one bill. ReleaseWhileWaiting lets a hold reach the payments that
// wait for their next try too. Without it they keep their place, and are tried all the same.
func Payment(bank workflow.Action[Bill, string]) workflow.Flow[Bill, string] {
	return workflow.Define("payment", func(ctx workflow.Ctx, b Bill) (string, error) {
		return workflow.Do(ctx, "pay", bank, b, workflow.Retry(workflow.RetryPolicy{Initial: time.Hour, Max: time.Hour, Until: 72 * time.Hour}))
	}).LimitBy(5, customer, workflow.ReleaseWhileWaiting())
}

// snippet:end

// bank takes the money, once it is open.
type bank struct {
	*paper
	open atomic.Bool
}

// Run implements workflow.Action.
func (b *bank) Run(ctx context.Context, in Bill) (string, error) {
	if !b.open.Load() {
		return "", errors.New("the bank is closed")
	}
	return b.paper.Run(ctx, fmt.Sprintf("%s %d is paid", in.Customer, in.N))
}

func held(ctx context.Context, w io.Writer) error {
	t := newTown(w, friday)
	eng, clk, atBank := t.eng, t.clk, &bank{paper: t.paper}
	payment := Payment(atBank)
	if err := t.worker.Register(payment); err != nil {
		return err
	}
	return t.work(ctx, func(ctx context.Context) error {
		first, err := payment.Start(ctx, eng, Bill{"acme", 1})
		if err != nil {
			return err
		}
		if err := t.look(ctx, "the bank is closed: the first try of acme 1 fails"); err != nil {
			return err
		}
		atBank.open.Store(true)

		// snippet:hold
		if err := eng.SetLimit(ctx, customer(Bill{Customer: "acme"}), backend.MaxRuns(0)); err != nil {
			return err
		}
		// snippet:end
		for _, b := range []Bill{{"acme", 2}, {"globex", 1}} {
			if _, err := payment.Start(ctx, eng, b); err != nil {
				return err
			}
		}
		clk.Advance(5 * 24 * time.Hour)
		if err := t.look(ctx, "acme is held for five days, and the bank is open"); err != nil {
			return err
		}

		// snippet:letgo
		if err := eng.SetLimit(ctx, customer(Bill{Customer: "acme"}), backend.MaxRuns(5)); err != nil {
			return err
		}
		// snippet:end
		if err := t.look(ctx, "acme may go on"); err != nil {
			return err
		}
		row, err := eng.Get(ctx, first.Ref())
		if err != nil {
			return err
		}
		fmt.Fprintln(w, "acme 1 is", row.Status)
		// snippet:again
		if err := eng.Reset(ctx, first.Ref(), journal.ResetRequest{From: "pay#0"}); err != nil {
			return err
		}
		// snippet:end
		return t.look(ctx, "acme 1 is reset from its call")
	})
}

func run(ctx context.Context, w io.Writer) error {
	for _, part := range []struct {
		name string
		fn   func(context.Context, io.Writer) error
	}{{"outage", outage}, {"dst", dst}, {"overlap", overlap}, {"operate", operate}, {"limits", limits}, {"plans", plans}, {"held", held}} {
		fmt.Fprintln(w, "==", part.name)
		if err := part.fn(ctx, w); err != nil {
			return fmt.Errorf("%s: %w", part.name, err)
		}
	}
	return nil
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
