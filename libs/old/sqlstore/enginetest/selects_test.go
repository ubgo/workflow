package enginetest_test

import (
	"cmp"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// A Select that finds several signals takes the one that was kept first, whatever the order
// of its cases. One that was kept at the deadline of its OnTimeout or later does not count,
// however late a worker comes, and stays kept for the next wait.
func TestASelectTakesTheSignalKeptFirst(t *testing.T) {
	apple, pear := workflow.NewSignal[string]("apple"), workflow.NewSignal[string]("pear")
	said := func(_ workflow.Ctx, v string) (string, error) { return v, nil }
	fl := workflow.Define("fruit", func(ctx workflow.Ctx, pearFirst bool) (string, error) {
		cases := []workflow.Case[string]{workflow.On(apple, said), workflow.On(pear, said)}
		if pearFirst {
			cases[0], cases[1] = cases[1], cases[0]
		}
		none := func(workflow.Ctx) (string, error) { return "none", nil }
		one, err := workflow.Select(ctx, "one", append(cases, workflow.OnTimeout(time.Hour, none))...)
		if err != nil {
			return "", err
		}
		two, err := workflow.Select(ctx, "two", append(cases, workflow.OnTimeout(0, none))...)
		return one + " " + two, err
	}, workflow.Accepts(apple, pear))

	check := func(t *testing.T, clk *clock.Fake, be backend.Backend) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		host := engine.New(be, engine.Clock(clk)) // starts and sends, and runs nothing
		work := func() {
			t.Helper()
			eng := engine.New(be, engine.Clock(clk))
			w := eng.Worker()
			if err := w.Register(fl); err != nil {
				t.Fatal(err)
			}
			ended := make(chan error, 1)
			go func() { ended <- w.Start(ctx) }()
			if err := eng.Idle(ctx); err != nil {
				t.Fatal(err)
			}
			if err := w.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-ended; err != nil {
				t.Fatal(err)
			}
		}
		const never = -1
		type send struct {
			sig workflow.Signal[string]
			at  time.Duration
		}
		for name, c := range map[string]struct {
			apple, pear time.Duration // when it is sent, after the Select was reached
			want        string
		}{
			"the apple first":                     {10 * time.Minute, 20 * time.Minute, "apple pear"},
			"the pear first":                      {20 * time.Minute, 10 * time.Minute, "pear apple"},
			"the apple at the deadline":           {time.Hour, 59 * time.Minute, "pear apple"},
			"the pear just before, no apple":      {never, time.Hour - time.Millisecond, "pear none"},
			"the pear at the deadline, no apple":  {never, time.Hour, "none pear"},
			"both after the deadline, pear first": {90 * time.Minute, 80 * time.Minute, "none pear"},
		} {
			for _, pearFirst := range []bool{false, true} {
				h, err := fl.Start(ctx, host, pearFirst)
				if err != nil {
					t.Fatal(err)
				}
				work() // reaches the Select, and then no worker is there for two hours
				if info, err := h.Info(ctx); err != nil || info.Status != workflow.StatusWaiting {
					t.Fatalf("%s: %s, %v; want a run that waits", name, info.Status, err)
				}
				from := clk.Now()
				sends := []send{{apple, c.apple}, {pear, c.pear}}
				slices.SortFunc(sends, func(a, b send) int { return cmp.Compare(a.at, b.at) })
				for _, s := range sends {
					if s.at == never {
						continue
					}
					clk.Set(from.Add(s.at))
					if err := workflow.Send(ctx, host, h.Ref(), s.sig, s.sig.Name()); err != nil {
						t.Fatal(err)
					}
				}
				clk.Set(from.Add(2 * time.Hour))
				work()
				if got, err := h.Result(ctx); err != nil || got != c.want {
					t.Errorf("%s, pear is the first case %t: %q, %v; want %q", name, pearFirst, got, err, c.want)
				}
			}
		}
	}

	begin := time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC)
	t.Run("memory", func(t *testing.T) {
		clk := clock.NewFake(begin)
		check(t, clk, memory.New(memory.WithClock(clk)))
	})
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		clk := clock.NewFake(begin)
		check(t, clk, e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend())
	})
}
