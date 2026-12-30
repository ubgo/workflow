package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

func signalCases(t *testing.T, h Harness) {
	waiter := func(opts ...workflow.WaitOption) workflow.Flow[string, string] {
		return workflow.Define("waits", func(ctx workflow.Ctx, _ string) (string, error) {
			v, err := workflow.Wait(ctx, "ok", approve, opts...)
			if errors.Is(err, workflow.ErrTimeout) {
				return "timeout", nil
			}
			return v, err
		}, workflow.Accepts(approve))
	}

	h.run(t, "a parked wait runs no code after it", func(s *suite) {
		alerts := 0
		fl := workflow.Define("ask", func(ctx workflow.Ctx, _ string) (string, error) {
			v, err := workflow.Wait(ctx, "ok", approve)
			if err != nil {
				alerts++
			}
			return v, err
		}, workflow.Accepts(approve))
		for range 3 {
			stops(s, fl, "r", "", workflow.StatusWaiting, workflow.ErrWaiting)
		}
		s.mustSend("r", "approve", `"yes"`)
		s.equal("output", done(s, fl, "r", ""), "yes")
		s.equal("alerts", alerts, 0)
	})

	h.run(t, "a signal kept before the wait, and one per wait", func(s *suite) {
		fl := workflow.Define("two", func(ctx workflow.Ctx, _ string) (string, error) {
			if err := workflow.Sleep(ctx, "z", time.Hour); err != nil {
				return "", err
			}
			a, err := workflow.Wait(ctx, "first", approve)
			if err != nil {
				return "", err
			}
			b, err := workflow.Wait(ctx, "second", approve)
			return a + b, err
		}, workflow.Accepts(approve))
		first := true
		out := done(s, fl, "r", "", workflow.Answers(func(_ context.Context, w workflow.Waiting) ([]byte, error) {
			if first {
				first = false
				s.mustSend("r", "approve", `"b"`)
			}
			return []byte(`"a"`), nil
		}))
		s.equal("output", len(out), 2)
	})

	h.run(t, "a redelivered signal is kept once", func(s *suite) {
		fl := workflow.Define("two", func(ctx workflow.Ctx, _ string) (string, error) {
			a, err := workflow.Wait(ctx, "legal", approve)
			if err != nil {
				return "", err
			}
			b, err := workflow.Wait(ctx, "finance", approve)
			return a + b, err
		}, workflow.Accepts(approve))
		stops(s, fl, "r", "", workflow.StatusWaiting)
		s.mustSend("r", "approve", `"legal"`, "evt-1")
		s.mustSend("r", "approve", `"legal"`, "evt-1")
		stops(s, fl, "r", "", workflow.StatusWaiting)
		s.mustSend("r", "approve", `"legal"`, "evt-1")
		stops(s, fl, "r", "", workflow.StatusWaiting)
		s.mustSend("r", "approve", `"+finance"`, "evt-2")
		s.equal("output", done(s, fl, "r", ""), "legal+finance")
	})

	h.run(t, "a deadline decides against a late signal, however late the pass", func(s *suite) {
		fl := waiter(workflow.Timeout(time.Hour))
		b, err := s.store.Begin(context.Background(), s.begin(fl, "r", ""))
		if err != nil {
			s.Fatal(err)
		}
		rec := journal.Record{Key: "ok#0", ID: "ok", Kind: journal.KindWait, Action: "approve", Status: journal.StatusWaiting, Attempt: 1, WakeAt: epoch.Add(time.Hour), Reached: epoch}
		if err := s.store.Put(context.Background(), "r", b.Lease, rec); err != nil {
			s.Fatal(err)
		}
		set := journal.Settlement{Run: "r", Status: journal.RunWaiting, DueAt: rec.WakeAt, Now: epoch}
		if _, err := s.store.Settle(context.Background(), b.Lease, set); err != nil {
			s.Fatal(err)
		}
		s.clock.Advance(time.Hour)
		s.mustSend("r", "approve", `"late"`)
		s.equal("output", done(s, fl, "r", ""), "timeout")
		s.equal("the late signal stays kept", len(s.view("r").Untaken()), 1)
	})

	h.run(t, "a wait keeps the deadline it saved, whatever Timeout a deploy gives it", func(s *suite) {
		// none saved: the code after the deploy has one, and the run goes on waiting
		stops(s, waiter(), "none", "", workflow.StatusWaiting, workflow.ErrWaiting)
		deployed := waiter(workflow.Timeout(time.Hour))
		for range 2 {
			s.clock.Advance(10 * time.Hour)
			stops(s, deployed, "none", "", workflow.StatusWaiting, workflow.ErrWaiting)
		}
		s.equal("the saved deadline", s.record("none", "ok#0").WakeAt.IsZero(), true)
		s.mustSend("none", "approve", `"yes"`)
		s.equal("output", done(s, deployed, "none", ""), "yes")

		// an hour saved: neither a longer Timeout nor none at all moves it
		for run, fl := range map[string]workflow.Flow[string, string]{"longer": waiter(workflow.Timeout(72 * time.Hour)), "removed": waiter()} {
			began := s.clock.Now()
			b, err := s.store.Begin(context.Background(), s.begin(fl, run, ""))
			if err != nil {
				s.Fatal(err)
			}
			rec := journal.Record{Key: "ok#0", ID: "ok", Kind: journal.KindWait, Action: "approve", Status: journal.StatusWaiting, Attempt: 1, WakeAt: began.Add(time.Hour), Reached: began}
			if err := errors.Join(s.store.Put(context.Background(), journal.RunID(run), b.Lease, rec),
				only(s.store.Settle(context.Background(), b.Lease, journal.Settlement{Run: journal.RunID(run), Status: journal.RunWaiting, DueAt: rec.WakeAt, Now: began}))); err != nil {
				s.Fatal(err)
			}
			s.equal(run, done(s, fl, run, ""), "timeout")
			s.equal(run+" waited", s.clock.Now().Sub(began), time.Hour)
		}
	})

	h.run(t, "a signal kept in time wins over a deadline passed since", func(s *suite) {
		fl := waiter(workflow.Timeout(time.Hour))
		b, err := s.store.Begin(context.Background(), s.begin(fl, "r", ""))
		if err != nil {
			s.Fatal(err)
		}
		rec := journal.Record{Key: "ok#0", ID: "ok", Kind: journal.KindWait, Action: "approve", Status: journal.StatusWaiting, Attempt: 1, WakeAt: epoch.Add(time.Hour), Reached: epoch}
		if err := errors.Join(s.store.Put(context.Background(), "r", b.Lease, rec),
			only(s.store.Settle(context.Background(), b.Lease, journal.Settlement{Run: "r", Status: journal.RunWaiting, DueAt: rec.WakeAt, Now: epoch}))); err != nil {
			s.Fatal(err)
		}
		s.clock.Advance(59 * time.Minute)
		s.mustSend("r", "approve", `"in time"`)
		s.clock.Advance(time.Hour)
		s.equal("output", done(s, fl, "r", ""), "in time")
	})

	h.run(t, "a signal that arrives during the pass, in time, beats a deadline that passes in it", func(s *suite) {
		passes := 0
		fl := workflow.Define("race", func(ctx workflow.Ctx, _ string) (string, error) {
			if passes++; passes == 2 { // after this pass read its signals
				s.mustSend("r", "approve", `"in time"`)
				s.clock.Advance(2 * time.Hour)
			}
			v, err := workflow.Wait(ctx, "ok", approve, workflow.Timeout(time.Hour))
			if errors.Is(err, workflow.ErrTimeout) {
				return "timeout", nil
			}
			return v, err
		}, workflow.Accepts(approve))
		b, err := s.store.Begin(context.Background(), s.begin(fl, "r", ""))
		if err != nil {
			s.Fatal(err)
		}
		rec := journal.Record{Key: "ok#0", ID: "ok", Kind: journal.KindWait, Action: "approve", Status: journal.StatusWaiting, Attempt: 1, WakeAt: epoch.Add(time.Hour), Reached: epoch}
		if err := errors.Join(s.store.Put(context.Background(), "r", b.Lease, rec), only(s.store.Settle(context.Background(), b.Lease, journal.Settlement{Run: "r", Abandon: true}))); err != nil {
			s.Fatal(err)
		}
		passes = 1
		s.equal("output", done(s, fl, "r", ""), "in time")
	})

	h.run(t, "SinceReached leaves an older signal for another wait", func(s *suite) {
		fl := workflow.Define("months", func(ctx workflow.Ctx, _ string) (string, error) {
			if err := workflow.Sleep(ctx, "z", time.Hour); err != nil {
				return "", err
			}
			v, err := workflow.Wait(ctx, "february", approve, workflow.SinceReached(), workflow.Timeout(time.Hour))
			if !errors.Is(err, workflow.ErrTimeout) {
				return "february took " + v, err
			}
			return workflow.Wait(ctx, "any", approve)
		}, workflow.Accepts(approve))
		b, err := s.store.Begin(context.Background(), s.begin(fl, "r", ""))
		if err != nil {
			s.Fatal(err)
		}
		s.mustSend("r", "approve", `"january"`) // kept before the wait is reached
		if _, err := s.store.Settle(context.Background(), b.Lease, journal.Settlement{Run: "r", Abandon: true}); err != nil {
			s.Fatal(err)
		}
		s.equal("output", done(s, fl, "r", ""), "january")
	})

	h.run(t, "a signal that arrives during a pass is not lost", func(s *suite) {
		sent := false
		fl := workflow.Define("race", func(ctx workflow.Ctx, _ string) (string, error) {
			if !sent { // between the pass's read of the signals and its park
				sent = true
				s.mustSend("r", "approve", `"during"`)
			}
			return workflow.Wait(ctx, "ok", approve)
		}, workflow.Accepts(approve))
		s.equal("output", done(s, fl, "r", ""), "during")
	})

	h.run(t, "Select takes the first by the store's order and keeps the rest", func(s *suite) {
		ran := 0
		fl := workflow.Define("race", func(ctx workflow.Ctx, _ string) (string, error) {
			out, err := workflow.Select(ctx, "decide",
				workflow.On(approve, func(ctx workflow.Ctx, v string) (string, error) { ran++; return do(ctx, "after", s.plain("yes"), v) }),
				workflow.On(reject, func(ctx workflow.Ctx, v string) (string, error) { ran++; return do(ctx, "after", s.plain("no"), v) }),
				workflow.OnTimeout(time.Hour, func(workflow.Ctx) (string, error) { return "late", nil }))
			if err != nil {
				return "", err
			}
			return out, workflow.Sleep(ctx, "z", time.Minute)
		}, workflow.Accepts(approve, reject))
		b, err := s.store.Begin(context.Background(), s.begin(fl, "r", ""))
		if err != nil {
			s.Fatal(err)
		}
		s.mustSend("r", "reject", `"r"`) // the same instant: the store's order decides, not the cases'
		s.mustSend("r", "approve", `"a"`)
		if _, err := s.store.Settle(context.Background(), b.Lease, journal.Settlement{Run: "r", Abandon: true}); err != nil {
			s.Fatal(err)
		}
		s.equal("output", done(s, fl, "r", ""), "no r=1")
		s.equal("cases run, one per pass", ran, 2)
		s.equal("kept", len(s.view("r").Untaken()), 1)
		s.equal("timeout", done(s, fl, "r2", ""), "late")
		s.equal("identity", s.record("r2", "decide#0").Action, "approve | reject | timeout")
	})

	h.run(t, "a payload that does not decode stops the run with the signal kept", func(s *suite) {
		type decision struct {
			By string `json:"by" workflow:"required"`
		}
		sig := workflow.NewSignal[decision]("decide")
		fl := workflow.Define("typed", func(ctx workflow.Ctx, _ string) (string, error) {
			d, err := workflow.Wait(ctx, "d", sig)
			return d.By, err
		}, workflow.Accepts(sig))
		stops(s, fl, "r", "", workflow.StatusWaiting)
		s.mustSend("r", "decide", `{"note":"no by"}`)
		stops(s, fl, "r", "", workflow.StatusChanged, workflow.ErrChanged, workflow.ErrDecode)
		s.equal("kept", len(s.view("r").Untaken()), 1)
	})

	h.run(t, "who may be sent to", func(s *suite) {
		fl := waiter()
		stops(s, fl, "r", "", workflow.StatusWaiting)
		s.mustSend("r", "approve", `"yes"`)
		done(s, fl, "r", "")
		if err := s.send("r", "approve", `"again"`); !errors.Is(err, workflow.ErrRunEnded) {
			s.Fatalf("a signal to a done run: %v", err)
		}
		if err := s.send("nobody", "approve", `"x"`); !errors.Is(err, workflow.ErrNotFound) {
			s.Fatalf("a signal to no run: %v", err)
		}
		bad := workflow.Define("fails", func(ctx workflow.Ctx, _ string) (string, error) {
			_, err := do(ctx, "x", s.plain("x"), "1")
			return "", errors.Join(errBoom, err)
		})
		stops(s, bad, "f", "", workflow.StatusFailed)
		s.mustSend("f", "approve", `"kept"`)
		s.equal("a failed run stays failed", s.view("f").Status, journal.RunFailed)
	})

	h.run(t, "Answers are asked with what the run last said", func(s *suite) {
		fl := workflow.Define("ask", func(ctx workflow.Ctx, _ string) (string, error) {
			if err := workflow.Event(ctx, "ask", "ship build 42?"); err != nil {
				return "", err
			}
			return workflow.Wait(ctx, "ok", approve)
		}, workflow.Accepts(approve))
		var asked workflow.Waiting
		out := done(s, fl, "r", "", workflow.Answers(func(_ context.Context, w workflow.Waiting) ([]byte, error) { asked = w; return []byte(`"yes"`), nil }))
		s.equal("asked", fmt.Sprintf("%s %s %s %s %s", out, asked.Key, asked.Signal, asked.Event, asked.Run.ID), "yes ok#0 approve ship build 42? r")
	})
}
