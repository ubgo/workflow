package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// still is a fake clock RunInline does not move: a run that sleeps parks.
type still struct{ clock.Clock }

func (s *suite) still() workflow.InlineOption { return workflow.Clock(still{s.clock}) }

// stopping is an action during which the worker is asked to stop.
type stopping struct {
	action
	stop func()
}

func (a stopping) Run(ctx context.Context, in string) (string, error) {
	out, err := a.action.Run(ctx, in)
	if a.stop(); ctx.Err() != nil {
		return "", ctx.Err()
	}
	return out, err
}

// notFound is an error a host keeps by type.
type notFound struct{ Shop string }

func (e *notFound) Error() string { return "no shop " + e.Shop }

// stoppedCases are what a run that stopped, or that stands between tries,
// still knows when it goes on.
func stoppedCases(t *testing.T, h Harness) {
	h.run(t, "a declined job started again by its parent's reset sends a new key", func(s *suite) {
		job := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) { return s.world.call(ctx, "pay", in, true) })
		one := workflow.Define("one", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", job, in) })
		many := workflow.Define("many", func(ctx workflow.Ctx, in string) (string, error) {
			g, err := workflow.Spawn(ctx, "pay", job, []string{in})
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "w", g.Done())
			if err != nil || r.Failed > 0 {
				return "", fmt.Errorf("%d failed: %w", r.Failed, err)
			}
			return r.Children[0].Out, nil
		})
		for _, fl := range []workflow.Flow[string, string]{one, many} {
			in := fl.Name()
			s.world.failNext("pay", workflow.Permanent(errBoom), errBoom)
			_, _ = inline(s, fl, in, in)
			s.mustReset(in, journal.ResetRequest{From: "pay#0"})
			_, _ = inline(s, fl, in, in) // fails with no answer: the key stays
			s.mustReset(in, journal.ResetRequest{From: "pay#0"})
			done(s, fl, in, in)
			k := s.world.keysOf("pay " + in)
			s.equal(in+": the keys", fmt.Sprint(len(k), k[0] != k[1], k[1] == k[2]), "3 true true")
		}
	})

	h.run(t, "a stop gives the run back with no crash counted", func(s *suite) {
		ctx, stop := context.WithCancel(context.Background())
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Do(ctx, "charge", stopping{s.keyed("charge"), stop}, in)
		})
		if _, err := workflow.RunInline(ctx, fl, "7", s.options("o", nil)...); !errors.Is(err, context.Canceled) {
			s.Fatalf("stopped: %v", err)
		}
		v := s.view("o")
		s.equal("due now, with its call running", fmt.Sprintf("%s %v %s", v.Status, !v.DueAt.After(s.clock.Now()), v.Records[0].Status), "queued true running")
		s.equal("output", done(s, fl, "o", "7"), "charge 7=1")
		s.equal("reclaims", s.record("o", "charge#0").Reclaims, 0)
		s.equal("charges", s.keys("charge 7"), "1 effects, one key")
	})

	for _, code := range []string{"changed child", "changed itself"} {
		h.run(t, "no timeout runs while a run stands changed: "+code, func(s *suite) {
			mk := func(id string) workflow.Flow[string, string] {
				return workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) {
					if _, err := do(ctx, id, s.plain("a"), in); err != nil {
						return "", err
					}
					return workflow.Wait(ctx, "ok", approve)
				}, workflow.Accepts(approve))
			}
			parent := func(id string, c workflow.Flow[string, string]) workflow.Flow[string, string] {
				return workflow.Define("parent", func(ctx workflow.Ctx, in string) (string, error) {
					if _, err := do(ctx, id, s.plain("b"), in); err != nil {
						return "", err
					}
					return workflow.Call(ctx, "c", c, in, workflow.Timeout(10*time.Hour))
				}, workflow.Timeout(24*time.Hour))
			}
			good, bad := parent("b", mk("a")), parent("b", mk("renamed"))
			if code == "changed itself" {
				bad = parent("renamed", mk("a"))
			}
			go1 := func(fl workflow.Flow[string, string], run string) error {
				_, err := inline(s, fl, run, "x", s.still())
				return err
			}
			if err := go1(good, "p"); !errors.Is(err, workflow.ErrWaiting) {
				s.Fatal(err)
			}
			kid := s.child("p", "c#0")
			s.clock.Advance(4 * time.Hour)
			if err := go1(bad, "p"); !errors.Is(err, workflow.ErrChanged) {
				s.Fatal(err)
			}
			s.clock.Advance(72 * time.Hour) // the operator is away
			if code == "changed child" {
				if err := go1(mk("a"), kid); !errors.Is(err, workflow.ErrWaiting) {
					s.Fatal(err)
				}
			}
			if err := go1(good, "p"); !errors.Is(err, workflow.ErrWaiting) {
				s.Fatalf("fixed after three days: %v", err)
			}
			s.clock.Advance(5 * time.Hour) // nine of the Call's ten hours are used now
			s.mustSend(kid, "approve", `"yes"`)
			if err := go1(good, "p"); err != nil {
				s.Fatalf("the Call had an hour left: %v", err)
			}
		})
	}

	h.run(t, "a changed run's Call has only the time left it had", func(s *suite) {
		child := workflow.Define("child", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "ok", approve) }, workflow.Accepts(approve))
		parent := func(id string) workflow.Flow[string, string] {
			return workflow.Define("parent", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := do(ctx, id, s.plain("b"), in); err != nil {
					return "", err
				}
				return workflow.Call(ctx, "c", child, in, workflow.Timeout(10*time.Hour))
			})
		}
		_, _ = inline(s, parent("b"), "p", "x", s.still())
		_, _ = inline(s, parent("renamed"), "p", "x", s.still())
		s.clock.Advance(72 * time.Hour)
		if _, err := inline(s, parent("b"), "p", "x", s.still()); !errors.Is(err, workflow.ErrWaiting) {
			s.Fatal(err)
		}
		s.clock.Advance(11 * time.Hour)
		if _, err := inline(s, parent("b"), "p", "x", s.still()); !errors.Is(err, workflow.ErrTimeout) {
			s.Fatalf("eleven hours of a ten hour Timeout: %v", err)
		}
	})

	h.run(t, "a refused version changes nothing", func(s *suite) {
		mk := func(v int) workflow.Flow[string, string] {
			return workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "a", s.plain("a"), in) }, workflow.Version(v))
		}
		s.world.failNext("a", errBoom)
		stops(s, mk(1), "r", "x", workflow.StatusFailed)
		before := s.dump("r")
		if _, err := inline(s, mk(2), "r", "x"); !errors.Is(err, journal.ErrPinned) {
			s.Fatal(err)
		}
		s.equal("the run", s.dump("r"), before)
	})

	h.run(t, "a job's backoff and snooze outlast the process", func(s *suite) {
		for _, c := range []struct {
			run   string
			err   error
			after time.Duration
		}{{"retries", errBoom, time.Hour}, {"snoozes", workflow.Snooze(24 * time.Hour), 24 * time.Hour}} {
			fl := workflow.Define("job", func(ctx workflow.Ctx, in string) (string, error) { return s.world.call(ctx, c.run, in, true) },
				workflow.JobRetry(workflow.RetryPolicy{Attempts: 5, Initial: time.Hour}))
			s.world.failNext(c.run, c.err)
			for range 3 { // a process that ends during the wait, three times
				ctx, stop := context.WithCancel(context.Background())
				go func() { // not before the wait is saved: a try that is cut short says nothing
					for ctx.Err() == nil {
						v, err := s.store.View(ctx, journal.RunID(c.run))
						if err == nil && v.DueAt.After(s.clock.Now()) {
							time.Sleep(5 * time.Millisecond)
							stop()
						}
						time.Sleep(time.Millisecond)
					}
				}()
				_, err := workflow.RunInline(ctx, fl, "x", workflow.Store(s.store), s.still(), workflow.RunIDOf(workflow.RunID(c.run)))
				stop()
				if !errors.Is(err, context.Canceled) {
					s.Fatalf("%s: %v", c.run, err)
				}
			}
			s.equal(c.run+": tries", s.world.asked(c.run+" x"), 1)
			s.clock.Advance(c.after)
			if _, err := inline(s, fl, c.run, "x", s.still()); err != nil {
				s.Fatal(err)
			}
			s.equal(c.run+": tries after the wait", s.world.asked(c.run+" x"), 2)
		}
	})

	h.run(t, "an attempt's history says what the run was when the reset came", func(s *suite) {
		child := workflow.Define("child", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "ok", approve) }, workflow.Accepts(approve))
		fl := workflow.Define("p", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "c", child, in) })
		stops(s, fl, "p", "x", workflow.StatusWaiting)
		s.mustReset("p", journal.ResetRequest{From: "c#0"}) // the cancelled child's end makes the run due on the way
		s.equal("status", s.view("p").Attempts[0].Status, journal.RunWaiting)
	})

	h.run(t, "a failed child cancelled with its parent keeps its error", func(s *suite) {
		s.world.failNext("a", errBoom)
		child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "a", s.plain("a"), in) })
		fl := workflow.Define("p", func(ctx workflow.Ctx, in string) (string, error) {
			_, _ = workflow.Call(ctx, "c", child, in)
			return "", nil
		})
		done(s, fl, "p", "x")
		c := s.view(s.child("p", "c#0"))
		s.equal("the child", fmt.Sprintf("%s %v", c.Status, c.Err != nil && strings.Contains(c.Err.Msg, "boom")), "cancelled true")
	})

	h.run(t, "a registered error keeps its type through a Call", func(s *suite) {
		codes := workflow.NewErrorCodes()
		if err := workflow.RegisterErrorType[*notFound](codes, "shop/notfound"); err != nil {
			s.Fatal(err)
		}
		s.world.failNext("a", &notFound{"acme"})
		child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "a", s.plain("a"), in) })
		var seen []string
		fl := workflow.Define("p", func(ctx workflow.Ctx, in string) (string, error) {
			_, err := workflow.Call(ctx, "c", child, in)
			var nf *notFound
			if errors.As(err, &nf) {
				seen = append(seen, nf.Shop)
			} else {
				seen = append(seen, fmt.Sprint(err))
			}
			return "", workflow.Sleep(ctx, "z", time.Hour)
		})
		done(s, fl, "p", "x", workflow.WithErrors(codes))
		if len(seen) < 2 || slices.ContainsFunc(seen, func(v string) bool { return v != "acme" }) {
			s.Fatalf("not the same on every pass: %q", seen)
		}
	})

	h.run(t, "a child started again gives an effect it had refunded a new key", func(s *suite) {
		s.world.failNext("ship", errBoom)
		child := workflow.Define("place", func(ctx workflow.Ctx, in string) (string, error) {
			ch, err := do(ctx, "charge", s.keyed("charge"), in)
			if err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "ship", s.keyed("ship"), in); err != nil {
				_, uerr := do(workflow.Compensating(ctx, ref), "refund", s.keyed("refund"), in)
				return "", errors.Join(err, uerr)
			}
			return ch, nil
		})
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "place", child, in) })
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "place#0"})
		done(s, fl, "o", "7")
		k := s.world.keysOf("charge 7")
		if s.world.count("charge 7") != 2 {
			s.Errorf("shipped on a refunded charge: charges %d refunds %d keys %v", s.world.count("charge 7"), s.world.count("refund 7"), k)
		}
	})

	h.run(t, "a child started again gives a new key to what an earlier generation refunded", func(s *suite) {
		s.world.failNext("ship", errBoom)
		fails := true
		var child workflow.Flow[string, string]
		child = workflow.Define("ent", func(ctx workflow.Ctx, in string) (string, error) {
			if in == "2" {
				if fails {
					return "", errBoom
				}
				return "ok", nil
			}
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := do(ctx, "ship", s.keyed("ship"), in); err != nil {
				if _, uerr := do(workflow.Compensating(ctx, ref), "refund", s.keyed("refund"), in); uerr != nil {
					return "", uerr
				}
			}
			return "", child.ContinueAsNew(ctx, "2")
		})
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "place", child, in) })
		stops(s, fl, "o", "7", workflow.StatusFailed)
		fails = false
		s.mustReset("o", journal.ResetRequest{From: "place#0"})
		done(s, fl, "o", "7")
		if s.world.count("charge 7") != 2 {
			s.Errorf("charges %d refunds %d keys %v", s.world.count("charge 7"), s.world.count("refund 7"), s.world.keysOf("charge 7"))
		}
	})

	h.run(t, "a wait with SinceReached takes again the end a reset gave back", func(s *suite) {
		child := workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Wait(ctx, "ok", approve) }, workflow.Accepts(approve))
		fl := workflow.Define("par", func(ctx workflow.Ctx, in string) (string, error) {
			g, err := workflow.Spawn(ctx, "k", child, []string{"a", "b"}, workflow.ReportEach())
			if err != nil {
				return "", err
			}
			e, err := workflow.Wait(ctx, "first", g.Ended(), workflow.SinceReached())
			return e.Out, err
		})
		stops(s, fl, "p", "x", workflow.StatusWaiting)
		s.clock.Advance(time.Minute)
		s.mustSend(string(s.view("p").Children[0].Run), "approve", `"y"`)
		s.equal("first", done(s, fl, "p", "x"), "y")
		s.clock.Advance(time.Hour)
		s.mustReset("p", journal.ResetRequest{From: "first#0"})
		if out, err := inline(s, fl, "p", "x"); err != nil {
			s.Errorf("%q %v", out, err)
		}
	})

	{
		start := workflow.NewSignal[int]("go")
		child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) {
			_, err := workflow.Wait(ctx, "w", start)
			return in, err
		}, workflow.Accepts(start))
		flow := func(detach bool) workflow.Flow[string, string] {
			return workflow.Define("parent", func(ctx workflow.Ctx, in string) (string, error) {
				var g workflow.Group[string]
				var err error
				if detach {
					g, err = workflow.Spawn(ctx, "s", child, []string{"a"}, workflow.Detach())
				} else {
					g, err = workflow.Spawn(ctx, "s", child, []string{"a"})
				}
				if err != nil {
					return "", err
				}
				r, err := workflow.Wait(ctx, "all", g.Done(), workflow.Timeout(time.Hour))
				if errors.Is(err, workflow.ErrTimeout) {
					return "gave up", nil
				}
				if err != nil {
					return "", err
				}
				return fmt.Sprintf("%d of %d, %d cancelled", r.Succeeded, len(r.Children), r.Cancelled), nil
			})
		}
		h.run(t, "a done run reset to a wait on its group: children cancelled at the close", func(s *suite) {
			fl := flow(false)
			s.equal("first", done(s, fl, "p", "x"), "gave up")
			s.equal("child", s.view(s.child("p", "s#0")).Status, "cancelled")
			s.mustReset("p", journal.ResetRequest{From: "all#0"})
			s.equal("after the reset", done(s, fl, "p", "x"), "0 of 1, 1 cancelled")
		})
		h.run(t, "a done run reset to a wait on its group: a detached child that finished later", func(s *suite) {
			fl := flow(true)
			s.equal("first", done(s, fl, "p", "x"), "gave up")
			c := s.child("p", "s#0")
			s.mustSend(c, "go", "1")
			done(s, child, c, "a")
			s.mustReset("p", journal.ResetRequest{From: "all#0"})
			s.equal("after the reset", done(s, fl, "p", "x"), "1 of 1, 0 cancelled")
		})
		h.run(t, "a done run reset to a wait on its group: a Select with no timeout", func(s *suite) {
			abort := workflow.NewSignal[string]("abort")
			fl := workflow.Define("parent", func(ctx workflow.Ctx, in string) (string, error) {
				g, err := workflow.Spawn(ctx, "s", child, []string{"a"})
				if err != nil {
					return "", err
				}
				return workflow.Select(ctx, "either",
					workflow.On(g.Done(), func(workflow.Ctx, workflow.GroupResult[string]) (string, error) { return "group", nil }),
					workflow.On(abort, func(workflow.Ctx, string) (string, error) { return "aborted", nil }))
			}, workflow.Accepts(abort))
			_, err := inline(s, fl, "p", "x")
			if !errors.Is(err, workflow.ErrWaiting) {
				s.Fatal(err)
			}
			s.mustSend("p", "abort", `"stop"`)
			s.equal("first", done(s, fl, "p", "x"), "aborted")
			s.mustReset("p", journal.ResetRequest{From: "either#0", DropSignals: true})
			s.equal("after the reset", done(s, fl, "p", "x"), "group")
		})
	}

	h.run(t, "a cancel of a done run changes nothing", func(s *suite) {
		fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "pay", s.keyed("pay"), in) })
		done(s, fl, "r", "x")
		was := s.view("r")
		b, err := s.store.Begin(context.Background(), journal.BeginRequest{Run: "r", Operator: true, Now: s.clock.Now()})
		if err == nil {
			if _, err := s.store.Settle(context.Background(), b.Lease, journal.Settlement{Run: "r", Status: journal.RunCancelled, Now: s.clock.Now()}); !errors.Is(err, workflow.ErrRunEnded) {
				s.Errorf("the cancel: %v", err)
			}
		}
		now := s.view("r")
		s.equal("status and output", fmt.Sprint(now.Status, " ", string(now.Output)), fmt.Sprint(was.Status, " ", string(was.Output)))
	})

	h.run(t, "a cancel of a failed child keeps the failure in its open group", func(s *suite) {
		start := workflow.NewSignal[int]("go")
		kid := workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
			if in == "a" {
				return do(ctx, "pay", s.plain("pay"), in)
			}
			_, err := workflow.Wait(ctx, "w", start)
			return in, err
		}, workflow.Accepts(start))
		fl := workflow.Define("par", func(ctx workflow.Ctx, in string) (string, error) {
			g, err := workflow.Spawn(ctx, "k", kid, []string{"a", "b"})
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "all", g.Done())
			if err != nil {
				return "", err
			}
			c := r.Children[0]
			return fmt.Sprintf("%d failed, %d cancelled, first %s %t", r.Failed, r.Cancelled, c.Status, strings.Contains(c.Err, errBoom.Error())), nil
		})
		s.world.failNext("pay", errBoom)
		stops(s, fl, "p", "x", workflow.StatusWaiting)
		runs := map[string]string{}
		for _, l := range s.view("p").Children {
			runs[s.input(s.view(string(l.Run)))] = string(l.Run)
		}
		s.equal("a", s.view(runs[`"a"`]).Status, workflow.StatusFailed)
		s.cancel(runs[`"a"`]) // the group is still open: b has not ended
		s.mustSend(runs[`"b"`], "go", "1")
		s.equal("the group", done(s, fl, "p", "x"), "1 failed, 0 cancelled, first failed true")
	})

	h.run(t, "a child result that does not decode names the version and type that wrote it", func(s *suite) {
		wrote := workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
			_, err := workflow.Wait(ctx, "w", approve)
			return in, err
		}, workflow.Accepts(approve))
		reads := workflow.Define("kid", func(ctx workflow.Ctx, in string) (int, error) { return 0, nil }, workflow.Accepts(approve))
		top := func(asInt bool) workflow.Flow[string, string] {
			return workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) {
				if asInt { // a deploy that changed the child's result type
					n, err := workflow.Call(ctx, "kid", reads, in)
					return fmt.Sprint(n), err
				}
				return workflow.Call(ctx, "kid", wrote, in)
			})
		}
		stops(s, top(false), "p", "x", workflow.StatusWaiting)
		c := s.child("p", "kid#0")
		s.mustSend(c, "approve", `"y"`)
		done(s, wrote, c, "x")
		err := stops(s, top(true), "p", "x", workflow.StatusChanged, workflow.ErrDecode)
		if !strings.Contains(err.Error(), "written by kid v1 (string)") {
			s.Errorf("the writer is not named: %v", err)
		}
	})

	h.run(t, "a child pinned to a version its parent no longer names", func(s *suite) {
		kid := func(v int) workflow.Flow[string, string] {
			return workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Wait(ctx, "w", approve) }, workflow.Accepts(approve), workflow.Version(v))
		}
		top := func(v int) workflow.Flow[string, string] {
			return workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "kid", kid(v), in) })
		}
		if _, err := inline(s, top(1), "r", "x"); !errors.Is(err, workflow.ErrWaiting) {
			s.Fatal(err)
		}
		if _, err := inline(s, top(2), "r", "x"); !errors.Is(err, journal.ErrPinned) || errors.Is(err, workflow.ErrChanged) {
			s.Fatalf("the store's refusal: %v", err)
		}
		s.equal("records", len(s.view("r").Records), 1)
		s.mustSend(s.child("r", "kid#0"), "approve", `"yes"`)
		done(s, top(1), "r", "x")
	})
}
