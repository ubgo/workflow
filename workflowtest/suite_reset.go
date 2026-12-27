package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

func resetCases(t *testing.T, h Harness) {
	// order charges, then ships; shipping fails for good the first time.
	order := func(s *suite) workflow.Flow[string, string] {
		return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "check", s.plain("check"), in); err != nil {
				return "", err
			}
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			return do(ctx, "ship", s.keyed("ship"), in)
		})
	}

	h.run(t, "a reset keeps what came before and sends the old keys again", func(s *suite) {
		s.world.failNext("ship", errBoom)
		fl := order(s)
		stops(s, fl, "o", "42", workflow.StatusFailed)
		before := s.view("o")
		s.mustReset("o", journal.ResetRequest{From: "charge#0"})
		s.reopen()
		done(s, fl, "o", "42")
		s.equal("checked once", s.world.asked("check 42"), 1)
		s.equal("charge asked twice, charged once", fmt.Sprint(s.world.asked("charge 42"), s.world.count("charge 42")), "2 1")
		s.equal("one charge key", s.world.distinctKeys("charge 42"), 1)
		v := s.view("o")
		s.equal("instance", v.Instance, before.Instance)
		s.equal("attempts", fmt.Sprintf("%d %d %s %s", v.Attempt, len(v.Attempts), v.Attempts[0].From, v.Attempts[0].Status), "2 1 charge#0 failed")
		s.equal("history", len(v.Past[0].Records), 2)
		s.equal("a kept record keeps its attempt", s.record("o", "check#0").Attempt, 1)
	})

	h.run(t, "keys stay the same over many resets, from any point", func(s *suite) {
		fl := order(s)
		done(s, fl, "o", "42")
		for _, from := range []string{"ship#0", "check#0", "charge#0", journal.FromStart} {
			s.mustReset("o", journal.ResetRequest{From: from})
			done(s, fl, "o", "42")
		}
		s.equal("asked", s.world.asked("charge 42"), 4)
		s.equal("one key, one charge", fmt.Sprint(s.world.distinctKeys("charge 42"), s.world.count("charge 42")), "1 1")
	})

	h.run(t, "a definite decline moves the key on, an unknown outcome does not", func(s *suite) {
		fl := order(s)
		s.world.failNext("charge", workflow.Permanent(errBoom), errBoom)
		stops(s, fl, "o", "42", workflow.StatusFailed)
		s.mustReset("o", journal.ResetRequest{From: "charge#0"})
		stops(s, fl, "o", "42", workflow.StatusFailed) // an unmarked error: nobody knows
		s.mustReset("o", journal.ResetRequest{From: "charge#0"})
		done(s, fl, "o", "42")
		k := s.world.keysOf("charge 42")
		s.equal("after the decline", k[1], k[0]+"~d1")
		s.equal("after the unknown outcome", k[2], k[1])
	})

	h.run(t, "a decline of one input never moves another input's key", func(s *suite) {
		amount := "100"
		fl := workflow.Define("quote", func(ctx workflow.Ctx, _ string) (string, error) {
			a, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) { return amount, nil })
			if err != nil {
				return "", err
			}
			return do(ctx, "charge", s.keyed("charge"), a)
		})
		done(s, fl, "r", "")
		amount = "90"
		s.world.failNext("charge", workflow.Permanent(errBoom))
		s.mustReset("r", journal.ResetRequest{From: "quote#0"})
		stops(s, fl, "r", "", workflow.StatusFailed)
		amount = "100"
		s.mustReset("r", journal.ResetRequest{From: "quote#0"})
		done(s, fl, "r", "")
		s.equal("100 charged once", s.world.count("charge 100"), 1)
		s.equal("under one key", s.world.distinctKeys("charge 100"), 1)
	})

	h.run(t, "a shifted list moves no other item's key", func(s *suite) {
		list := []string{"a", "b"}
		fl := workflow.Define("invoices", func(ctx workflow.Ctx, _ string) (string, error) {
			items, err := workflow.Run(ctx, "list", func(context.Context) ([]string, error) { return list, nil })
			if err != nil {
				return "", err
			}
			for _, it := range items {
				if _, err := do(ctx, "charge", s.keyed("charge"), it); err != nil {
					return "", err
				}
			}
			return "", nil
		})
		s.world.failNext("charge", nil, workflow.Permanent(errBoom))
		stops(s, fl, "r", "", workflow.StatusFailed)
		list = []string{"new", "a", "b"}
		s.mustReset("r", journal.ResetRequest{From: "list#0"})
		done(s, fl, "r", "")
		s.equal("a charged once", fmt.Sprint(s.world.count("charge a"), s.world.distinctKeys("charge a")), "1 1")
		k := s.world.keysOf("charge b")
		s.equal("b, declined, has a new key", k[1], k[0]+"~d1")
	})

	h.run(t, "a Run's key is new at each reset, and its record keeps its own", func(s *suite) {
		var keys []string
		fail := true
		fl := workflow.Define("run", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Run(ctx, "sms", func(ctx context.Context) (string, error) {
				k, _ := workflow.CallKey(ctx)
				keys = append(keys, k)
				return "", nil
			}); err != nil {
				return "", err
			}
			return workflow.Run(ctx, "last", func(context.Context) (string, error) {
				if fail {
					return "", errBoom
				}
				return "", nil
			})
		})
		stops(s, fl, "r", "", workflow.StatusFailed)
		fail = false
		s.mustReset("r", journal.ResetRequest{From: "sms#0"})
		done(s, fl, "r", "")
		s.equal("keys", strings.HasSuffix(keys[0], "/sms~a1") && strings.HasSuffix(keys[1], "/sms~a2"), true)
	})

	h.run(t, "NextKey gives a call a new key, and is refused where it means nothing", func(s *suite) {
		fl := order(s)
		done(s, fl, "o", "42")
		for _, bad := range []journal.ResetRequest{
			{From: "charge#0", NextKey: []string{"check#0"}},
			{From: "charge#0", NextKey: []string{"nope#0"}},
			{From: "nope#0"},
			{From: journal.FromBody},
		} {
			if err := s.reset("o", bad); err == nil {
				s.Fatalf("reset %+v was accepted", bad)
			}
		}
		s.equal("a refused reset changed nothing", s.view("o").Status, journal.RunDone)
		s.mustReset("o", journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}})
		done(s, fl, "o", "42")
		s.equal("charged again", s.world.count("charge 42"), 2)
	})

	h.run(t, "a plain job is reset from its body, never resumed", func(s *suite) {
		var keys []string
		fail := error(errBoom)
		fl := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
			k, _ := workflow.CallKey(ctx)
			keys = append(keys, k)
			return "", fail
		})
		stops(s, fl, "j", "", workflow.StatusFailed)
		if _, err := inline(s, fl, "j", ""); !errors.Is(err, workflow.ErrMisuse) {
			s.Fatalf("a resumed job: %v", err)
		}
		if err := s.reset("j", journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, workflow.ErrMisuse) {
			s.Fatalf("a job reset from ~start: %v", err)
		}
		fail = workflow.Permanent(errBoom)
		s.mustReset("j", journal.ResetRequest{From: journal.FromBody})
		stops(s, fl, "j", "", workflow.StatusFailed)
		fail = nil
		s.mustReset("j", journal.ResetRequest{From: journal.FromBody})
		done(s, fl, "j", "")
		s.equal("keys", fmt.Sprint(keys[1] == keys[0], keys[2] == keys[0]+"~d1"), "true true")
	})

	h.run(t, "a signal taken after the point is offered again, unless dropped", func(s *suite) {
		fl := workflow.Define("ask", func(ctx workflow.Ctx, _ string) (string, error) {
			if _, err := do(ctx, "build", s.plain("build"), "x"); err != nil {
				return "", err
			}
			a, err := workflow.Wait(ctx, "one", approve, workflow.SinceReached())
			if err != nil {
				return "", err
			}
			b, err := workflow.Wait(ctx, "two", approve)
			return a + b, err
		}, workflow.Accepts(approve))
		stops(s, fl, "r", "", workflow.StatusWaiting)
		s.mustSend("r", "approve", `"1"`, "d1")
		s.mustSend("r", "approve", `"2"`, "d2")
		s.equal("output", done(s, fl, "r", ""), "12")
		s.clock.Advance(time.Hour)
		s.mustReset("r", journal.ResetRequest{From: "build#0"})
		s.equal("offered again in order, past SinceReached", done(s, fl, "r", ""), "12")
		s.mustReset("r", journal.ResetRequest{From: "two#0"})
		s.equal("a wait before the point keeps its signal", done(s, fl, "r", ""), "12")
		s.mustReset("r", journal.ResetRequest{From: "build#0", DropSignals: true})
		stops(s, fl, "r", "", workflow.StatusWaiting)
		s.mustSend("r", "approve", `"1"`, "d1")
		stops(s, fl, "r", "", workflow.StatusWaiting) // still a repeat
		s.mustSend("r", "approve", `"3"`)
		s.mustSend("r", "approve", `"4"`)
		s.equal("only new ones", done(s, fl, "r", ""), "34")
	})

	h.run(t, "a parallel call made before the point stays, one made after runs again", func(s *suite) {
		fl := workflow.Define("graph", func(ctx workflow.Ctx, _ string) (string, error) {
			a := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "thumbs", s.plain("thumbs"), "x") })
			th, err := a.Get(ctx)
			if err != nil {
				return "", err
			}
			b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "report", s.plain("report"), th) })
			return b.Get(ctx)
		})
		done(s, fl, "r", "")
		s.mustReset("r", journal.ResetRequest{From: "thumbs#0"})
		s.equal("built on the new thumbs", done(s, fl, "r", ""), "report thumbs x=3=4")
	})

	resetChildren(t, h)
	resetSagas(t, h)
	resetTwice(t, h)
	resetChildSagas(t, h)
	resetNames(t, h)
	refundKeys(t, h)
	keepNames(t, h)
	resetRefunds(t, h)

	h.run(t, "ResetFrom on RunInline", func(s *suite) {
		s.world.failNext("ship", errBoom)
		fl := order(s)
		stops(s, fl, "o", "42", workflow.StatusFailed)
		stops(s, fl, "o", "42", workflow.StatusFailed) // a resume returns the saved failure again
		s.equal("ships", s.world.asked("ship 42"), 1)
		done(s, fl, "o", "42", workflow.ResetFrom("ship#0"))
		s.equal("ships", s.world.asked("ship 42"), 2)
		if _, err := inline(s, fl, "o", "43", workflow.ResetFrom("ship#0")); !errors.Is(err, workflow.ErrKeyConflict) {
			s.Fatalf("a reset with another input: %v", err)
		}
	})
}

func resetChildren(t *testing.T, h Harness) {
	h.run(t, "a parent's reset starts the same child again, its keyed calls deduped", func(s *suite) {
		s.world.failNext("label", errBoom)
		child := s.payFlow()
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "check", s.plain("check"), in); err != nil {
				return "", err
			}
			return workflow.Call(ctx, "pay", child, in)
		})
		stops(s, fl, "o", "42", workflow.StatusFailed)
		id := s.child("o", "pay#0")
		s.mustReset("o", journal.ResetRequest{From: "pay#0"})
		done(s, fl, "o", "42")
		s.equal("the same child", s.child("o", "pay#0"), id)
		s.equal("its second attempt", s.view(id).Attempt, 2)
		s.equal("charged once", fmt.Sprint(s.world.asked("charge 42"), s.world.count("charge 42")), "2 1")
		s.equal("checked once", s.world.asked("check 42"), 1)
	})

	h.run(t, "a call declined in a child has a new key when the child starts again", func(s *suite) {
		fl := workflow.Define("buy", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", s.pay(), in) })
		s.world.failNext("charge", workflow.Permanent(errors.New("declined")))
		stops(s, fl, "b", "7", workflow.StatusFailed)
		s.mustReset("b", journal.ResetRequest{From: "pay#0"})
		done(s, fl, "b", "7")
		s.equal("the charge", s.keys("charge 7"), "1 effects, key ~d1") // a provider that keeps its answers says no for ever under the old one
	})

	h.run(t, "another input makes another child", func(s *suite) {
		amount := "100"
		job := workflow.Define("charge-job", func(ctx workflow.Ctx, in string) (string, error) { return s.world.call(ctx, "charge", in, true) })
		fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
			a, err := workflow.Run(ctx, "amount", func(context.Context) (string, error) { return amount, nil })
			if err != nil {
				return "", err
			}
			return workflow.Call(ctx, "pay", job, a)
		})
		s.equal("first", done(s, fl, "o", ""), "charge 100=1")
		old := s.child("o", "pay#0")
		amount = "90"
		s.mustReset("o", journal.ResetRequest{From: "amount#0"})
		s.equal("the corrected amount is really charged", done(s, fl, "o", ""), "charge 90=2")
		s.equal("the old child stays as it ended", s.view(old).Status, journal.RunDone)
		s.mustReset("o", journal.ResetRequest{From: "pay#0"})
		s.equal("the same input again is one request", done(s, fl, "o", ""), "charge 90=2")
	})

	h.run(t, "a Spawn made again names each child by its item", func(s *suite) {
		rows := []string{"a", "b", "c"}
		child := s.payFlow()
		fl := workflow.Define("payroll", func(ctx workflow.Ctx, _ string) (string, error) {
			in, err := workflow.Run(ctx, "rows", func(context.Context) ([]string, error) { return rows, nil })
			if err != nil {
				return "", err
			}
			g, err := workflow.Spawn(ctx, "pay", child, in)
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "paid", g.Done())
			return fmt.Sprint(r.Succeeded, r.Failed), err
		})
		done(s, fl, "p", "")
		rows = []string{"new", "a", "b2", "c"}
		s.mustReset("p", journal.ResetRequest{From: "rows#0"})
		s.equal("output", done(s, fl, "p", ""), "4 0")
		for _, in := range []string{"a", "b", "b2", "c", "new"} {
			s.equal("charges of "+in, s.world.count("charge "+in), 1)
		}
	})

	h.run(t, "KeepDone starts only the children that did not end done", func(s *suite) {
		s.world.failNext("resize", nil, errBoom)
		child := workflow.Define("resize", func(ctx workflow.Ctx, in string) (string, error) { return s.world.call(ctx, "resize", in, false) })
		fl := workflow.Define("album", func(ctx workflow.Ctx, _ string) (string, error) {
			g, err := workflow.Spawn(ctx, "resize", child, []string{"a", "b", "c"})
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "resized", g.Done())
			return fmt.Sprint(r.Succeeded, r.Failed), err
		})
		s.equal("first", done(s, fl, "a", ""), "2 1")
		s.mustReset("a", journal.ResetRequest{From: "resize#0", KeepDone: true})
		s.equal("then", done(s, fl, "a", ""), "3 0")
		s.equal("resizes", fmt.Sprint(s.world.asked("resize a"), s.world.asked("resize b"), s.world.asked("resize c")), "1 2 1")
	})

	h.run(t, "a parent's reset cancels live children, and an old end never reaches the new wait", func(s *suite) {
		child := workflow.Define("sign", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "ok", approve) }, workflow.Accepts(approve))
		fl := workflow.Define("release", func(ctx workflow.Ctx, _ string) (string, error) {
			g, err := workflow.Spawn(ctx, "sign", child, []string{"ann", "bo"}, workflow.Detach())
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "signed", g.Done())
			if err != nil {
				return "", err
			}
			return r.Children[0].Out + r.Children[1].Out, nil
		})
		stops(s, fl, "r", "", workflow.StatusWaiting)
		s.mustReset("r", journal.ResetRequest{From: "sign#0"})
		for _, c := range s.view("r").Past[len(s.view("r").Past)-1].Children {
			s.equal("a live child", s.view(string(c.Run)).Status, journal.RunCancelled)
		}
		stops(s, fl, "r", "", workflow.StatusWaiting) // two cancelled ends did not make a Done
		for _, c := range s.view("r").Children {
			s.mustSend(string(c.Run), "approve", `"y"`)
		}
		s.equal("output", done(s, fl, "r", ""), "yy")
	})

	h.run(t, "a reset from after a Spawn keeps its group open", func(s *suite) {
		child := workflow.Define("sign", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "ok", approve) }, workflow.Accepts(approve))
		fl := workflow.Define("release", func(ctx workflow.Ctx, _ string) (string, error) {
			g, err := workflow.Spawn(ctx, "sign", child, []string{"ann"})
			if err != nil {
				return "", err
			}
			if _, err := do(ctx, "prepare", s.plain("prepare"), "x"); err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "signed", g.Done())
			if err != nil {
				return "", err
			}
			return r.Children[0].Out, nil
		})
		stops(s, fl, "r", "", workflow.StatusWaiting)
		s.mustReset("r", journal.ResetRequest{From: "prepare#0"})
		id := s.child("r", "sign#0")
		s.equal("the child runs on", s.view(id).Status, journal.RunWaiting)
		s.mustSend(id, "approve", `"y"`)
		s.equal("output", done(s, fl, "r", ""), "y")
	})

	h.run(t, "a child is reset alone only while its parent has not taken its end", func(s *suite) {
		s.world.failNext("a", errBoom)
		child := workflow.Define("two", func(ctx workflow.Ctx, in string) (string, error) {
			if in == "wait" {
				return workflow.Wait(ctx, "ok", approve)
			}
			return do(ctx, "a", s.plain("a"), in)
		}, workflow.Accepts(approve))
		fl := workflow.Define("group", func(ctx workflow.Ctx, _ string) (string, error) {
			g, err := workflow.Spawn(ctx, "kids", child, []string{"x", "wait"})
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "w", g.Done())
			return fmt.Sprint(r.Succeeded, r.Failed), err
		})
		stops(s, fl, "p", "", workflow.StatusWaiting)
		kids := s.view("p").Children
		failed, waiting := string(kids[0].Run), string(kids[1].Run)
		s.mustReset(failed, journal.ResetRequest{From: "a#0"}) // its end is withdrawn from the group
		s.mustSend(waiting, "approve", `"y"`)
		s.equal("the new end counts, the old does not", done(s, fl, "p", ""), "2 0")
		err := s.reset(failed, journal.ResetRequest{From: "a#0"})
		if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "kids#0") {
			s.Fatalf("a child whose end was taken: %v", err)
		}
		s.equal("and nothing changed", s.view(failed).Status, journal.RunDone)
	})
}

// resetSagas are resets of runs whose effects were compensated.
func resetSagas(t *testing.T, h Harness) {
	saga := func(s *suite) workflow.Flow[string, string] {
		return workflow.Define("place", func(ctx workflow.Ctx, in string) (string, error) {
			type undo struct {
				name string
				ref  workflow.CallRef
			}
			var undos []undo
			step := func(name, back string) error {
				if _, err := do(ctx, name, s.keyed(name), in); err != nil {
					return err
				}
				if ref, ok := workflow.LastCall(ctx); ok && back != "" {
					undos = append(undos, undo{back, ref})
				}
				return nil
			}
			err := step("charge", "refund")
			if err == nil {
				err = step("reserve", "release")
			}
			if err == nil {
				err = step("courier", "")
			}
			if err == nil {
				return "shipped", nil
			}
			for i := len(undos) - 1; i >= 0; i-- {
				u := undos[i]
				if _, uerr := do(workflow.Compensating(ctx, u.ref), u.name, s.keyed(u.name), in); uerr != nil {
					return "", errors.Join(err, uerr)
				}
			}
			return "", err
		})
	}

	h.run(t, "a reset never keeps an effect whose compensation it forgets", func(s *suite) {
		s.world.failNext("courier", errBoom)
		fl := saga(s)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.equal("refund links to the charge", s.record("o", "refund#0").Compensates, "charge#0")
		plan, err := journal.PlanReset(s.view("o"), journal.ResetRequest{From: "courier#0"}, s.read)
		if err != nil {
			s.Fatal(err)
		}
		s.equal("the plan says where it starts", fmt.Sprint(plan.From, " ", plan.Why != ""), "charge#0 true")
		s.mustReset("o", journal.ResetRequest{From: "courier#0"})
		s.equal("moved", s.view("o").Attempts[0].From, "charge#0")
		s.equal("output", done(s, fl, "o", "7"), "shipped")
		k := s.world.keysOf("charge 7")
		s.equal("a new charge under a new key", fmt.Sprint(s.world.count("charge 7"), k[1] == k[0]+"~d1"), "2 true")
		s.equal("the reservation too", s.world.count("reserve 7"), 2)
	})

	h.run(t, "KeepCompensated leaves the point where it is", func(s *suite) {
		s.world.failNext("courier", errBoom)
		fl := saga(s)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		plan, err := journal.PlanReset(s.view("o"), journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"charge#0", "reserve#0"}}, s.read)
		if err != nil {
			s.Fatal(err)
		}
		s.equal("the plan warns", fmt.Sprint(plan.Unsafe["charge#0"]), "[refund#0]")
		s.mustReset("o", journal.ResetRequest{From: "courier#0", KeepCompensated: []string{"charge#0", "reserve#0"}})
		done(s, fl, "o", "7")
		s.equal("charges", s.world.asked("charge 7"), 1)
	})

	h.run(t, "an unknown compensation refuses the reset", func(s *suite) {
		s.world.failNext("courier", errBoom)
		s.world.failNext("refund", errBoom) // timed out: nobody knows
		fl := saga(s)
		stops(s, fl, "o", "7", workflow.StatusFailed)
		before := s.dump("o")
		err := s.reset("o", journal.ResetRequest{From: "courier#0"})
		if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "refund#0") {
			s.Fatalf("reset: %v", err)
		}
		s.equal("nothing changed", s.dump("o") == before, true)
		s.mustReset("o", journal.ResetRequest{From: "refund#0"})
		stops(s, fl, "o", "7", workflow.StatusFailed)
		s.equal("the refund went through under its old key", fmt.Sprint(s.world.count("refund 7"), s.world.distinctKeys("refund 7")), "1 1")
		s.equal("released once", s.world.asked("release 7"), 1)
	})

	h.run(t, "a compensated child gets a new identity", func(s *suite) {
		s.world.failNext("ship", errBoom)
		book := workflow.Define("book", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "book", s.keyed("book"), in) })
		keep := workflow.Define("keep", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "keep", s.keyed("keep"), in) })
		fl := workflow.Define("trip", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Call(ctx, "book", book, in); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := workflow.Call(ctx, "keep", keep, in); err != nil {
				return "", err
			}
			_, err := do(ctx, "ship", s.keyed("ship"), in)
			if err != nil {
				_, uerr := do(workflow.Compensating(ctx, ref), "cancel-booking", s.keyed("cancel-booking"), in)
				return "", errors.Join(err, uerr)
			}
			return "ok", nil
		})
		stops(s, fl, "t", "7", workflow.StatusFailed)
		old, kept := s.child("t", "book#0"), s.child("t", "keep#0")
		s.mustReset("t", journal.ResetRequest{From: "ship#0"})
		done(s, fl, "t", "7")
		s.equal("booked again", s.world.count("book 7"), 2)
		s.equal("a new child", s.child("t", "book#0") != old, true)
		s.equal("the other child is the same one", s.child("t", "keep#0"), kept)
		s.equal("and deduped", s.world.count("keep 7"), 1)
	})
}
