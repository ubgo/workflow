package journaltest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// checkedOrder checks, charges and ships.
func (s *suite) checkedOrder() workflow.Flow[string, string] {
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

// resetCases reset a run that calls no child.
var resetCases = slices.Concat(
	[]suiteCase{
		{"a reset keeps what came before and sends the old keys again", resetSendsTheOldKeysAgain},
		{"keys stay the same over many resets, from any point", keysStayTheSameOverResets},
		{"a definite decline moves the key on, an unknown outcome does not", definiteDeclineMovesTheKeyOn},
		{"a decline under a key that did its work before leaves the key as it is", declineAfterTheWorkKeepsTheKey},
		{"a decline of one input never moves another input's key", declineMovesNoOtherInputsKey},
		{"a shifted list moves no other item's key", shiftedListMovesNoKey},
		{"a Run's key is new at each reset, and its record keeps its own", runCallsKeyIsNewAtEachReset},
		{"NextKey gives a call a new key, and is refused where it means nothing", nextKeyGivesANewKey},
		{"a plain job is reset from its body, never resumed", plainJobIsResetFromItsBody},
		{"a signal taken after the point is offered again, unless dropped", takenSignalIsOfferedAgain},
		{"a signal that SinceReached passed over is passed over again after a reset", passedOverSignalStaysSo},
		{"a parallel call made before the point stays, one made after runs again", parallelCallBeforeThePointStays},
	},
	resetChildCases,
	resetCompensationCases,
	forwardCases,
	[]suiteCase{
		{"ResetFrom on RunInline", resetFromOnRunInline},
	},
)

func resetSendsTheOldKeysAgain(s *suite) {
	s.world.failNext("ship", errBoom)
	fl := s.checkedOrder()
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
}

func keysStayTheSameOverResets(s *suite) {
	fl := s.checkedOrder()
	done(s, fl, "o", "42")
	for _, from := range []string{"ship#0", "check#0", "charge#0", journal.FromStart} {
		s.mustReset("o", journal.ResetRequest{From: from})
		done(s, fl, "o", "42")
	}
	s.equal("asked", s.world.asked("charge 42"), 4)
	s.equal("one key, one charge", fmt.Sprint(s.world.distinctKeys("charge 42"), s.world.count("charge 42")), "1 1")
}

func definiteDeclineMovesTheKeyOn(s *suite) {
	fl := s.checkedOrder()
	s.world.failNext("charge", workflow.Permanent(errBoom), errBoom)
	stops(s, fl, "o", "42", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "charge#0"})
	stops(s, fl, "o", "42", workflow.StatusFailed) // an unmarked error: nobody knows
	s.mustReset("o", journal.ResetRequest{From: "charge#0"})
	done(s, fl, "o", "42")
	k := s.world.keysOf("charge 42")
	s.equal("after the decline", k[1], k[0]+"~d1")
	s.equal("after the unknown outcome", k[2], k[1])
}

// declineAfterTheWorkKeepsTheKey: the provider did the charge, forgot the key, and
// then refused it. For the run's own call and for a child that starts again.
func declineAfterTheWorkKeepsTheKey(s *suite) {
	child := s.payFlow()
	fl := workflow.Define("twice", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", child, "kid"); err != nil {
			return "", err
		}
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		return do(ctx, "ship", s.keyed("ship"), in)
	})
	no := workflow.Permanent(errBoom)
	s.world.failNext("ship", errBoom)
	stops(s, fl, "o", "42", workflow.StatusFailed)
	s.world.failNext("charge", no)
	s.mustReset("o", journal.ResetRequest{From: "charge#0"})
	stops(s, fl, "o", "42", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "charge#0"})
	s.world.failNext("ship", errBoom)
	stops(s, fl, "o", "42", workflow.StatusFailed)
	k := s.world.keysOf("charge 42")
	s.equal("the same key after the refusal", fmt.Sprint(len(k), k[1] == k[0], k[2] == k[0]), "3 true true")

	s.world.failNext("charge", no)
	s.mustReset("o", journal.ResetRequest{From: "pay#0"})
	stops(s, fl, "o", "42", workflow.StatusFailed)
	s.mustReset("o", journal.ResetRequest{From: "pay#0"})
	done(s, fl, "o", "42")
	k = s.world.keysOf("charge kid")
	s.equal("the same key in the child", fmt.Sprint(len(k), k[1] == k[0], k[2] == k[0]), "3 true true")
}

func declineMovesNoOtherInputsKey(s *suite) {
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
}

func shiftedListMovesNoKey(s *suite) {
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
}

func runCallsKeyIsNewAtEachReset(s *suite) {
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
}

func nextKeyGivesANewKey(s *suite) {
	fl := s.checkedOrder()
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
}

func plainJobIsResetFromItsBody(s *suite) {
	var keys []string
	fail := error(errBoom)
	fl := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
		k, _ := workflow.CallKey(ctx)
		keys = append(keys, k)
		return "", fail
	})
	stops(s, fl, "j", "", workflow.StatusFailed)
	stops(s, fl, "j", "", workflow.StatusFailed) // run again it says why it failed, and does nothing
	s.equal("the body ran", len(keys), 1)
	v := s.view("j")
	if _, err := s.store.Begin(context.Background(), journal.BeginRequest{
		Run:     "j",
		Flow:    "job",
		Version: 1,
		Input:   v.Input,
		InputFP: v.StartFP,
		KeyHash: v.KeyHash,
		Resume:  true,
		Now:     s.clock.Now(),
	}); !errors.Is(err, workflow.ErrMisuse) {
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
}

func takenSignalIsOfferedAgain(s *suite) {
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
}

func passedOverSignalStaysSo(s *suite) {
	begin := workflow.NewSignal[string]("begin")
	fl := workflow.Define("ask", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Wait(ctx, "begin", begin); err != nil {
			return "", err
		}
		a, err := workflow.Wait(ctx, "one", approve, workflow.SinceReached())
		if err != nil {
			return "", err
		}
		b, err := workflow.Wait(ctx, "two", approve)
		return a + b, err
	}, workflow.Accepts(approve, begin))
	stops(s, fl, "r", "", workflow.StatusWaiting)
	s.mustSend("r", "approve", `"old"`)
	s.clock.Advance(time.Hour)
	s.mustSend("r", "begin", `""`)
	stops(s, fl, "r", "", workflow.StatusWaiting)
	s.mustSend("r", "approve", `"new"`)
	s.equal("the first wait passes over the old one", done(s, fl, "r", ""), "newold")
	for range 2 { // the second time the signals were offered again before
		s.clock.Advance(time.Hour)
		s.mustReset("r", journal.ResetRequest{From: "one#0"})
		s.equal("each wait takes what it took the last time", done(s, fl, "r", ""), "newold")
	}
}

func parallelCallBeforeThePointStays(s *suite) {
	fl := workflow.Define("graph", func(ctx workflow.Ctx, _ string) (string, error) {
		early := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "scan", s.plain("scan"), "x") })
		if _, err := early.Get(ctx); err != nil {
			return "", err
		}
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
	s.equal("built on the new thumbs", done(s, fl, "r", ""), "report thumbs x=4=5")
	s.equal("the call before the point, and the point", fmt.Sprint(s.world.asked("scan x"), s.world.asked("thumbs x")), "1 2")
}

func resetFromOnRunInline(s *suite) {
	s.world.failNext("ship", errBoom)
	fl := s.checkedOrder()
	stops(s, fl, "o", "42", workflow.StatusFailed)
	stops(s, fl, "o", "42", workflow.StatusFailed) // a resume returns the saved failure again
	s.equal("ships", s.world.asked("ship 42"), 1)
	done(s, fl, "o", "42", resetFrom("ship#0"))
	s.equal("ships", s.world.asked("ship 42"), 2)
	if _, err := inline(s, fl, "o", "43", resetFrom("ship#0")); !errors.Is(err, workflow.ErrKeyConflict) {
		s.Fatalf("a reset with another input: %v", err)
	}
}

// resetChildCases reset a run over its children.
var resetChildCases = []suiteCase{
	{"a parent's reset starts the same child again, its keyed calls deduped", parentResetStartsTheSameChild},
	{"the plan of a run that nothing changed has one mark, also from a store opened anew", unchangedRunHasOneMark},
	{"a call declined in a child has a new key when the child starts again", declinedCallInAChildHasANewKey},
	{"another input makes another child", anotherInputMakesAnotherChild},
	{"a Spawn made again names each child by its item", spawnMadeAgainNamesChildrenByItem},
	{"KeepDone starts only the children that did not end done", keepDoneStartsOnlyTheOthers},
	{"a parent's reset cancels live children, and an old end never reaches the new wait", parentResetCancelsLiveChildren},
	{"a reset from after a Spawn keeps its group open", resetAfterASpawnKeepsItsGroup},
	{"a child is reset alone only while its parent has not taken its end", childIsResetAloneBeforeItsEndIsTaken},
}

// unchangedRunHasOneMark: an order called a child that paid and then failed. Nobody
// touches it, so each plan of a reset has the same mark, or an operator who took time to
// read would be refused for nothing.
func unchangedRunHasOneMark(s *suite) {
	s.world.failNext("label", errBoom)
	child := s.payFlow()
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", child, in) })
	stops(s, fl, "o", "42", workflow.StatusFailed)
	marks := map[string]bool{}
	for range 3 {
		for _, req := range []journal.ResetRequest{{From: "pay#0"}, {From: "pay#0", NextKey: []string{"pay#0"}}} {
			p, err := journal.PlanReset(s.view("o"), req, s.read)
			if err != nil || p.Mark == "" {
				s.Fatalf("the plan has the mark %q: %v", p.Mark, err)
			}
			marks[p.Mark] = true
		}
		s.reopen()
	}
	s.equal("the marks of two requests, each planned three times", len(marks), 2)
}

func parentResetStartsTheSameChild(s *suite) {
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
}

func declinedCallInAChildHasANewKey(s *suite) {
	fl := workflow.Define("buy", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", s.pay(), in) })
	s.world.failNext("charge", workflow.Permanent(errors.New("declined")))
	stops(s, fl, "b", "7", workflow.StatusFailed)
	s.mustReset("b", journal.ResetRequest{From: "pay#0"})
	done(s, fl, "b", "7")
	s.equal("the charge", s.keys("charge 7"), "1 effects, key ~d1") // a provider that keeps its answers says no for ever under the old one
}

func anotherInputMakesAnotherChild(s *suite) {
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
}

func spawnMadeAgainNamesChildrenByItem(s *suite) {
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
}

func keepDoneStartsOnlyTheOthers(s *suite) {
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
}

func parentResetCancelsLiveChildren(s *suite) {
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
}

func resetAfterASpawnKeepsItsGroup(s *suite) {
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
}

func childIsResetAloneBeforeItsEndIsTaken(s *suite) {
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
}

// placedOrder charges, reserves and asks the courier; when a step fails it undoes
// the steps before it, newest first.
func (s *suite) placedOrder() workflow.Flow[string, string] {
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

// resetCompensationCases reset a run that has given something back, or that may
// have to.
var resetCompensationCases = []suiteCase{
	{"an unknown compensation refuses the reset", unknownCompensationRefusesTheReset},
}

func unknownCompensationRefusesTheReset(s *suite) {
	s.world.failNext("courier", errBoom)
	s.world.failNext("refund", errBoom) // timed out: nobody knows
	fl := s.placedOrder()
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
}
