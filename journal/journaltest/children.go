package journaltest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// payFlow is a child that loads, charges and labels one order.
func (s *suite) payFlow(opts ...workflow.DefineOption) workflow.Flow[string, string] {
	return workflow.Define("payment", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		return do(ctx, "label", s.keyed("label"), in)
	}, opts...)
}

// childCases are Call and Spawn: what a child does for its parent.
var childCases = []suiteCase{
	{"Call starts one child and returns its result", callStartsOneChild},
	{"a child's failure is the parent's to handle", childFailureIsForTheParent},
	{"a child that did more than it was refused does not say that nothing was done", refusedChildSaysWhatIsLeft},
	{"a Call's Timeout cancels the child", callTimeoutCancelsTheChild},
	{"a child that snoozes past its Call's Timeout is cancelled at the deadline", childSnoozingPastCallTimeoutIsCancelled},
	{"a child's end that arrives during the pass, in time, beats a deadline that passes in it", childEndInTimeBeatsDeadline},
	{"Spawn is one record and Done comes once", spawnIsOneRecord},
	{"an empty Spawn is done at once", emptySpawnIsDoneAtOnce},
	{"ReportEach reports the earliest first, and the rest are cancelled at the close", reportEachReportsEarliestFirst},
	{"Detach lets children outlive the parent", detachedChildrenOutliveTheParent},
	{"a parent that ends cancels the children it left, and its page names each", endedParentCancelsItsChildren},
	{"a changed child stops the parent that waits on it, and wakes it when it goes on", changedChildStopsItsWaitingParent},
	{"a changed child leaves a parent that does not wait on it alone", changedChildLeavesOtherParentsAlone},
	{"equal children are told apart by occurrence, others by their item", equalChildrenAreToldApart},
	{"a child waits for a person, and the parent with it", childWaitsForAPerson},
}

func callStartsOneChild(s *suite) {
	child := s.payFlow()
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Call(ctx, "pay", child, in)
		if err != nil {
			return "", err
		}
		return out, workflow.Sleep(ctx, "z", time.Hour)
	})
	s.equal("output", done(s, fl, "o", "42"), "label 42=2")
	s.equal("charges", s.world.asked("charge 42"), 1)
	c := s.view(s.child("o", "pay#0"))
	s.equal("the child", fmt.Sprint(c.Status, " ", c.Parent.Run), "done o")
	s.equal("the child's key is on the record", s.record("o", "pay#0").Child, c.Key)
}

func childFailureIsForTheParent(s *suite) {
	s.world.failNext("charge", workflow.Permanent(errBoom))
	child := s.payFlow()
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "pay", child, in)
		var re *workflow.RunError
		if !errors.As(err, &re) || re.Status != workflow.StatusFailed || !workflow.IsPermanent(err) {
			return "", fmt.Errorf("the parent got %w", err)
		}
		if err := workflow.Sleep(ctx, "z", time.Hour); err != nil {
			return "", err
		}
		return "handled", nil
	})
	s.equal("output", done(s, fl, "o", "42"), "handled")
}

func refusedChildSaysWhatIsLeft(s *suite) {
	s.world.failNext("label", workflow.Permanent(errBoom))
	child := s.payFlow()
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "pay", child, in)
		if serr := workflow.Sleep(ctx, "z", time.Hour); serr != nil {
			return "", serr
		}
		return fmt.Sprintf("permanent %v: %v", workflow.IsPermanent(err), err), nil
	})
	s.equal("output", done(s, fl, "o", "42"), "permanent false: pay#0: label#0: boom; may still stand: charge#0 (undo.Plan says what does)")
}

func callTimeoutCancelsTheChild(s *suite) {
	child := workflow.Define("slow", func(ctx workflow.Ctx, _ string) (string, error) {
		return "", workflow.Sleep(ctx, "z", 100*time.Hour)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "pay", child, in, workflow.Timeout(time.Hour))
		if !errors.Is(err, workflow.ErrTimeout) {
			return "", fmt.Errorf("got %w", err)
		}
		if st := s.view(s.child("o", "pay#0")).Status; st != journal.RunCancelled { // now, not when the parent ends
			return "", fmt.Errorf("the child is %s", st)
		}
		return "gave up", nil
	})
	s.equal("output", done(s, fl, "o", "42"), "gave up")
	s.equal("waited", s.clock.Now().Sub(epoch), time.Hour)
	s.equal("the child", s.view(s.child("o", "pay#0")).Status, journal.RunCancelled)
}

func childSnoozingPastCallTimeoutIsCancelled(s *suite) {
	s.world.failNext("quota", workflow.Snooze(48*time.Hour))
	child := workflow.Define("snoozer", func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "quota", s.plain("quota"), in) })
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "pay", child, in, workflow.Timeout(time.Hour))
		if !errors.Is(err, workflow.ErrTimeout) {
			return "", fmt.Errorf("got %w", err)
		}
		return "gave up", nil
	})
	s.equal("output", done(s, fl, "o", "x"), "gave up")
	s.equal("waited", s.clock.Now().Sub(epoch), time.Hour)
	s.equal("tries", s.world.asked("quota x"), 1)
	s.equal("the child", s.view(s.child("o", "pay#0")).Status, journal.RunCancelled)
}

func childEndInTimeBeatsDeadline(s *suite) {
	child := workflow.Define("asks", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Wait(ctx, "ok", approve)
	}, workflow.Accepts(approve))
	passes := 0
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if passes++; passes == 2 { // after this pass read its signals
			kid := s.child("o", "pay#0")
			c := s.view(kid)
			s.mustSend(kid, "approve", `"in time"`)
			at, _ := journal.ParseAddress(c.Parent.Address)
			end, err := json.Marshal(journal.ChildEnd{Ref: journal.ChildRef{Flow: c.Flow, ID: c.Run, Key: c.Key}, Status: journal.RunDone, Out: []byte(`"in time"`)})
			if err != nil {
				return "", err
			}
			s.mustSend("o", at.EndSignal(), string(end))
			s.clock.Advance(2 * time.Hour)
		}
		tick := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return do(ctx, "tick", s.keyed("tick"), in, attempts(2))
		}) // its backoff ends the first pass long before the deadline
		out, err := workflow.Call(ctx, "pay", child, in, workflow.Timeout(time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			return "timeout", nil
		}
		_, terr := tick.Get(ctx)
		return out, errors.Join(err, terr)
	})
	s.world.failNext("tick", errBoom)
	s.equal("output", done(s, fl, "o", "42"), "in time")
}

func spawnIsOneRecord(s *suite) {
	s.world.failNext("resize", nil, errBoom)
	child := workflow.Define("resize", func(ctx workflow.Ctx, in string) (string, error) { return s.world.call(ctx, "resize", in, false) })
	var last workflow.GroupResult[string]
	fl := workflow.Define("album", func(ctx workflow.Ctx, _ string) (string, error) {
		g, err := workflow.Spawn(ctx, "resize", child, []string{"a", "b", "c"})
		if err != nil {
			return "", err
		}
		last, err = workflow.Wait(ctx, "resized", g.Done())
		if err != nil {
			return "", err
		}
		if last.Children[1].Ref.Key != g.Child(1).Key || g.Size() != 3 {
			return "", errors.New("refs differ")
		}
		return "ok", workflow.Sleep(ctx, "z", time.Hour)
	})
	done(s, fl, "a", "")
	s.equal("counts", fmt.Sprint(last.Succeeded, last.Failed, last.Cancelled), "2 1 0")
	s.equal("results", fmt.Sprint(last.Children[0].Out, " ", last.Children[1].Err, " ", last.Children[2].Out), "resize a=1 boom resize c=2")
	s.equal("records", len(s.view("a").Records), 4) // spawn, wait, sleep, the kept Done
}

func emptySpawnIsDoneAtOnce(s *suite) {
	child := s.payFlow()
	fl := workflow.Define("none", func(ctx workflow.Ctx, _ string) (int, error) {
		g, err := workflow.Spawn(ctx, "none", child, nil)
		if err != nil {
			return 0, err
		}
		r, err := workflow.Wait(ctx, "w", g.Done())
		return len(r.Children), err
	})
	s.equal("children", done(s, fl, "r", ""), 0)
}

func reportEachReportsEarliestFirst(s *suite) {
	quote := workflow.Define("quote", func(ctx workflow.Ctx, in string) (string, error) {
		if in == "slow" {
			return workflow.Wait(ctx, "ok", approve)
		}
		return in, nil
	}, workflow.Accepts(approve))
	fl := workflow.Define("quotes", func(ctx workflow.Ctx, _ string) (string, error) {
		g, err := workflow.Spawn(ctx, "ask", quote, []string{"slow", "x", "y"}, workflow.ReportEach())
		if err != nil {
			return "", err
		}
		out := ""
		for range 2 {
			q, err := workflow.Wait(ctx, "quote", g.Ended())
			if err != nil {
				return "", err
			}
			out += q.Out
		}
		return out, nil
	})
	s.equal("output", done(s, fl, "r", ""), "xy")
	v := s.view("r")
	s.equal("the slow one", s.view(string(v.Children[0].Run)).Status, journal.RunCancelled)
	s.equal("the run page says so", len(v.Page), 1)
}

func detachedChildrenOutliveTheParent(s *suite) {
	child := workflow.Define("waits", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "ok", approve) }, workflow.Accepts(approve))
	fl := workflow.Define("fire", func(ctx workflow.Ctx, _ string) (string, error) {
		_, err := workflow.Spawn(ctx, "go", child, []string{"x"}, workflow.Detach())
		return "", err
	})
	done(s, fl, "r", "")
	s.equal("the child", s.view(s.child("r", "go#0")).Status, journal.RunWaiting)
}

func endedParentCancelsItsChildren(s *suite) {
	child := workflow.Define("waits", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "ok", approve) }, workflow.Accepts(approve))
	fl := workflow.Define("forgets", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Spawn(ctx, "stays", child, []string{"x"}, workflow.Detach()); err != nil {
			return "", err
		}
		_, err := workflow.Spawn(ctx, "go", child, []string{"x", "y"})
		return "", err
	})
	done(s, fl, "r", "")
	var want, got []string
	for _, c := range s.view("r").Children {
		status := journal.RunWaiting // the detached one goes on
		if c.Record == "go#0" {
			status = journal.RunCancelled
			want = append(want, fmt.Sprintf("child %s cancelled with its parent", c.Run))
		}
		s.equal("child of "+c.Record, s.view(string(c.Run)).Status, status)
	}
	for _, r := range s.view("r").Page {
		var line journal.EventLine
		if err := json.Unmarshal(r.Output, &line); err != nil {
			s.Fatal(err)
		}
		got = append(got, line.Msg)
	}
	slices.Sort(want)
	slices.Sort(got)
	s.equal("children cancelled", len(want), 2)
	s.equal("the parent's page", fmt.Sprint(got), fmt.Sprint(want))
}

func changedChildStopsItsWaitingParent(s *suite) {
	mk := func(id string) workflow.Flow[string, string] {
		return workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, id, s.plain("a"), in); err != nil {
				return "", err
			}
			return workflow.Wait(ctx, "ok", approve)
		}, workflow.Accepts(approve))
	}
	parent := func(c workflow.Flow[string, string]) workflow.Flow[string, string] {
		return workflow.Define("parent", func(ctx workflow.Ctx, in string) (string, error) {
			out, err := workflow.Call(ctx, "c", c, in)
			if err != nil {
				_, _ = do(ctx, "refund", s.plain("refund"), in)
			}
			return out, err
		})
	}
	good, bad := parent(mk("a")), parent(mk("renamed"))
	stops(s, good, "p", "x", workflow.StatusWaiting)
	err := stops(s, bad, "p", "x", workflow.StatusChanged, workflow.ErrChanged)
	s.equal("no compensation ran", s.world.asked("refund x"), 0)
	id := s.child("p", "c#0")
	s.equal("the child", s.view(id).Status, journal.RunChanged)
	if want := "child " + id; !strings.Contains(err.Error(), want) {
		s.Fatalf("%q does not name %q", err, want)
	}
	s.mustSend(id, "approve", `"yes"`)
	if _, err := s.store.Begin(context.Background(), s.resumeRequest(mk("a"), id)); err != nil {
		s.Fatal(err)
	}
	s.equal("the parent is due again", s.view("p").Status, journal.RunQueued)
}

func changedChildLeavesOtherParentsAlone(s *suite) {
	mk := func(id string) workflow.Flow[string, string] {
		return workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, id, s.plain("a"), in); err != nil {
				return "", err
			}
			return workflow.Wait(ctx, "ok", approve)
		}, workflow.Accepts(approve))
	}
	parent := func(c workflow.Flow[string, string]) workflow.Flow[string, string] {
		return workflow.Define("parent", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Spawn(ctx, "c", c, []string{in}); err != nil {
				return "", err
			}
			return workflow.Wait(ctx, "mine", reject)
		}, workflow.Accepts(reject))
	}
	stops(s, parent(mk("a")), "p", "x", workflow.StatusWaiting)
	stops(s, parent(mk("renamed")), "p", "x", workflow.StatusWaiting)
	s.equal("the child", s.view(s.child("p", "c#0")).Status, journal.RunChanged)
	s.equal("a line on the parent's page", len(s.view("p").Page) > 0, true)
}

func equalChildrenAreToldApart(s *suite) {
	child := s.payFlow()
	fl := workflow.Define("pays", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", child, "a"); err != nil {
			return "", err
		}
		if _, err := workflow.Call(ctx, "pay", child, "a"); err != nil {
			return "", err
		}
		g, err := workflow.Spawn(ctx, "all", child, []string{"b", "b", "c"})
		if err != nil {
			return "", err
		}
		_, err = workflow.Wait(ctx, "w", g.Done())
		return "", err
	})
	done(s, fl, "r", "")
	s.equal("children", len(s.view("r").Children), 5)
	s.equal("charges", fmt.Sprint(s.world.count("charge a"), s.world.count("charge b"), s.world.count("charge c")), "2 2 1")
}

func childWaitsForAPerson(s *suite) {
	child := workflow.Define("sign", func(ctx workflow.Ctx, who string) (string, error) {
		v, err := workflow.Wait(ctx, "ok", approve)
		return who + ":" + v, err
	}, workflow.Accepts(approve))
	fl := workflow.Define("release", func(ctx workflow.Ctx, _ string) (string, error) {
		g, err := workflow.Spawn(ctx, "sign", child, []string{"ann", "bo"})
		if err != nil {
			return "", err
		}
		r, err := workflow.Wait(ctx, "signed", g.Done())
		if err != nil {
			return "", err
		}
		return r.Children[0].Out + " " + r.Children[1].Out, nil
	})
	err := stops(s, fl, "r", "", workflow.StatusWaiting)
	if s.h.Hosted == nil { // the words are RunInline's
		s.equal("it says what it waits for", strings.HasSuffix(err.Error(), "for the children of sign#0"), true)
	}
	s.reopen()
	for i, c := range s.view("r").Children {
		s.mustSend(string(c.Run), "approve", fmt.Sprintf(`"%d"`, i))
	}
	s.equal("output", done(s, fl, "r", ""), "ann:0 bo:1")
}

func (s *suite) resumeRequest(fl workflow.Definition, run string) journal.BeginRequest {
	v := s.view(run)
	return journal.BeginRequest{Run: v.Run, Flow: fl.Name(), Version: fl.Version(), Input: v.StartInput, Resume: true, Now: s.clock.Now()}
}
