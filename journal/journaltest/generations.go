package journaltest

import (
	"context"
	"fmt"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

type ticket struct {
	ID    string
	Seen  string
	Round int
}

// ticketFlow takes two events per generation, until "close".
func (s *suite) ticketFlow(opts ...workflow.DefineOption) workflow.Flow[ticket, string] {
	events := workflow.NewSignal[string]("event")
	self := workflow.Ref[ticket, string]("ticket")
	return workflow.Define("ticket", func(ctx workflow.Ctx, t ticket) (string, error) {
		if _, err := do(ctx, "open", s.keyed("open"), fmt.Sprint(t.Round)); err != nil {
			return "", err
		}
		for range 2 {
			ev, err := workflow.Wait(ctx, "event", events)
			if err != nil {
				return "", err
			}
			if t.Seen += ev; ev == "." {
				i := workflow.Info(ctx)
				return fmt.Sprintf("%s g%d v%d p%d", t.Seen, i.Generation, i.Version, i.PrevPin), nil
			}
		}
		t.Round++
		return "", self.ContinueAsNew(ctx, t)
	}, append(opts, workflow.Accepts(events))...)
}

// generationCases are flows that go on as new.
var generationCases = []suiteCase{
	{"ContinueAsNew carries its state and every untaken signal", continueAsNewCarriesSignals},
	{"a delivery id is a repeat in every generation", deliveryIDIsARepeatInEveryGeneration},
	{"a reset keeps the delivery ids of its generation", resetKeepsTheDeliveryIDs},
	{"a generation keeps the run's pin unless the newer body opts in", generationKeepsThePin},
	{"a parent's reset starts a continued child from generation 1 with its whole stream", parentResetRestartsAContinuedChild},
	{"an operator's reset stays inside the current generation", operatorResetStaysInTheGeneration},
	{"a stale lease settles no generation", staleLeaseSettlesNoGeneration},
}

func continueAsNewCarriesSignals(s *suite) {
	fl := s.ticketFlow()
	in := ticket{ID: "t"}
	stops(s, fl, "t", in, workflow.StatusWaiting)
	first := s.view("t")
	for _, e := range []string{"a", "b", "c", "d", "e", "."} {
		s.mustSend("t", "event", fmt.Sprintf("%q", e), "evt-"+e)
	}
	s.equal("output", done(s, fl, "t", in), "abcde. g3 v1 p1")
	v := s.view("t")
	s.equal("generation", fmt.Sprint(v.Generation, v.Attempt, len(v.Past)), "3 1 2")
	s.equal("another instance, the first kept", fmt.Sprint(v.Instance != first.Instance, v.FirstInstance == first.Instance), "true true")
	s.equal("the start input is the run's identity", string(v.StartInput), string(first.StartInput))
	s.equal("each generation's requests are its own", s.world.asked("open 0")+s.world.asked("open 1")+s.world.asked("open 2"), 3)
}

func deliveryIDIsARepeatInEveryGeneration(s *suite) {
	fl := s.ticketFlow()
	in := ticket{ID: "t"}
	stops(s, fl, "t", in, workflow.StatusWaiting)
	for _, e := range []string{"a", "b"} {
		s.mustSend("t", "event", fmt.Sprintf("%q", e), "evt-"+e)
	}
	stops(s, fl, "t", in, workflow.StatusWaiting)
	s.equal("generation", s.view("t").Generation, 2)
	s.mustSend("t", "event", `"a"`, "evt-a")
	s.mustSend("t", "event", `"."`)
	s.equal("output", done(s, fl, "t", in), "ab. g2 v1 p1")
}

// With DropSignals the signal a wait took is gone for good, and the same delivery
// does not bring it back.
func resetKeepsTheDeliveryIDs(s *suite) {
	fl := s.ticketFlow()
	in := ticket{ID: "t"}
	for run, drop := range map[string]bool{"t1": false, "t2": true} {
		stops(s, fl, run, in, workflow.StatusWaiting)
		for _, e := range []string{"a", "b", "c"} {
			s.mustSend(run, "event", fmt.Sprintf("%q", e), "evt-"+e)
		}
		stops(s, fl, run, in, workflow.StatusWaiting)
		s.mustReset(run, journal.ResetRequest{From: journal.FromStart, DropSignals: drop})
		for _, e := range []string{"a", "c"} { // of the generation before, and of this one
			s.mustSend(run, "event", fmt.Sprintf("%q", e), "evt-"+e)
		}
		s.mustSend(run, "event", `"."`)
		want := "abc. g2 v1 p1"
		if drop {
			want = "ab. g2 v1 p1"
		}
		s.equal("output of "+run, done(s, fl, run, in), want)
	}
}

func generationKeepsThePin(s *suite) {
	in := ticket{ID: "t"}
	run := func(id string, second workflow.Flow[ticket, string]) string {
		stops(s, s.ticketFlow(), id, in, workflow.StatusWaiting)
		s.mustSend(id, "event", `"a"`)
		s.mustSend(id, "event", `"b"`)
		s.mustSend(id, "event", `"."`)
		return done(s, second, id, in)
	}
	s.equal("no opt-in", run("t1", s.ticketFlow(workflow.Version(2), workflow.UpgradeFrom(1))), "ab. g2 v1 p1")
	s.equal("with ContinueFrom", run("t2", s.ticketFlow(workflow.Version(2), workflow.UpgradeFrom(1), workflow.ContinueFrom(1))), "ab. g2 v2 p1")
}

func parentResetRestartsAContinuedChild(s *suite) {
	child := s.ticketFlow()
	in := ticket{ID: "t"}
	fl := workflow.Define("parent", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Call(ctx, "t", child, in) })
	stops(s, fl, "p", "", workflow.StatusWaiting)
	id := s.child("p", "t#0")
	for _, e := range []string{"a", "b", "c", "d", "e"} {
		s.mustSend(id, "event", fmt.Sprintf("%q", e), "evt-"+e)
	}
	stops(s, fl, "p", "", workflow.StatusWaiting)
	three := s.view(id)
	s.equal("generation", three.Generation, 3)
	s.mustSend(id, "event", `"f"`) // kept, not taken: the reset cancels the child first
	for _, drop := range []bool{false, true} {
		s.mustReset("p", journal.ResetRequest{From: "t#0", DropSignals: drop})
		stops(s, fl, "p", "", workflow.StatusWaiting)
		v := s.view(id)
		if drop {
			s.equal("dropped: only what no wait took", fmt.Sprint(v.Generation, v.Attempt), "1 3")
			continue
		}
		s.equal("the stream again, in its first order", fmt.Sprint(v.Generation, v.Attempt), "4 2")
		s.equal("reached with the same input, generation 3 is the same one", instanceOf(v, 3), three.Instance)
		s.equal("state", strings.Contains(s.input(v), `"Seen":"abcdef"`), true)
		s.equal("deduped", s.world.count("open 0"), 1)
	}
}

func operatorResetStaysInTheGeneration(s *suite) {
	fl := s.ticketFlow()
	in := ticket{ID: "t"}
	stops(s, fl, "t", in, workflow.StatusWaiting)
	for _, e := range []string{"a", "b", "c"} {
		s.mustSend("t", "event", fmt.Sprintf("%q", e))
	}
	stops(s, fl, "t", in, workflow.StatusWaiting)
	s.mustReset("t", journal.ResetRequest{From: journal.FromStart})
	stops(s, fl, "t", in, workflow.StatusWaiting)
	v := s.view("t")
	s.equal("still generation 2, attempt 2", fmt.Sprint(v.Generation, v.Attempt), "2 2")
	s.mustSend("t", "event", `"."`)
	s.equal("output", done(s, fl, "t", in), "abc. g2 v1 p1")
}

func staleLeaseSettlesNoGeneration(s *suite) {
	fl := s.ticketFlow()
	req := s.begin(fl, "t", "")
	req.Input = []byte(`{"ID":"t","Round":0,"Seen":""}`)
	b, err := s.store.Begin(context.Background(), req)
	if err != nil {
		s.Fatal(err)
	}
	set := journal.Settlement{Run: "t", Status: journal.RunQueued, Now: epoch, Continue: &journal.Continue{Input: []byte(`{}`), Instance: "i_2"}}
	if _, err := s.store.Settle(context.Background(), b.Lease, set); err != nil {
		s.Fatal(err)
	}
	if _, err := s.store.Settle(context.Background(), b.Lease, set); err == nil {
		s.Fatal("a second settle of one pass was accepted")
	}
	s.equal("generation", s.view("t").Generation, 2)
}

func instanceOf(v journal.View, generation int) string {
	if v.Generation == generation {
		return v.Instance
	}
	for _, p := range v.Past {
		if p.Generation == generation && p.Attempt == v.Attempt {
			return p.Instance
		}
	}
	return ""
}
