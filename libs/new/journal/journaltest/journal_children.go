package journaltest

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow/journal"
)

func childGivenBackAfterACancelIsCancelled(s storeCase) {
	p := s.start("p", nil)
	k := s.start("k", s.call("p", p, "c#0"))
	s.settle("p", p, journal.Settlement{Status: journal.RunWaiting})
	s.mustReset("p", journal.ResetRequest{From: "c#0"})
	s.equal("still held", s.view("k").Status, journal.RunRunning)
	s.settle("k", k, journal.Settlement{Abandon: true}) // its key service was down
	s.equal("the child", s.view("k").Status, journal.RunCancelled)
}

func endForAMovedCallIsHistory(s storeCase) {
	p := s.start("p", nil)
	at := callAt(p, "c#0")
	b := s.start("k", s.call("p", p, "c#0"))
	s.settle("p", p, journal.Settlement{Status: journal.RunWaiting})
	s.mustReset("p", journal.ResetRequest{From: "c#0"}) // the child still runs: it gets a cancel request
	s.settle("k", b, journal.Settlement{Status: journal.RunFailed})
	s.equal("the child", s.view("k").Status, journal.RunCancelled)
	v := s.view("p")
	s.equal("kept", len(v.Records), 0)
	s.equal("parts of the history", len(v.Past), 1)
	ends := 0
	for _, r := range v.Past[0].Records {
		if r.ID == at.EndSignal() {
			ends++
		}
	}
	s.equal("in the attempt that asked, beside its call", fmt.Sprintf("attempt %d, %d end", v.Past[0].Attempt, ends), "attempt 1, 1 end")
}

func jobDeclinedDuringACancelHasANewKey(s storeCase) {
	p := s.start("p", nil)
	kid := s.start("k", s.call("p", p, "c#0"))
	s.settle("p", p, journal.Settlement{Status: journal.RunWaiting})
	s.mustReset("p", journal.ResetRequest{From: "c#0"}) // the child runs on, asked to stop
	s.settle("k", kid, journal.Settlement{Status: journal.RunFailed, BodyTries: 1, BodyDefinite: true, BodyKeyed: true, Err: &journal.SavedError{Msg: "declined"}})
	again := s.start("k", s.call("p", s.start("p", nil), "c#0"))
	s.equal("the body's declines", again.Declines[journal.BodyKey(again.Instance)], 1)
}

func childResetAloneTakesItsEndBack(s storeCase) {
	_, a, b := s.family()
	s.settle("k0", a, journal.Settlement{Status: journal.RunFailed})
	s.mustReset("k0", journal.ResetRequest{From: "a#0"})
	s.settle("k1", b, journal.Settlement{Status: journal.RunDone})
	s.equal("one child runs again, so there is no Done", len(s.view("p").Untaken()), 0)
	s.equal("the parent waits on", s.view("p").Status, journal.RunWaiting)
	s.settle("k0", s.start("k0", nil), journal.Settlement{Status: journal.RunDone})
	s.equal("Done", len(s.view("p").Untaken()), 1)
	s.equal("the parent is due", s.view("p").Status, journal.RunQueued)
}

func resumedChildSendsItsNewEnd(s storeCase) {
	_, a, b := s.family()
	s.settle("k0", a, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
	r := s.request("k0", nil)
	r.Resume = true
	again := s.begin(r)
	s.settle("k1", b, journal.Settlement{Status: journal.RunDone})
	s.equal("no Done while it runs", len(s.view("p").Untaken()), 0)
	s.settle("k0", again, journal.Settlement{Status: journal.RunDone})
	kept := s.view("p").Untaken()
	s.equal("one Done", len(kept), 1)
	s.equal("with its new end", strings.Contains(string(kept[0].Output), `"failed"`), false)
}

func childStartedAgainKeepsItsOldStatus(s storeCase) {
	p := s.start("p", nil)
	kid := s.call("p", p, "c#0")
	k := s.start("k", kid)
	s.settle("g", s.start("g", s.call("k", k, "e#0")), journal.Settlement{Status: journal.RunWaiting})
	s.settle("k", k, journal.Settlement{Status: journal.RunWaiting})
	again := s.call("p", p, "d#0")
	again.Identity = kid.Identity
	s.start("k", again)
	s.equal("the grandchild", s.view("g").Status, journal.RunCancelled)
	s.equal("the attempt before", s.view("k").Attempts[0].Status, journal.RunWaiting)
}

func doneRunStaysDone(s storeCase) {
	p := s.start("p", nil)
	k := s.start("k", s.call("p", p, "c#0"))
	s.waitsOn("p", p, "c#0")
	s.mustReset("p", journal.ResetRequest{From: "c#0"})
	s.settle("k", k, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	s.equal("the child", s.view("k").Status, journal.RunDone)
}

func cancelOutlivesTheWorker(s storeCase) {
	p := s.start("p", nil)
	s.start("k", s.call("p", p, "c#0"))
	s.waitsOn("p", p, "c#0")
	s.mustReset("p", journal.ResetRequest{From: "c#0"})
	s.reopen()
	s.equal("the child", s.start("k", nil).Status, journal.RunCancelled)
}

func newGenerationCancelsItsChildren(s storeCase) {
	p := s.start("p", nil)
	detached := s.call("p", p, "e#0")
	detached.Detached = true
	s.settle("k", s.start("k", s.call("p", p, "c#0")), journal.Settlement{Status: journal.RunWaiting})
	s.settle("d", s.start("d", detached), journal.Settlement{Status: journal.RunWaiting})
	s.settle("p", p, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{
		Input:    []byte(`"y"`),
		Codec:    journal.JSONCodec,
		Instance: "i2",
		Target:   1,
	}})
	s.equal("the child", s.view("k").Status, journal.RunCancelled)
	s.equal("the detached child", s.view("d").Status, journal.RunWaiting)
}

func childStartedAgainHasItsSignalsBack(s storeCase) {
	b := startAgain(s, func(*journal.BeginRequest) {})
	s.equal("attempt and pin", fmt.Sprint(b.Attempt, b.Pin, b.Version), "2 2 2")
	s.equal("counts from now", b.TimeoutFrom.Equal(s.clock.Now()), true)
	s.equal("signals, the taken one offered", untaken(s), "0true 1false")
}

func childStartedAgainWithoutItsSignals(s storeCase) {
	startAgain(s, func(r *journal.BeginRequest) { r.DropSignals = true })
	s.equal("signals", untaken(s), "1false")
}

func keptChildSendsItsEndAgain(s storeCase) {
	b := startAgain(s, func(r *journal.BeginRequest) { r.KeepDone = true })
	s.equal("the child", fmt.Sprintf("%s %d", b.Status, b.Attempt), "done 1")
	ends := s.view("p").Untaken()
	s.equal("ends at the parent", len(ends), 1)
	s.equal("with its result", strings.Contains(string(ends[0].Output), `"Status":"done"`), true)
}

func cancelledChildRunsAgain(s storeCase) {
	p := s.start("p", nil)
	s.start("k", s.call("p", p, "c#0"))
	s.waitsOn("p", p, "c#0")
	s.mustReset("p", journal.ResetRequest{From: "c#0"}) // it still runs, asked to stop
	s.reopen()
	k := s.start("k", s.call("p", s.start("p", nil), "c#0"))
	s.settle("k", k, journal.Settlement{Status: journal.RunWaiting})
	s.equal("the child", s.view("k").Status, journal.RunWaiting)
}

func signalsOfEveryGenerationComeBack(s storeCase) {
	p := s.start("p", nil)
	at := s.call("p", p, "c#0")
	b := s.start("k", at)
	s.put("k", b, journal.Record{Key: "w#0", Kind: journal.KindWait, Action: "sig", Status: journal.StatusWaiting})
	for i := range 3 {
		s.mustSend("k", "sig", fmt.Sprint(i))
	}
	took := func(b journal.Begun, i int) {
		s.put("k", b, journal.Record{Key: "w#0", Kind: journal.KindWait, Action: "sig", Status: journal.StatusDone, Took: journal.SignalKey("sig", i)})
	}
	took(b, 1)
	s.settle("k", b, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{
		Input:    []byte(`"y"`),
		Codec:    journal.JSONCodec,
		Instance: "i2",
		Target:   1,
	}})
	b = s.start("k", at)
	s.equal("generation", b.Generation, 2)
	took(b, 0)
	s.settle("k", b, failedRun)
	s.settle("p", p, failedRun)
	s.mustReset("p", journal.ResetRequest{From: "c#0"})
	b = s.start("k", s.call("p", s.start("p", nil), "c#0"))
	s.equal("generation", b.Generation, 1)
	s.equal("signals, offered when it came after the wait that took it", untaken(s), "0false 1true 2false")
}

func changedGrandchildStopsTheLine(s storeCase) {
	p := s.start("p", nil)
	k := s.start("k", s.call("p", p, "c#0"))
	g := s.start("g", s.call("k", k, "e#0"))
	s.put("g", g, journal.Record{Key: "a#0", Kind: journal.KindDo, Status: journal.StatusDone})
	s.waitsOn("k", k, "e#0")
	s.waitsOn("p", p, "c#0")
	s.settle("g", g, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "a#0 differs", Code: "changed"}})
	s.equal("stopped", fmt.Sprint(s.view("k").Status, s.view("p").Status), "changedchanged")
	s.mustReset("g", journal.ResetRequest{From: "a#0"})
	s.equal("due", fmt.Sprint(s.view("k").Status, s.view("p").Status), "queuedqueued")
}

func countingGroupHasNoOutputs(s storeCase) {
	p := s.start("p", nil)
	at := s.call("p", p, "c#0")
	s.put("p", p, journal.Record{Key: "c#0", Kind: journal.KindSpawn, Action: "f", Status: journal.StatusDone, Definite: true})
	at.Size, at.Counts = 1, true
	s.settle("k", s.start("k", at), journal.Settlement{Status: journal.RunDone, Output: []byte(`"secret"`)})
	got := s.view("p").Untaken()
	s.equal("one Done", len(got), 1)
	var end journal.GroupEnd
	unJSON(s.T, got[0].Output, &end)
	s.equal("counted, without the output", fmt.Sprint(end.Succeeded, len(end.Children[0].Out)), "1 0")
}

func childStartsOncePerCall(s storeCase) {
	p := s.start("p", nil)
	spawn := journal.Record{Key: "c#0", ID: "c", Kind: journal.KindCall, Action: "f", Status: journal.StatusRunning, Attempt: 1}
	s.put("p", p, spawn)
	at := callAt(p, "c#0")
	kid := s.childOf(p, "k", &journal.Parent{Run: "p", Address: at.String(), Identity: "i/c"})
	b := s.begin(kid)
	s.settle("k", b, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
	s.equal("the end is at the parent", len(s.view("p").Untaken()), 1)
	same, err := s.store.Begin(s.ctx, kid)
	if err != nil || same.Lease.Token != "" {
		s.Fatalf("the same call again: %+v, %v", same, err)
	}
	s.equal("the same call again starts nothing", s.view("k").Attempt, 1)

	s.equal("nor sends its end twice", len(s.view("p").Untaken()), 1)

	// the parent's next attempt makes a list of what was one call
	s.settle("p", p, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}, Anchor: "c#0"})
	s.mustReset("p", journal.ResetRequest{From: "c#0"})
	if _, err := s.store.Begin(s.ctx, kid); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("for the call of an attempt that a reset ended: %v", err)
	}
	p = s.start("p", nil)
	again := s.childOf(p, "k", &journal.Parent{Run: "p", Address: at.String(), Identity: "i/c"})
	again.Version = 2
	before := s.dump("k")
	again.Parent.Address = journal.Address{Instance: p.Instance, Attempt: 1, Key: "d#0"}.String()
	if _, err := s.store.Begin(s.ctx, again); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("for a call the parent no longer holds: %v", err)
	}
	s.equal("a refused start changes nothing", s.dump("k") == before, true)
	spawn.Kind, spawn.Attempt = journal.KindSpawn, 2
	s.put("p", p, spawn)
	*again.Parent = journal.Parent{
		Run:      "p",
		Address:  callAt(p, "c#0").String(),
		Identity: "i/c",
		Index:    2,
		Size:     3,
		Each:     true,
		Counts:   true,
		Detached: true,
	}
	s.begin(again)
	k := s.view("k")
	s.equal("the child's place", *k.Parent, *again.Parent)
	s.equal("attempt, and the version the call names", fmt.Sprint(k.Attempt, k.Pin, k.Version), "2 2 2")
}

// resetAgainstTakeCases reset a child alone while its parent takes its end, either one
// first.
func resetAgainstTakeCases() (cases []journalCase) {
	for _, kind := range []string{"a Call", "an Ended", "a Done"} {
		for _, first := range []string{"the reset", "the take"} {
			cases = append(cases, journalCase{"a child reset alone against its parent taking " + kind + ": " + first + " is first", func(s storeCase) {
				childIsResetAgainstATake(s, kind, first)
			}})
		}
	}
	return cases
}

func childIsResetAgainstATake(s storeCase, kind, first string) {
	p := s.start("p", nil)
	at := callAt(p, "c#0")
	start := journal.Record{Key: "c#0", ID: "c", Kind: journal.KindSpawn, Action: "f", Status: journal.StatusDone, Attempt: 1}
	taker := journal.Record{Key: "w#0", ID: "w", Kind: journal.KindWait, Status: journal.StatusDone, Attempt: 1}
	kid := s.childOf(p, "k", &journal.Parent{Run: "p", Address: at.String(), Identity: "i/c", Size: 1, Each: kind == "an Ended"})
	signal := map[string]string{"a Call": at.EndSignal(), "an Ended": at.EndedSignal(), "a Done": at.GroupSignal()}[kind]
	if kind == "a Call" {
		start.Kind, start.Status, kid.Parent.Size = journal.KindCall, journal.StatusWaiting, 0
		taker = start
		taker.Status = journal.StatusFailed
	}
	if kind == "an Ended" {
		kid.Parent.Size = 2 // the group is still open
	}
	s.put("p", p, start)
	s.settle("k", s.begin(kid), journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
	for _, r := range s.view("p").Untaken() { // what the parent's pass read
		if r.ID == signal {
			taker.Took = r.Key
		}
	}
	if taker.Took == "" {
		s.Fatal("the end did not reach the parent")
	}
	take := func() error { return s.store.Put(s.ctx, "p", p.Lease, taker) }
	reset := func() error { return s.reset("k", journal.ResetRequest{From: journal.FromBody}) }
	if first == "the take" || kind == "a Done" { // a group's Done closes it at once, taken or not
		if first == "the reset" {
			if err := reset(); !errors.Is(err, journal.ErrMisuse) {
				s.Fatalf("the reset, once the group closed: %v", err)
			}
		}
		if err := take(); err != nil {
			s.Fatalf("the take: %v", err)
		}
		if err := reset(); !errors.Is(err, journal.ErrMisuse) {
			s.Fatalf("the reset after the take: %v", err)
		}
		return
	}
	if err := reset(); err != nil {
		s.Fatal(err)
	}
	before := s.dump("p")
	if err := take(); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("the take of an end that was withdrawn: %v", err)
	}
	s.equal("the parent", s.dump("p"), before)
}

// changedChildCases have a child stop as changed below a parked parent.
func changedChildCases() (cases []journalCase) {
	for _, how := range []string{"resumed", "reset alone", "cancelled"} {
		cases = append(cases, journalCase{"a parked parent stops with its changed child and is due when it is " + how, func(s storeCase) {
			parkedParentStopsWithItsChild(s, how)
		}})
	}
	return cases
}

func parkedParentStopsWithItsChild(s storeCase, how string) {
	_, a, _ := s.family()
	s.settle("k0", a, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "a#0 differs", Code: "changed"}})
	v := s.view("p")
	s.equal("the parent", v.Status, journal.RunChanged)
	s.equal("names the child", v.Err != nil && strings.Contains(v.Err.Msg, "k0") && strings.Contains(v.Err.Msg, "a#0 differs"), true)
	switch how {
	case "resumed":
		r := s.request("k0", nil)
		r.Resume = true
		s.begin(r)
	case "reset alone":
		s.mustReset("k0", journal.ResetRequest{From: "a#0"})
	case "cancelled":
		s.cancel("k0")
	}
	s.equal("the parent", s.view("p").Status, journal.RunQueued)
}

// startAgain gives a child a history and has its parent start it again, as change
// says.
func startAgain(s storeCase, change func(*journal.BeginRequest)) journal.Begun {
	p := s.start("p", nil)
	b := s.start("k", s.call("p", p, "c#0"))
	s.put("k", b, journal.Record{Key: "w#0", Kind: journal.KindWait, Action: "sig", Status: journal.StatusWaiting})
	for i := range 2 {
		s.mustSend("k", "sig", fmt.Sprint(i))
	}
	s.put("k", b, journal.Record{Key: "w#0", Kind: journal.KindWait, Action: "sig", Status: journal.StatusDone, Took: journal.SignalKey("sig", 0)})
	s.settle("k", b, journal.Settlement{Status: journal.RunDone, Output: []byte(`7`)})
	s.settle("p", p, failedRun)
	s.mustReset("p", journal.ResetRequest{From: "c#0"})
	s.clock.Advance(time.Hour)
	p = s.start("p", nil)
	r := s.request("k", s.call("p", p, "c#0"))
	r.Version = 2
	change(&r)
	return s.begin(r)
}

// untaken are the kept signals of the child, each with whether it is offered again.
func untaken(s storeCase) string {
	var out []string
	for _, r := range s.view("k").Untaken() {
		out = append(out, fmt.Sprint(string(r.Output), r.Offered))
	}
	return strings.Join(out, " ")
}
