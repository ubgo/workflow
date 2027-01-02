package journaltest

import (
	"cmp"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow/journal"
)

// undoneCases are about the mark that an undo leaves on a run before it gives anything back.
func undoneCases() []journalCase {
	return []journalCase{
		{"an undo marks a run that stopped, takes no lease, and the mark is kept", undoMarksAStoppedRun},
		{"a run that did not stop is not marked", runAtWorkIsNotMarked},
		{"after an undo a reset makes each call anew that was given back, or is refused", resetAfterUndoNeedsNewKeys},
		{"the mark of an undo holds a run only for the key that it builds on", undoHoldsByKey},
		{"Standings tells of an undo, and not of it for what was made anew after it", standingsTellOfAnUndo},
		{"after an undo a call of an ended generation leaves only a new run", undoneGenerationNeedsANewRun},
		{"a child starts again alone under an undone run only when that one does too", childOfAnUndoneRunStays},
		{"a child reset alone leaves the marks of other undos above it", otherMarksAboveStay},
		{"a changed child does not free a run with another call that was given back", changedChildDoesNotFreeAnUndoneRun},
		{"a cancel of a changed child frees no run above that an undo touched", cancelFreesNoUndoneRun},
		{"a cancel of a changed child frees no run above that a run further up gave back", cancelFreesNoRefundedRun},
		{"a run goes on below one that its own code stopped, whatever an undo gave back there", goesOnBelowAStoppedRun},
	}
}

// mark begins an undo of the run.
func (s storeCase) mark(run string, m journal.UndoMark) {
	s.Helper()
	b, err := s.store.Begin(s.ctx, journal.BeginRequest{Run: journal.RunID(run), Operator: true, Undone: &m, Now: s.clock.Now()})
	if err != nil {
		s.Fatalf("mark %s: %v", run, err)
	}
	if b.Lease != (journal.Lease{}) {
		s.Fatalf("mark %s: the store gave a lease", run)
	}
}

// marked are the calls in the mark of a run, "-" for no mark.
func (s storeCase) marked(run string) string {
	s.Helper()
	m := s.view(run).Undone
	if m == nil {
		return "-"
	}
	var calls []string
	for _, c := range m.Calls {
		calls = append(calls, cmp.Or(c.Key, c.Identity))
	}
	return fmt.Sprintf("%t %s", m.Whole, strings.Join(calls, " "))
}

// undoneCalls are the calls of a mark, by their identity alone: whichever key they had.
func undoneCalls(identities ...string) []journal.UndoneCall {
	var out []journal.UndoneCall
	for _, id := range identities {
		out = append(out, journal.UndoneCall{Identity: id})
	}
	return out
}

// goOn resumes a run as RunInline does.
func (s storeCase) goOn(run string) error {
	r := s.request(run, nil)
	r.Resume = true
	_, err := s.store.Begin(s.ctx, r)
	return err
}

// wantUndone checks that err refuses for an undo and says each word.
func (s storeCase) wantUndone(what string, err error, says ...string) *journal.ForwardError {
	s.Helper()
	var no *journal.ForwardError
	if !errors.As(err, &no) || !errors.Is(err, journal.ErrMisuse) {
		s.Fatalf("%s: %v, want a refusal", what, err)
	}
	for _, w := range append(says, "undo.Run") {
		if !strings.Contains(err.Error(), w) {
			s.Errorf("%s: %q does not say %q", what, err, w)
		}
	}
	return no
}

// paidAndFailed is run r, which charged, shipped and failed.
func (s storeCase) paidAndFailed(run string) {
	s.Helper()
	b := s.start(run, nil)
	s.put(run, b, doRecord("charge#0", journal.StatusDone), doRecord("ship#0", journal.StatusFailed))
	s.settle(run, b, failedRun)
}

func undoMarksAStoppedRun(s storeCase) {
	s.paidAndFailed("r")
	before := s.view("r")
	s.mark("r", journal.UndoMark{Whole: true, Calls: undoneCalls("i/charge#0")})
	first := s.view("r").Undone.At
	s.clock.Advance(time.Hour)
	for tries := 0; tries == 0 || tries < 100_000 && !s.view("r").Undone.At.After(first); tries++ { // a database has its own clock, which may not have moved yet
		s.mark("r", journal.UndoMark{Calls: undoneCalls("i/charge#0", "i/ship#0")})
	}
	s.reopen()
	s.equal("each undo notes its time", fmt.Sprint(first.IsZero(), s.view("r").Undone.At.After(first)), "false true")
	s.equal("both undos", s.marked("r"), "true i/charge#0 i/ship#0")
	after := s.view("r")
	s.equal("the run stands as it did", fmt.Sprint(after.Status, after.Attempt, len(after.Records)), fmt.Sprint(before.Status, before.Attempt, len(before.Records)))
	_, err := s.store.Begin(s.ctx, journal.BeginRequest{Run: "nobody", Operator: true, Undone: &journal.UndoMark{Whole: true}, Now: s.clock.Now()})
	s.equal("a run that is not there", errors.Is(err, journal.ErrNotFound), true)
}

func runAtWorkIsNotMarked(s storeCase) {
	b := s.start("r", nil)
	try := func() error {
		_, err := s.store.Begin(s.ctx, journal.BeginRequest{Run: "r", Operator: true, Undone: &journal.UndoMark{Whole: true}, Now: s.clock.Now()})
		return err
	}
	s.equal("running", errors.Is(try(), journal.ErrLeaseLost), true)
	s.settle("r", b, journal.Settlement{Status: journal.RunWaiting, DueAt: s.clock.Now().Add(time.Hour)}) // its lease still counts
	s.equal("waiting", errors.Is(try(), journal.ErrLeaseLost), true)
	s.equal("the mark", s.marked("r"), "-")
}

func resetAfterUndoNeedsNewKeys(s storeCase) {
	s.paidAndFailed("r")
	s.mark("r", journal.UndoMark{Whole: true, Calls: undoneCalls("i/charge#0")})
	before := s.dump("r")
	s.wantUndone("a resume", s.goOn("r"), "charge#0")
	anew := journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}}
	for what, req := range map[string]journal.ResetRequest{
		"a reset that keeps the charge":       {From: "ship#0"},
		"a reset that asks with the old key":  {From: "charge#0"},
		"a reset from the start, the old key": {From: journal.FromStart},
	} {
		no := s.wantUndone(what, s.reset("r", req), "charge#0")
		_, planned := journal.PlanReset(s.view("r"), req, nil)
		s.wantUndone("the plan of "+what, planned, "charge#0")
		if len(no.Ways) != 2 || no.Ways[0].Reset == nil || !no.Ways[1].NewRun {
			s.Fatalf("%s: the ways are %v, want a reset and a new run", what, no.Ways)
		}
		if _, err := journal.PlanReset(s.view("r"), *no.Ways[0].Reset, nil); err != nil {
			s.Errorf("%s: the way %s is refused too: %v", what, no.Ways[0], err)
		}
	}
	s.equal("a refusal changes nothing", s.dump("r"), before)
	s.mustReset("r", anew)
	s.equal("the new attempt has no mark", s.marked("r"), "-")
	b := s.start("r", nil)
	s.equal("the charge has a new key", b.Declines["i/charge#0"], 1)
}

// The charge was made twice, the second time under a new key.
func undoHoldsByKey(s storeCase) {
	s.paidAndFailed("r")
	s.mustReset("r", journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}})
	s.paidAndFailed("r")
	first := journal.UndoneCall{Identity: "i/charge#0", Key: "i/charge#0"}
	second := journal.UndoneCall{Identity: "i/charge#0", Key: journal.WithDecline("i/charge#0", 1)}
	keep := journal.ResetRequest{From: "ship#0"}
	plan := func() error {
		_, err := journal.PlanReset(s.view("r"), keep, nil)
		return err
	}
	s.mark("r", journal.UndoMark{Calls: []journal.UndoneCall{first}})
	s.reopen()
	_, holds := s.view("r").UndoHolds()
	s.equal("an undo of the first charge holds the run", holds, false)
	s.equal("a reset that keeps the second", plan(), nil)
	s.mark("r", journal.UndoMark{Calls: []journal.UndoneCall{second}})
	s.equal("both are in the mark", s.marked("r"), "false i/charge#0 "+second.Key)
	s.wantUndone("a resume after an undo of the second", s.goOn("r"), "charge#0")
	s.wantUndone("a reset that keeps the second, after an undo of it", plan(), "charge#0")
	s.wantUndone("the reset itself", s.reset("r", keep), "charge#0")
}

func standingsTellOfAnUndo(s storeCase) {
	all := func() string {
		var out []string
		err := journal.Standings(s.read, "r", func(x journal.Standing) error {
			if !x.Live {
				out = append(out, fmt.Sprintf("%d %s %t", x.Attempt, x.Record.Key, x.UndoBegan))
			}
			return nil
		})
		if err != nil {
			s.Fatal(err)
		}
		return strings.Join(out, ", ")
	}
	b := s.start("r", nil)
	s.put("r", b, doRecord("charge#0", journal.StatusDone), doRecord("mail#0", journal.StatusDone))
	s.settle("r", b, failedRun)
	s.equal("before", all(), "1 charge#0 false, 1 mail#0 false")
	s.mark("r", journal.UndoMark{Whole: true, Calls: undoneCalls("i/charge#0")}) // the mail was skipped
	s.equal("after the undo", all(), "1 charge#0 true, 1 mail#0 false")
	s.mustReset("r", journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}})
	b = s.start("r", nil)
	anew := doRecord("charge#0", journal.StatusDone)
	s.put("r", b, anew)
	s.settle("r", b, failedRun)
	s.reopen()
	s.equal("charged anew", all(), "2 charge#0 false, 1 charge#0 true, 1 mail#0 false")
	s.equal("the run was undone once", s.view("r").UndoBegan(), true)
}

func undoneGenerationNeedsANewRun(s storeCase) {
	s.paidAndFailed("r")
	s.mark("r", journal.UndoMark{Whole: true, Calls: undoneCalls("old/charge#0")})
	no := s.wantUndone("a reset", s.reset("r", journal.ResetRequest{From: journal.FromStart}), "earlier")
	if len(no.Ways) != 1 || !no.Ways[0].NewRun {
		s.Errorf("the ways are %v, want a new run alone", no.Ways)
	}
}

// failedFamily is run o with a Call of a and one of b, which failed, as o did. Nobody took
// the end of a child.
func (s storeCase) failedFamily() {
	s.Helper()
	o := s.start("o", nil)
	for _, c := range []string{"a", "b"} {
		at := s.call("o", o, c+"#0")
		k := s.start(c, at)
		s.put(c, k, doRecord("charge#0", journal.StatusDone), doRecord("ship#0", journal.StatusFailed))
		s.settle(c, k, failedRun)
	}
	s.settle("o", o, failedRun)
}

func childOfAnUndoneRunStays(s storeCase) {
	s.failedFamily()
	s.mark("o", journal.UndoMark{Whole: true, Calls: undoneCalls("i/a#0")})
	s.wantUndone("a resume of the child with no effect undone", s.goOn("b"), "run o")
	s.wantUndone("its reset", s.reset("b", journal.ResetRequest{From: "ship#0"}), "run o")
}

func otherMarksAboveStay(s storeCase) {
	o := s.start("o", nil)
	m := s.start("m", s.call("o", o, "m#0"))
	for _, c := range []string{"a", "b", "c"} {
		at := s.call("m", m, c+"#0")
		k := s.start(c, at)
		s.put(c, k, doRecord("charge#0", journal.StatusDone))
		s.settle(c, k, failedRun)
	}
	s.settle("m", m, failedRun)
	s.settle("o", o, failedRun)
	for _, c := range []string{"a", "b"} {
		s.mark(c, journal.UndoMark{Whole: true, Calls: undoneCalls("i/charge#0")})
		s.mark("m", journal.UndoMark{Calls: undoneCalls("i/" + c + "#0")})
		s.mark("o", journal.UndoMark{Calls: undoneCalls("i/m#0")})
	}
	s.mustReset("c", journal.ResetRequest{From: "charge#0"}) // a sister of the two is free
	anew := journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}}
	s.mustReset("a", anew)
	s.equal("a, m and o after the reset of a", s.marked("a")+", "+s.marked("m")+", "+s.marked("o"), "-, false i/b#0, false i/m#0")
	s.wantUndone("o goes on over b", s.goOn("o"), "m#0")
	s.mustReset("b", anew)
	s.reopen()
	s.equal("m and o after the reset of b", s.marked("m")+", "+s.marked("o"), "-, -")
}

func changedChildDoesNotFreeAnUndoneRun(s storeCase) {
	o := s.start("o", nil)
	s.put("o", o, doRecord("a#0", journal.StatusDone))
	b := s.start("b", s.call("o", o, "b#0"))
	s.put("b", b, doRecord("x#0", journal.StatusDone))
	s.waitsOn("o", o, "b#0")
	s.settle("b", b, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "x#0 differs", Code: "changed"}})
	s.equal("setting: o stopped too", s.view("o").Status, journal.RunChanged)
	s.mark("o", journal.UndoMark{Calls: undoneCalls("i/a#0")})
	s.wantUndone("a reset of b", s.reset("b", journal.ResetRequest{From: "x#0"}), "run o", "a#0")
	s.wantUndone("a resume of b", s.goOn("b"), "run o", "a#0")
	s.equal("o stays as it is", s.view("o").Status, journal.RunChanged)
}

// The top run calls the middle one, which calls the lowest. The lowest stopped as changed, and
// so did the two above it.
func cancelFreesNoUndoneRun(s storeCase) {
	for name, c := range map[string]struct {
		marks map[string]journal.UndoMark // by run, without the name of the case
		names string                      // the run that the line on the page names; "": both go on
	}{
		"no":    {},
		"mid":   {map[string]journal.UndoMark{"mid": {Whole: true}, "top": {Calls: undoneCalls("i/mid#0")}}, "top"},
		"alone": {map[string]journal.UndoMark{"low": {Whole: true, Calls: undoneCalls("i/x#0")}, "mid": {Calls: undoneCalls("i/low#0")}, "top": {Calls: undoneCalls("i/mid#0")}}, "top"},
		"whole": {map[string]journal.UndoMark{"top": {Whole: true, Calls: undoneCalls("i/pay#0")}}, "top"},
		"other": {map[string]journal.UndoMark{"top": {Calls: undoneCalls("i/pay#0")}}, "top"},
	} {
		top, mid, low := name+"-top", name+"-mid", name+"-low"
		t := s.start(top, nil)
		s.put(top, t, doRecord("pay#0", journal.StatusDone))
		m := s.start(mid, s.call(top, t, "mid#0"))
		l := s.start(low, s.call(mid, m, "low#0"))
		s.put(low, l, doRecord("x#0", journal.StatusDone))
		s.waitsOn(top, t, "mid#0")
		s.waitsOn(mid, m, "low#0")
		s.settle(low, l, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "x#0 differs", Code: "changed"}})
		both := func() string { return fmt.Sprint(s.view(top).Status, " ", s.view(mid).Status) }
		s.equal(name+": setting", both(), "changed changed")
		for run, mark := range c.marks {
			s.mark(name+"-"+run, mark)
		}
		s.cancel(low)
		s.reopen()
		if c.names == "" {
			s.equal(name+": no undo, so both go on", both(), "queued queued")
			continue
		}
		s.equal(name+": the two above", both(), "changed changed")
		page := s.view(mid).Page
		if len(page) == 0 || !strings.Contains(string(page[len(page)-1].Output), "an undo of run "+name+"-"+c.names) {
			s.Errorf("%s: the page of the run above does not say why it stays: %v", name, page)
		}
	}
}

// The top run calls the middle one, which lives on beside it and calls the lowest. The top one
// gives something back and fails. Then the lowest stops as changed, and the middle one with it.
// A resume of the middle one is refused when what led to it is back, and then a cancel of the
// lowest may not start it either: its own saga would give the same money back once more.
func cancelFreesNoRefundedRun(s storeCase) {
	for name, c := range map[string]struct {
		gives      string // the call that the top run gives back, "" for none
		beforeCall bool   // it did so before it called the middle one, which it then called knowing that
		stays      bool
	}{
		"none":   {},
		"call":   {gives: "mid#0", stays: true},
		"charge": {gives: "pay#0", stays: true},
		"before": {gives: "pay#0", beforeCall: true},
	} {
		top, mid, low := name+"-top", name+"-mid", name+"-low"
		refund := doRecord("refund#0", journal.StatusDone)
		refund.Compensates = c.gives
		t := s.start(top, nil)
		s.put(top, t, doRecord("pay#0", journal.StatusDone))
		if c.beforeCall {
			s.put(top, t, refund)
		}
		m := s.start(mid, s.call(top, t, "mid#0"))
		if c.gives != "" && !c.beforeCall {
			s.put(top, t, refund)
		}
		s.settle(top, t, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no stock"}})
		l := s.start(low, s.call(mid, m, "low#0"))
		s.waitsOn(mid, m, "low#0")
		s.settle(low, l, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "x#0 differs", Code: "changed"}})
		s.equal(name+": setting", s.view(mid).Status, journal.RunChanged)
		want := journal.RunQueued
		if c.stays {
			want = journal.RunChanged
			s.wantUndone(name+": a resume of the middle one", s.goOn(mid), "refund#0")
		}
		s.cancel(low)
		s.reopen()
		s.equal(name+": the middle run", s.view(mid).Status, want)
		if !c.stays {
			continue
		}
		page := s.view(mid).Page
		if len(page) == 0 || !strings.Contains(string(page[len(page)-1].Output), "refund#0 of run "+top) {
			s.Errorf("%s: the page of the middle run does not say why it stays: %v", name, page)
		}
	}
}

// The top run stopped as changed by its own code, and an undo gave its payment back. The middle
// run, which it called, stopped later since the lowest did. Whatever becomes of that one, the top
// run stays, so nothing holds the middle one.
func goesOnBelowAStoppedRun(s storeCase) {
	differs := func(what string) journal.Settlement {
		return journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: what + " differs", Code: "changed"}}
	}
	for _, how := range []string{"cancel", "resume"} {
		top, mid, low := how+"-top", how+"-mid", how+"-low"
		t := s.start(top, nil)
		s.put(top, t, doRecord("pay#0", journal.StatusDone))
		m := s.start(mid, s.call(top, t, "mid#0"))
		l := s.start(low, s.call(mid, m, "low#0"))
		s.settle(top, t, differs("pay#0"))
		s.mark(top, journal.UndoMark{Calls: undoneCalls("i/pay#0")})
		s.waitsOn(mid, m, "low#0")
		s.settle(low, l, differs("x#0"))
		s.equal(how+": setting", s.view(mid).Status, journal.RunChanged)
		if how == "cancel" {
			s.cancel(low)
			s.equal("after a cancel of the lowest the middle run", s.view(mid).Status, journal.RunQueued)
		} else if err := s.goOn(mid); err != nil {
			s.Errorf("a resume of the middle run: %v", err)
		}
		s.equal(how+": the top run", s.view(top).Status, journal.RunChanged)
	}
}
