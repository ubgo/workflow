package journal

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

// The order charged through a child, and refunded that call. In the next attempt the same child
// was called at another place, so the refund names the call at its old one. Whatever a plan says
// of the child knows of the refund, as Standings does.
func TestARefundOfAChildAtItsOldPlaceIsSeen(t *testing.T) {
	const identity, mayBe = "r/kid", "may have been given back"
	link := func(call string) []ChildLink { return []ChildLink{{Run: "kid", Record: call, Identity: identity}} }
	call := func(key string, seq int64, n int) Record {
		return rec(seq, key, StatusDone, attempt(n), func(r *Record) { r.Kind, r.Request = KindCall, identity })
	}
	first := older(1, call("s1#0", 1, 1), rec(2, "refund#0", StatusDone, keyed, undoes("s1#0")))
	first.Children = link("s1#0")
	v := view(rec(4, "look#0", StatusDone, readOnly, attempt(2)), call("s1#1", 5, 2))
	v.Attempt, v.Past, v.Children = 2, []Stretch{first}, link("s1#1")
	kid := View{Run: "kid", Key: identity, Status: RunDone, Instance: "k", Generation: 1, Attempt: 2, Parent: &Parent{Run: v.Run},
		Records: []Record{does("pay#0", "k/pay", keyed, attempt(2))}}
	read := reader(map[RunID]View{v.Run: v, "kid": kid})

	word := Undone("none")
	if err := Standings(read, v.Run, func(s Standing) error {
		if s.Record.Key == "pay#0" {
			word = s.Word
		}
		return nil
	}); err != nil || word != UndoneUnknown {
		t.Fatalf("setting: Standings says %q of the charge, %v", word, err)
	}
	old, err := v.lookIntoReplaced(read, identity, "s1#1")
	if err != nil || len(old.notes) != 1 || !strings.Contains(old.notes[0], mayBe) {
		t.Errorf("the note on the new child hides the refund: %q, %v", old.notes, err)
	}
	asked, err := childWalk{read: read, call: "s1#1"}.replace(v, identity, "s1#1")
	if err != nil || len(asked.asks) != 1 || !strings.Contains(asked.asks[0].what, mayBe) {
		t.Errorf("the question hides the refund: %+v, %v", asked.asks, err)
	}
	left, err := v.childrenLeftIn(v.stretches()[0], read, "s1#1", func(ChildLink) bool { return true })
	if err != nil || len(left.kids) != 1 || !strings.Contains(left.kids[0].left, mayBe) {
		t.Errorf("the line on the child left behind hides the refund: %+v, %v", left.kids, err)
	}
}

// A run gave something back itself, and an undo of it began as well. Every way that a refused
// reset names has to be open: an undo refuses each reset that keeps what it gave back, and each
// resume.
func TestNoWayOnIsOneThatAnUndoRefuses(t *testing.T) {
	for name, refund := range map[string]Record{
		"a reset from behind the refund": rec(3, "ua#0", StatusDone, undoes("a#0"), keyed, attempt(2)),
		"a reset from the refund":        rec(3, "ua#0", StatusFailed, undoes("a#0"), keyed, attempt(2)),
		"a resume":                       rec(3, "ua#0", StatusFailed, undoes("a#0"), keyed),
	} {
		for _, isUndone := range []bool{false, true} {
			v := view(rec(2, "a#0", StatusDone, keyed, attempt(2)), rec(5, "d#0", StatusFailed, keyed, attempt(2)))
			v.Attempt = 2
			if refund.Attempt == 1 {
				v.Past = []Stretch{older(1, rec(1, "a#0", StatusDone, keyed), refund)}
			} else {
				v.Records = append(v.Records, refund)
				slices.SortFunc(v.Records, func(a, b Record) int { return int(a.Seq - b.Seq) })
			}
			if isUndone {
				v.Undone = &UndoMark{Whole: true, Calls: []UndoneCall{{Identity: v.Records[0].Request, Key: v.Records[0].Request}}}
			}
			_, err := PlanReset(v, ResetRequest{From: "a#0", NextKey: []string{"a#0"}}, reader(nil))
			var no *ForwardError
			if !errors.As(err, &no) {
				t.Fatalf("setting: %s, undone %v: %v", name, isUndone, err)
			}
			isOther := slices.ContainsFunc(no.Ways, func(w Way) bool { return w.Reset != nil || w.Resume })
			if isOther == isUndone {
				t.Errorf("%s, undone %v: ways %q", name, isUndone, no.Ways)
			}
		}
	}
}

// A reset that is refused for an undo names one with new keys. The run above refuses that too
// once it took this run's end, so it is named only until then. Of an item of a Spawn only the
// write may know that, and the way says so.
func TestNoWayOnIsOneThatTheRunAboveRefuses(t *testing.T) {
	at := Address{Instance: "i", Attempt: 1, Key: "pay#0"}
	kid := view(rec(1, "charge#0", StatusDone, keyed))
	kid.Run = "kid"
	kid.Undone = &UndoMark{Whole: true, Calls: []UndoneCall{{Identity: kid.Records[0].Request, Key: kid.Records[0].Request}}}
	ended := Record{Seq: 2, Key: "signal~1", Kind: KindSignal, ID: at.GroupSignal()}
	for name, c := range map[string]struct {
		call Record
		size int
		more []Record
		want string // of the reset, "" when none is open
	}{
		"the call waits":     {rec(1, "pay#0", StatusWaiting, kind(KindCall)), 0, nil, "under new keys: see first"},
		"the call took it":   {rec(1, "pay#0", StatusFailed, kind(KindCall)), 0, nil, ""},
		"an item":            {rec(1, "pay#0", StatusDone, kind(KindSpawn)), 2, nil, "under new keys, unless run top took the end of this one: see first"},
		"each item was told": {rec(1, "pay#0", StatusDone, kind(KindSpawn)), 2, []Record{ended}, ""},
	} {
		top := view(append([]Record{c.call}, c.more...)...)
		top.Run, top.Children = "top", []ChildLink{{Run: "kid", Record: "pay#0", Identity: "id"}}
		at.Instance, at.Attempt = top.Instance, top.Attempt
		kid.Parent = &Parent{Run: "top", Size: c.size, Address: at.String(), Identity: "id"}
		read := reader(map[RunID]View{"top": top})
		_, err := PlanReset(kid, ResetRequest{From: FromStart}, read)
		var no *ForwardError
		if !errors.As(err, &no) {
			t.Fatalf("setting: %s: %v", name, err)
		}
		i := slices.IndexFunc(no.Ways, func(w Way) bool { return w.Reset != nil })
		if c.want == "" {
			if i >= 0 {
				_, err := PlanReset(kid, *no.Ways[i].Reset, read)
				t.Errorf("%s: it offers %q, and that is refused: %v", name, no.Ways[i], err)
			}
			continue
		}
		if i < 0 || !strings.Contains(no.Ways[i].Text, c.want) {
			t.Errorf("%s: ways %q, want %q", name, no.Ways, c.want)
			continue
		}
		if _, err := PlanReset(kid, *no.Ways[i].Reset, read); err != nil {
			t.Errorf("%s: the reset it offers is refused: %v", name, err)
		}
	}
}
