package journal

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// orphan is a failed child of the run "order", whose call was made in this instance.
func orphan(instance string) View {
	at := Address{Instance: instance, Attempt: 1, Key: "pay#0"}
	return View{Run: "kid", Key: "id", Status: RunFailed, Instance: "k", Generation: 1, Attempt: 1, Parent: &Parent{Run: "order", Address: at.String(), Identity: "id"},
		Records: []Record{rec(1, "a#0", StatusDone, keyed), rec(2, "b#0", StatusFailed, keyed)}}
}

// A run id is used again once its run is gone. The new run is not the one that called the
// old children, whatever generation or attempt of that one made the call.
func TestAboveIsTheRunThatMadeTheCall(t *testing.T) {
	order := view(rec(1, "pay#0", StatusFailed, kind(KindCall)))
	order.Run, order.Instance, order.Generation = "order", "g3", 3
	order.Past = []Stretch{{Generation: 1, Attempt: 1, Pruned: &PrunedStretch{Instance: "g1", Children: 1}}, {Instance: "g2", Generation: 2, Attempt: 1}}
	read := reader(map[RunID]View{"order": order})
	for instance, want := range map[string]error{"g3": nil, "g2": nil, "g1": nil, "of the run before": ErrNotFound} {
		if up, err := orphan(instance).Above(read); !errors.Is(err, want) || want == nil && up.Run != "order" {
			t.Errorf("a call made in %s: %s, %v; want %v", instance, up.Run, err, want)
		}
	}
	if _, err := orphan("g1").Above(reader(nil)); !errors.Is(err, ErrNotFound) {
		t.Errorf("no run has the id: %v", err)
	}
	if _, err := order.Above(read); !errors.Is(err, ErrMisuse) {
		t.Errorf("a run that no call started: %v", err)
	}
	if _, err := orphan("g1").Above(nil); !errors.Is(err, ErrMisuse) {
		t.Errorf("no way to read: %v", err)
	}
}

// The plan of a reset takes such a run for none: it says that nobody can tell what the run
// above gave back, and a refusal tells nothing of the stranger's work.
func TestAPlanPassesByAStrangerWithTheParentsID(t *testing.T) {
	stranger := view(rec(1, "card#0", StatusDone, keyed))
	stranger.Run = "order"
	read := reader(map[RunID]View{"order": stranger})
	p, err := PlanReset(orphan("of the run before"), ResetRequest{From: "b#0"}, read)
	if err != nil || !strings.Contains(strings.Join(p.Notes, "\n"), "run order, which called kid, is gone") {
		t.Errorf("the plan says %q, %v; want that the run above is gone", p.Notes, err)
	}

	kid := orphan("of the run before")
	kid.Records = append(kid.Records, rec(3, "void#0", StatusDone, undoes("a#0"), keyed))
	_, err = PlanReset(kid, ResetRequest{From: "a#0"}, read)
	var no *ForwardError
	if !errors.As(err, &no) {
		t.Fatalf("setting: a reset over a refund: %v", err)
	}
	if no.Top != "kid" {
		t.Errorf("the run at the top is %s, want kid", no.Top)
	}
	for _, e := range no.Effects {
		if e.Run == "order" {
			t.Errorf("the refusal tells of work of another run: %v", e)
		}
	}
}

// An old child that ends, or stops as changed, leaves nothing in such a run.
func TestAStrangerHearsNothingOfAnOldChild(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	for instance, want := range map[string]int{"i": 1, "pruned": 1, "of the run before": 0} {
		old := &PastState{Generation: 1, Attempt: 1, Pruned: &PrunedStretch{Instance: "pruned", Children: 1}}
		order := &RunState{StateIdentity: StateIdentity{Run: "order"}, StateHistory: StateHistory{Past: []*PastState{old}},
			StateGeneration: StateGeneration{Instance: "i", Generation: 2}, StateStanding: StateStanding{Status: RunWaiting}}
		p := &Parent{Run: "order", Address: Address{Instance: instance, Attempt: 1, Key: "pay#0"}.String(), Identity: "id"}
		kid := &RunState{StateIdentity: StateIdentity{Run: "kid"}, StateGeneration: StateGeneration{Instance: "k", Generation: 1}, StateFamily: StateFamily{Parent: p}}
		tx := plainTable{map[RunID]*RunState{"order": order, "kid": kid}}
		if err := errors.Join(deliverEnd(tx, kid, now), markParent(tx, kid, now)); err != nil {
			t.Fatal(err)
		}
		if got := len(order.Page); got != want || len(order.Signals) != 0 {
			t.Errorf("a call made in %q: %d lines and %d signals in the run, want %d lines", instance, got, len(order.Signals), want)
		}
	}
}
