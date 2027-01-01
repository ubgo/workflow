package engine_test

import (
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The blue box of Example_placesInATable got its place by a signal, and then its run failed.
// Somebody took the box off the shelf, and the green one has the place now. Blue is reset to
// where it asks for a place. The old signal is offered again, and it must not count: blue
// waits until green is gone, and is told by a signal of its own.
func TestABoxThatAsksAgainTakesNoOldPlace(t *testing.T) {
	r := newRig(t)
	s := &shelf{places: 1, on: map[string]bool{}, full: make(chan string, 9)}
	var hasPaper atomic.Bool
	hasPaper.Store(true)
	keep := keepBox(s, r.eng, &hasPaper)
	r.worker(r.eng, defs(keep))
	start := func(name string) workflow.Handle[string] {
		t.Helper()
		h, err := keep.Start(r.ctx, r.eng, name)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	is := func(h workflow.Handle[string], want workflow.RunStatus) {
		t.Helper()
		r.idle(r.eng)
		if got := r.status(h.Ref()); got != want {
			t.Fatalf("the run is %s, want %s; on the shelf: %v, in the queue: %v", got, want, s.on, s.queue)
		}
	}
	fetch := func(h workflow.Handle[string]) {
		t.Helper()
		if err := workflow.Send(r.ctx, r.eng, h.Ref(), fetched, "alice"); err != nil {
			t.Fatal(err)
		}
		if _, err := h.Result(r.ctx); err != nil {
			t.Fatal(err)
		}
	}

	red := start("red")
	is(red, workflow.StatusWaiting)
	blue := start("blue")
	is(blue, workflow.StatusWaiting)
	hasPaper.Store(false)
	fetch(red)
	is(blue, workflow.StatusFailed)
	if !s.on["blue"] {
		t.Fatalf("setting: blue has the place, and on the shelf is %v", s.on)
	}

	hasPaper.Store(true)
	if err := s.free(r.ctx, r.eng, "blue"); err != nil {
		t.Fatal(err)
	}
	green := start("green")
	is(green, workflow.StatusWaiting)
	if err := r.eng.Reset(r.ctx, blue.Ref(), journal.ResetRequest{From: "take#0"}); err != nil {
		t.Fatal(err)
	}
	is(blue, workflow.StatusWaiting)
	if s.on["blue"] || len(s.queue) != 1 {
		t.Fatalf("on the shelf: %v, in the queue: %v; want green on it and blue in the queue", s.on, s.queue)
	}
	labels := func() (n int) {
		v, err := r.be.View(r.ctx, blue.Ref().ID)
		if err != nil {
			t.Fatal(err)
		}
		for _, rec := range v.Records {
			if rec.ID == "label" && rec.Status == journal.StatusDone {
				n++
			}
		}
		return n
	}
	if n := labels(); n != 0 {
		t.Fatal("blue took the place of green: it has its label already")
	}
	fetch(green)
	is(blue, workflow.StatusWaiting)
	if n := labels(); n != 1 {
		t.Fatalf("green is gone, and blue has %d labels, want 1: it was not told", n)
	}
	fetch(blue)
	if len(s.on) != 0 || len(s.queue) != 0 {
		t.Errorf("on the shelf: %v, in the queue: %v; want nothing", s.on, s.queue)
	}
}

// What DeliveryID says of an id that stays the same: a second wait never gets a second answer
// under it, and after a reset the wait takes the old one.
func TestAnAnswerUnderAnOldIDIsDropped(t *testing.T) {
	r := newRig(t)
	says := workflow.NewSignal[string]("says")
	ask := workflow.Define("ask-twice", func(ctx workflow.Ctx, _ string) (string, error) {
		heard := ""
		for range 2 {
			v, err := workflow.Wait(ctx, "answer", says)
			if err != nil {
				return "", err
			}
			heard += v + " "
		}
		return heard, nil
	}, workflow.Accepts(says))
	r.worker(r.eng, defs(ask))
	h, err := ask.Start(r.ctx, r.eng, "x")
	if err != nil {
		t.Fatal(err)
	}
	send := func(v, id string) {
		t.Helper()
		if err := workflow.Send(r.ctx, r.eng, h.Ref(), says, v, workflow.DeliveryID(id)); err != nil {
			t.Fatal(err)
		}
		r.idle(r.eng)
	}
	send("one", "same")
	send("two", "same")
	if got := r.status(h.Ref()); got != workflow.StatusWaiting {
		t.Fatalf("the run is %s: the second answer under one id was no answer", got)
	}
	send("three", "another")
	if got, err := h.Result(r.ctx); got != "one three " || err != nil {
		t.Fatalf("the run heard %q, %v", got, err)
	}
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "answer#0"}); err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); got != "one three " || err != nil {
		t.Errorf("after the reset the run heard %q, %v, want the old answers", got, err)
	}
}

// Two versions of a flow may take two types: each run reads its saved input as the type of
// the body that runs it, also when a next generation goes over to the new one.
func TestTwoVersionsMayTakeTwoTypes(t *testing.T) {
	type old struct{ Name string }
	type now struct {
		Name string
		Size int
	}
	r := newRig(t)
	goOn := workflow.NewSignal[bool]("go-on")
	first := workflow.Define("typed", func(ctx workflow.Ctx, in old) (string, error) {
		if _, err := workflow.Wait(ctx, "go-on", goOn); err != nil {
			return "", err
		}
		return "", workflow.Ref[old, string]("typed").ContinueAsNew(ctx, in)
	}, workflow.Version(1), workflow.Accepts(goOn))
	second := workflow.Define("typed", func(_ workflow.Ctx, in now) (string, error) {
		if in.Size == 0 {
			in.Size = 7 // a state of version 1
		}
		return in.Name + " " + string(rune('0'+in.Size)), nil
	}, workflow.Version(2), workflow.ContinueFrom(1), workflow.Accepts(goOn))
	r.worker(r.eng, defs(first, second))
	a, err := first.Start(r.ctx, r.eng, old{Name: "a"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := second.Start(r.ctx, r.eng, now{Name: "b", Size: 3})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := b.Result(r.ctx); got != "b 3" || err != nil {
		t.Errorf("the run of version 2: %q, %v", got, err)
	}
	if err := workflow.Send(r.ctx, r.eng, a.Ref(), goOn, true); err != nil {
		t.Fatal(err)
	}
	if got, err := a.Result(r.ctx); got != "a 7" || err != nil {
		t.Errorf("the run that went over from version 1: %q, %v", got, err)
	}
}
