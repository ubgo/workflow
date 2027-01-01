package engine_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ubgo/workflow"
)

// The shelf of Example_placesInATable keeps no place for a box whose run is over: not when
// the one that frees dies after its signal and is tried again after that box was fetched, and
// not when a box that waits was cancelled, pruned or not.
func TestAPlaceIsNotLostWhenFreeIsCutOff(t *testing.T) {
	r := newRig(t)
	over := workflow.Define("pl-box", func(ctx workflow.Ctx, _ string) (string, error) {
		_, err := workflow.Wait(ctx, "place", placeIsYours)
		return "", err
	}, workflow.Accepts(placeIsYours))
	start := func(name string) box {
		t.Helper()
		h, err := over.Start(r.ctx, r.eng, name)
		if err != nil {
			t.Fatal(err)
		}
		return box{Name: name, Run: h.Ref()}
	}
	s := &shelf{places: 1, on: map[string]bool{}, full: make(chan string, 9)}
	blue, green, black := start("blue"), start("green"), start("black")
	for _, b := range []box{{Name: "red"}, blue} {
		if _, err := s.take(b); err != nil {
			t.Fatal(err)
		}
	}

	// red goes, blue is told, and the process dies before it notes so
	for _, b := range s.handOn("red") {
		if err := workflow.Send(r.ctx, r.eng, b.Run, placeIsYours, b.Ticket, workflow.DeliveryID(fmt.Sprint("place-", b.Ticket))); err != nil {
			t.Fatal(err)
		}
	}
	r.worker(r.eng, defs(over))
	if _, err := over.Attach(r.eng, blue.Run).Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	free := func(name string) {
		t.Helper()
		if err := s.free(r.ctx, r.eng, name); err != nil {
			t.Fatal(err)
		}
	}
	free("blue")
	free("red") // the second try
	if len(s.on) != 0 || len(s.queue) != 0 {
		t.Fatalf("on the shelf: %v, in the queue: %v; want nothing", s.on, s.queue)
	}

	gone := box{Name: "gone", Run: workflow.RunRef{ID: "no-such-run"}}
	for _, b := range []box{{Name: "red"}, green, gone, black} {
		if _, err := s.take(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.eng.Cancel(r.ctx, green.Run); err != nil {
		t.Fatal(err)
	}
	if _, err := over.Attach(r.eng, green.Run).Result(r.ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("green: %v, want its cancel", err)
	}
	free("red")
	if !s.on["black"] || len(s.on) != 1 || len(s.queue) != 0 {
		t.Errorf("on the shelf: %v, in the queue: %v; want black alone on it", s.on, s.queue)
	}
	if _, err := over.Attach(r.eng, black.Run).Result(r.ctx); err != nil {
		t.Errorf("black was not told: %v", err)
	}
}
