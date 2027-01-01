package engine_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// box is a box that needs a place on the shelf, and the run that looks after it.
type box struct {
	Name string
	Run  workflow.RunRef
}

// shelf stands for two tables of your app: the places with the box on each, and the boxes
// that wait for one. What a method does under the lock is one transaction there.
type shelf struct {
	mu     sync.Mutex
	places int
	on     map[string]bool
	queue  []box
	full   chan string // told of a box that has to wait
}

// take gives the box a place, or puts it in the queue. Asked again, it finds the place that
// the box has.
func (s *shelf) take(b box) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.on[b.Name] {
		return true, nil
	}
	if len(s.on) < s.places {
		s.on[b.Name] = true
		return true, nil
	}
	if slices.ContainsFunc(s.queue, func(q box) bool { return q.Name == b.Name }) {
		return false, nil
	}
	s.queue = append(s.queue, b)
	s.full <- b.Name
	return false, nil
}

// free takes the box off the shelf and out of the queue, and hands the places that are free
// to the first ones in the queue. Then it tells them. A box leaves the queue only after the
// signal is kept, so a try that comes after a crash tells it again, and its DeliveryID keeps
// the second signal from counting.
func (s *shelf) free(ctx context.Context, h workflow.Host, name string) error {
	for _, b := range s.handOn(name) {
		err := workflow.Send(ctx, h, b.Run, placeIsYours, true, workflow.DeliveryID("place"))
		switch {
		case errors.Is(err, workflow.ErrRunEnded), errors.Is(err, workflow.ErrNotFound):
			err = s.free(ctx, h, b.Name) // it was cancelled while it waited: the next one gets the place
		case err == nil:
			s.told(b.Name)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// handOn returns the boxes that have a place and were not told so yet. It is a transaction
// that is over before anything is sent: in SQLite a Send inside it would wait for its lock.
func (s *shelf) handOn(name string) (tell []box) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.on, name)
	s.queue = slices.DeleteFunc(s.queue, func(b box) bool { return b.Name == name })
	for _, b := range s.queue {
		if len(s.on) < s.places {
			s.on[b.Name] = true
		}
		if s.on[b.Name] {
			tell = append(tell, b)
		}
	}
	return tell
}

func (s *shelf) told(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queue = slices.DeleteFunc(s.queue, func(b box) bool { return b.Name == name })
}

var (
	placeIsYours = workflow.NewSignal[bool]("place-is-yours")
	fetched      = workflow.NewSignal[string]("fetched")
)

// The shelf has one place. The run of the red box fails while the box stands there, and the
// blue one still waits: with LimitBy(1) in place of the table it would be let in now. When
// the red run is repaired and its box is fetched, the blue box gets the place.
//
// A cancelled run frees nothing either. Free its place, or its turn in the queue, where you
// cancel it.
func Example_placesInATable() {
	store := &shelf{places: 1, on: map[string]bool{}, full: make(chan string, 1)}
	eng := engine.New(memory.New())
	var hasPaper atomic.Bool

	keep := workflow.Define("box.keep", func(ctx workflow.Ctx, name string) (string, error) {
		me := box{Name: name, Run: workflow.Info(ctx).Ref}
		has, err := workflow.Run(ctx, "take", func(context.Context) (bool, error) { return store.take(me) })
		if err != nil {
			return "", err
		}
		if !has {
			if _, err := workflow.Wait(ctx, "place", placeIsYours); err != nil {
				return "", err
			}
		}
		_, err = workflow.Run(ctx, "label", func(context.Context) (string, error) {
			if !hasPaper.Load() {
				return "", workflow.Permanent(errors.New("the printer has no paper"))
			}
			return "label of " + name, nil
		})
		if err != nil {
			return "", err // the box stays on the shelf
		}
		by, err := workflow.Wait(ctx, "fetch", fetched)
		if err != nil {
			return "", err
		}
		_, err = workflow.Run(ctx, "free", func(ctx context.Context) (bool, error) { return true, store.free(ctx, eng, name) })
		return name + " fetched by " + by, err
	}, workflow.Accepts(placeIsYours, fetched))

	worker := eng.Worker()
	if err := worker.Register(keep); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	red, err := keep.Start(ctx, eng, "red")
	if err != nil {
		log.Fatal(err)
	}
	_, err = red.Result(ctx)
	fmt.Println("red failed:", err != nil)
	blue, err := keep.Start(ctx, eng, "blue")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(<-store.full, "has to wait")

	hasPaper.Store(true)
	if err := eng.Reset(ctx, red.Ref(), journal.ResetRequest{From: "label#0"}); err != nil {
		log.Fatal(err)
	}
	for _, run := range []workflow.Handle[string]{red, blue} {
		if err := workflow.Send(ctx, eng, run.Ref(), fetched, "alice"); err != nil {
			log.Fatal(err)
		}
		fmt.Println(run.Result(ctx))
	}
	// Output:
	// red failed: true
	// blue has to wait
	// red fetched by alice <nil>
	// blue fetched by alice <nil>
}
