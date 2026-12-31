// Package workertest runs a worker for the length of a test of this repository.
package workertest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine"
)

// stopWithin is how long a worker of Start has to finish its runs, and
// then how long the calls it stopped have to return.
const stopWithin = 20 * time.Second

// Start starts w for the length of a test. Register its flows and
// schedules first. When the test ends the worker is drained, and the test fails
// if Drain or Start returned an error.
//
// Call stop to drain it earlier, for example because the engine tells its
// Observer of the end of a run only after Result has returned: once stop is
// back, everything was told. Later calls of stop do nothing.
//
// The worker does not end with a ctx of the test, so that it can still finish
// its runs. A call that never returns fails the test, and does not hang it.
func Start(t testing.TB, w *engine.Worker) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended, drained := make(chan error, 1), make(chan error, 1)
	go func() { ended <- w.Start(ctx) }()
	stop = sync.OnceFunc(func() {
		defer cancel()
		gentle, over := context.WithTimeout(ctx, stopWithin)
		defer over()
		last, giveUp := context.WithTimeout(ctx, 2*stopWithin)
		defer giveUp()
		go func() { drained <- w.Drain(gentle) }()
		returns := func(what string, returned <-chan error) {
			t.Helper()
			select {
			case err := <-returned:
				if err != nil {
					t.Errorf("the worker's %s: %v", what, err)
				}
			case <-last.Done():
				t.Errorf("the worker's %s did not return: a call it runs heeds no ctx", what)
			}
		}
		returns("Drain", drained)
		returns("Start", ended)
	})
	t.Cleanup(stop)
	return stop
}
