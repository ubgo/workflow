package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// slowEar is a memory backend with a notifier that, once its ctx has ended, puts its
// connection away only when let is closed.
type slowEar struct {
	*memory.Backend
	in, closing, let chan struct{}
}

func (s *slowEar) Has(c backend.Capability) bool { return c == backend.CapNotify || s.Backend.Has(c) }

func (s *slowEar) Listen(ctx context.Context, wake func()) error {
	close(s.in)
	<-ctx.Done()
	close(s.closing)
	<-s.let
	return nil
}

// drained starts a worker on a slowEar and drains it. ended gets what Start returns.
func drained(t *testing.T) (s *slowEar, ended chan error) {
	t.Helper()
	s = &slowEar{Backend: memory.New(), in: make(chan struct{}), closing: make(chan struct{}), let: make(chan struct{})}
	w := engine.New(s).Worker()
	ended = make(chan error, 1)
	go func() { ended <- w.Start(t.Context()) }()
	select {
	case <-s.in:
	case <-time.After(10 * time.Second):
		t.Fatal("setting: the worker never listened")
	}
	if err := w.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	<-s.closing
	return s, ended
}

// TestStartWaitsForItsNotifier: an app closes the database when Start has returned, as
// Drain says. The notifier has let go of its connection by then.
func TestStartWaitsForItsNotifier(t *testing.T) {
	t.Parallel()
	s, ended := drained(t)
	select {
	case err := <-ended:
		t.Errorf("Start returned (%v) while the notifier still had its connection", err)
		close(s.let)
		return
	case <-time.After(500 * time.Millisecond):
	}
	close(s.let)
	if err := <-ended; err != nil {
		t.Errorf("Start: %v", err)
	}
}

// TestANotifierThatHangsDoesNotHoldStart: Start gives up on a notifier that never returns.
func TestANotifierThatHangsDoesNotHoldStart(t *testing.T) {
	t.Parallel()
	s, ended := drained(t)
	defer close(s.let)
	select {
	case err := <-ended:
		if err != nil {
			t.Errorf("Start: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Error("Start still waits for the notifier after 30 seconds")
	}
}
