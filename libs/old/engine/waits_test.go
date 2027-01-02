package engine_test

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
)

// waitMax is the longest a test waits for one thing before it fails.
const waitMax = 30 * time.Second

// recv receives from ch, and fails the test when nothing comes.
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitMax):
		t.Fatalf("waited %v for %s", waitMax, what)
		panic("unreachable")
	}
}

// stopped is recv for a worker told to stop: it says what still runs.
func stopped(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(waitMax):
		buf := make([]byte, 1<<16)
		t.Fatalf("the worker did not stop in %v:\n%s", waitMax, buf[:runtime.Stack(buf, true)])
		return nil
	}
}

// hold keeps a step that ignores its ctx until release is closed, or the test
// is over: a test that failed before its release still ends.
func hold(t *testing.T, release <-chan struct{}) {
	select {
	case <-release:
	case <-t.Context().Done():
	case <-time.After(waitMax):
		t.Errorf("a step was held for %v", waitMax)
	}
}

// within waits until cond holds, and reports whether it did before limit was
// over or ctx ended. It asks cond again at each change something here told of, and at no
// other time: what cond reads must tell (changed, a toldCount, a Backend, a
// syncBuf, an observer of notices), or the wait ends at its limit. A step, a
// backend or an observer calls it, which may not end the test as eventually
// does.
func within(ctx context.Context, limit time.Duration, cond func() bool) bool {
	over := time.After(limit)
	for {
		next := news.next() // before cond looks: a change after its look is not missed
		if cond() {
			return true
		}
		select {
		case <-next:
		case <-ctx.Done():
			return false
		case <-over:
			return cond()
		}
	}
}

// news is where everything a test waits on tells of its changes.
var news broadcast

// changed tells every wait to look again.
func changed() { news.tell() }

// broadcast wakes all who wait for the next change.
type broadcast struct {
	mu sync.Mutex
	ch chan struct{} // nil: nobody waits
}

// next returns a channel that is closed at the next tell.
func (b *broadcast) next() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ch == nil {
		b.ch = make(chan struct{})
	}
	return b.ch
}

func (b *broadcast) tell() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ch != nil {
		close(b.ch)
		b.ch = nil
	}
}

// toldCount is a counter that tells when it grows.
type toldCount struct{ n atomic.Int64 }

func (c *toldCount) Load() int64 { return c.n.Load() }

func (c *toldCount) Add(d int64) int64 {
	defer changed()
	return c.n.Add(d)
}

// fakeClock is a clock.Fake that tells when a timer is set or stopped: who
// waits for the clock is ready to be moved on.
type fakeClock struct{ *clock.Fake }

func (c *fakeClock) NewTimer(d time.Duration) clock.Timer {
	defer changed()
	return fakeTimer{c.Fake.NewTimer(d)}
}

type fakeTimer struct{ clock.Timer }

func (t fakeTimer) Stop() bool {
	defer changed()
	return t.Timer.Stop()
}

// armed is a clock that counts the timers set for d.
type armed struct {
	*fakeClock
	d   time.Duration
	set toldCount
}

func (c *armed) NewTimer(d time.Duration) clock.Timer {
	t := c.fakeClock.NewTimer(d)
	if d == c.d {
		c.set.Add(1)
	}
	return t
}
