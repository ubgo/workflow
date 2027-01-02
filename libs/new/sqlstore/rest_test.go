package sqlstore

import (
	"context"
	"sync"
	"testing"
	"time"
)

// restRig is a gate whose rests go by a clock that the test moves.
type restRig struct {
	*gate
	mu sync.Mutex
	at time.Time
}

func newRestRig() *restRig {
	r := &restRig{at: time.Unix(0, 1_000_000*int64(restEvery))} // the moment itself
	r.gate = &gate{bounds: oneWrite, rest: &rest{now: func() time.Time {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.at
	}}}
	return r
}

// endCtx is a ctx that says it ends at end, by the clock of the rig, and does not.
type endCtx struct {
	context.Context
	end time.Time
}

func (c endCtx) Deadline() (time.Time, bool) { return c.end, true }

// with is a ctx that has d left.
func (r *restRig) with(ctx context.Context, d time.Duration) context.Context {
	return endCtx{ctx, r.rest.now().Add(d)}
}

func (r *restRig) move(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.at = r.at.Add(d)
}

// write is one write that takes d.
func (r *restRig) write(t *testing.T, ctx context.Context, l lane, d time.Duration) {
	t.Helper()
	if err := r.enter(ctx, l); err != nil {
		t.Fatal(err)
	}
	r.move(d)
	r.leave()
}

// left is how long the gate has to rest from now on.
func (r *restRig) left() time.Duration {
	r.gate.mu.Lock()
	defer r.gate.mu.Unlock()
	return r.rest.left()
}

// TestRestHoldsBackWritesAlone: a store that kept the file busy lets no write in while it
// rests, but a renewal and a write whose ctx is nearly over; the rest of them go in at its
// end, which nobody has to tell them.
func TestRestHoldsBackWritesAlone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	r := newRestRig()
	r.write(t, ctx, laneWork, restEvery) // busy until the next moment
	in := make(chan lane, 2)
	for i, l := range []lane{laneWork, laneClaim} {
		go func() {
			if r.enter(ctx, l) == nil {
				in <- l
			}
		}()
		r.waiting(i + 1)
	}
	r.write(t, ctx, laneRenew, 0) // would hang if it waited
	r.write(t, r.with(ctx, urgentWithin-1), laneWork, 0)
	r.waiting(2)
	if len(in) != 0 {
		t.Fatal("a write went in while the store rests")
	}
	r.move(restFor)
	for range 2 {
		select {
		case <-in:
			r.leave()
		case <-ctx.Done():
			t.Fatal("the rest is over and a write still waits")
		}
	}
}

// TestRestLetsInAWriteThatWaitedLong: a write with time enough when it came waits in the
// line, and has little left when the rest begins: it goes in, before older ones with time.
func TestRestLetsInAWriteThatWaitedLong(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	r := newRestRig()
	if err := r.enter(ctx, laneWork); err != nil { // busy until the next moment
		t.Fatal(err)
	}
	in := make(chan string, 2)
	for i, w := range []struct {
		name string
		ctx  context.Context
	}{{"with time", r.with(ctx, time.Hour)}, {"nearly over", r.with(ctx, restEvery+urgentWithin-1)}} {
		go func() {
			if r.enter(w.ctx, laneWork) == nil {
				in <- w.name
			}
		}()
		r.waiting(i + 1)
	}
	r.move(restEvery)
	r.leave() // the rest begins
	for _, want := range []string{"nearly over", "with time"} {
		select {
		case got := <-in:
			if got != want {
				t.Fatalf("the write %s went in, want the one %s", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("the write %s still waits", want)
		}
		r.move(restFor)
		r.leave()
	}
}

// TestRestOnceAMoment: a store rests once at each moment, for restFor, when its writes took
// one part in restShare of the time before, or more.
func TestRestOnceAMoment(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name string
		busy time.Duration
		want time.Duration
	}{
		{"idle", 0, 0},
		{"now and then", restEvery/restShare - 1, 0},
		{"busy", restEvery / restShare, restFor},
	} {
		r := newRestRig()
		r.write(t, ctx, laneWork, 0)
		r.move(restFor)
		for range 3 {
			r.write(t, ctx, laneWork, c.busy)
			r.move(restEvery - restFor - c.busy)
			if got := r.left(); got != c.want {
				t.Errorf("%s: rests %v at the moment, want %v", c.name, got, c.want)
			}
			r.move(restFor)
			if got := r.left(); got != 0 {
				t.Errorf("%s: rests %v more after its rest", c.name, got)
			}
		}
	}
}

// TestRestBeginsBeforeAWriteThatLastsTooLong: a store starts no write that would still be at
// work at the moment, so that all stores of a file are quiet from the moment on.
func TestRestBeginsBeforeAWriteThatLastsTooLong(t *testing.T) {
	ctx := context.Background()
	const usual = 40 * time.Millisecond
	r := newRestRig()
	r.write(t, ctx, laneRenew, 0) // judges the moment of the start
	r.rest.writes = 0             // and is no usual write
	for range 5 {
		r.write(t, ctx, laneWork, usual)
	}
	r.move(restEvery - 5*usual - usual - 10*time.Millisecond) // 50 ms before the moment
	if got := r.left(); got != 0 {
		t.Fatalf("rests %v with time for a write", got)
	}
	r.move(20 * time.Millisecond)
	if got, want := r.left(), 30*time.Millisecond+restFor; got != want {
		t.Fatalf("30 ms before the moment: rests %v, want %v", got, want)
	}
	r.move(30*time.Millisecond + restFor)
	if got := r.left(); got != 0 {
		t.Fatalf("rests %v more, twice for one moment", got)
	}
}

// TestRestOfAStoreWithLongWrites: however long its writes take, a store rests for 210 ms at
// most and once a moment, and gets every write through. In such a rest too, a renewal and
// a write whose ctx is nearly over go on.
func TestRestOfAStoreWithLongWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, long := range []time.Duration{300 * time.Millisecond, 1400 * time.Millisecond, 1600 * time.Millisecond, 20 * time.Second} {
		r := newRestRig()
		begun := r.at
		var rested time.Duration
		for i := range 30 {
			length := r.left()
			if length > 2*restFor {
				t.Fatalf("writes of %v: a rest of %v before write %d", long, length, i)
			}
			if length > 0 && rested == 0 {
				r.write(t, ctx, laneRenew, 0) // would hang if it waited
				r.write(t, r.with(ctx, urgentWithin-1), laneWork, 0)
			}
			r.move(length)
			rested += length
			if more := r.left(); more != 0 {
				t.Fatalf("writes of %v: rests %v more after its rest", long, more)
			}
			r.write(t, ctx, laneWork, long)
		}
		if rested == 0 {
			t.Errorf("writes of %v: it never rested", long)
		}
		if moments := r.at.Sub(begun)/restEvery + 1; rested > moments*2*restFor {
			t.Errorf("writes of %v: rested %v in %d moments", long, rested, moments)
		}
	}
}

// TestRestWhenTheClockJumps: a jump to an earlier or a later time brings one rest at most,
// and none that is longer.
func TestRestWhenTheClockJumps(t *testing.T) {
	ctx := context.Background()
	for _, jump := range []time.Duration{-time.Hour, time.Hour, -restEvery, restEvery} {
		r := newRestRig()
		r.write(t, ctx, laneWork, 0)
		r.write(t, ctx, laneWork, restEvery/2)
		r.move(jump)
		if got := r.left(); got != restFor {
			t.Errorf("jump of %v: rests %v, want %v", jump, got, restFor)
		}
		r.move(jump) // and again, in the middle of the rest
		if got := r.left(); got != 0 {
			t.Errorf("two jumps of %v: rests %v more, and wrote nothing since", jump, got)
		}
	}
}
