package enginetest_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// unheard is a real clock on which a timer of at least from never fires: the
// goroutine that waits for it did not get its turn yet, as on a machine that was
// suspended or has too much to do. The time itself is right.
type unheard struct {
	clock.Real
	from time.Duration
}

func (c unheard) NewTimer(d time.Duration) clock.Timer {
	if d >= c.from {
		return silentTimer{}
	}
	return c.Real.NewTimer(d)
}

type silentTimer struct{}

func (silentTimer) C() <-chan time.Time { return nil }

func (silentTimer) Stop() bool { return true }

// heldAnswer holds the answer of the first claim that took a run, or of the first
// admission, until held returns. The database has done the work by then.
type heldAnswer struct {
	*sqlstore.Backend
	admission bool
	once      sync.Once
	held      func()
}

func (b *heldAnswer) Claim(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	cs, ch, err := b.Backend.Claim(ctx, r)
	if len(cs) > 0 && !b.admission {
		b.once.Do(b.held)
	}
	return cs, ch, err
}

func (b *heldAnswer) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	ok, cs, err := b.Backend.Admit(ctx, a)
	if b.admission {
		b.once.Do(b.held)
	}
	return ok, cs, err
}

// Two machines on one database: the first gets an answer, of its claim or of the
// admission, only when its lease is over and the second one runs the run, and the
// goroutine that keeps its lease had no turn meanwhile. The first begins no body,
// and the run ends once, by the second.
func TestALateClaimBeginsNoBodyBesideTheNextHolder(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, admission := range []bool{false, true} {
			name := "claim"
			if admission {
				name = "admission"
			}
			t.Run(name, func(t *testing.T) { lateBesideTheNext(t, e, admission) })
		}
	})
}

func lateBesideTheNext(t *testing.T, e enginetest.Engine, admission bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	loc := e.Loc(t)
	var mu sync.Mutex
	var bodies []string // the node each body began on
	var ends atomic.Int32
	var told bell
	observe := engine.Observe(func(o journal.Observed) {
		if o.Status == journal.RunDone {
			ends.Add(1)
			told.ring()
		}
	})
	began, answered, release := make(chan struct{}, 1), make(chan struct{}), make(chan struct{})
	flow := func(node string, body func()) workflow.Flow[int, int] {
		fl := workflow.Define("late-claim", func(ctx workflow.Ctx, i int) (int, error) {
			mu.Lock()
			bodies = append(bodies, node)
			mu.Unlock()
			body()
			return i, ctx.Err()
		})
		if admission { // a run without a limit is not admitted
			return fl.LimitBy(2, func(int) string { return "late" })
		}
		return fl
	}
	get := func(ch <-chan struct{}, what string) {
		select {
		case <-ch:
		case <-ctx.Done():
			t.Errorf("waiting for %s: %v", what, ctx.Err())
		}
	}
	second := engine.New(e.Open(t, loc).Backend(), engine.Poll(20*time.Millisecond), engine.Node("second"), observe)
	late := &heldAnswer{Backend: e.Open(t, loc).Backend(), admission: admission, held: func() {
		defer close(answered)
		startWorker(t, ctx, second, flow("second", func() { close(began); get(release, "the release") })) // it finds the run once the lease is over
		get(began, "the second worker's body")
	}}
	const poll = 20 * time.Millisecond
	first := engine.New(late, engine.Poll(poll), engine.Node("first"), engine.Lease(time.Second), engine.Clock(unheard{from: 2 * poll}), observe)
	fl := flow("first", func() {})
	h, err := fl.Start(ctx, first, 7)
	if err != nil {
		t.Fatal(err)
	}
	w := first.Worker(engine.Slots(1)) // else it takes the run again itself once the lease is over
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	get(answered, "the late answer")
	if err := w.Drain(ctx); err != nil { // the late pass is over
		t.Error(err)
	}
	if err := <-done; err != nil {
		t.Error(err)
	}
	if row, err := second.Get(ctx, h.Ref()); err != nil || row.Status != journal.RunRunning || row.Node != "second" {
		t.Errorf("after the late pass the run is %s on %q (%v), want it running on the second", row.Status, row.Node, err)
	}
	close(release)
	if got, err := h.Result(ctx); err != nil || got != 7 {
		t.Fatalf("the run answers %d, %v", got, err)
	}
	told.until(t, ctx, "the end told", func() bool { return ends.Load() > 0 })
	mu.Lock()
	defer mu.Unlock()
	if n := ends.Load(); n != 1 || !slices.Equal(bodies, []string{"second"}) {
		t.Errorf("%d ends, bodies on %v; want one end and one body, on the second", n, bodies)
	}
}

// heldSave holds the answer of the first save until the lease it was written under
// is over, by the database's clock.
type heldSave struct {
	*sqlstore.Backend
	t     *testing.T
	once  sync.Once
	saves atomic.Int32
}

func (b *heldSave) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	err := b.Backend.Put(ctx, run, l, recs...)
	b.saves.Add(1)
	b.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second) // the call's own time is over with the lease
		defer cancel()
		if err := asked(ctx, func() bool {
			row, err := b.Get(ctx, workflow.RunRef{ID: run})
			now, nerr := b.Now(ctx)
			return err == nil && nerr == nil && !row.LeaseEnd.IsZero() && now.After(row.LeaseEnd)
		}); err != nil {
			b.t.Errorf("waiting for the lease to be over: %v", err)
		}
	})
	return err
}

// The save that an action runs is answered after the lease: the action does not
// start, the save is taken back under the token nobody has moved yet, and the next
// claim runs the action once, with no dead worker and no doubt on the record.
func TestALateSaveIsTakenBack(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		const poll, lease = 20 * time.Millisecond, time.Second
		be := &heldSave{Backend: e.Open(t, e.Loc(t)).Backend(), t: t}
		eng := engine.New(be, engine.Poll(poll), engine.Lease(lease), engine.Clock(unheard{from: 2 * poll}), engine.MaxReclaims(1))
		var after []int32 // how many saves each start of the action came after
		fl := workflow.Define("late-save", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "charge", func(context.Context) (int, error) { after = append(after, be.saves.Load()); return 1, nil })
		})
		h, err := fl.Start(ctx, eng, 7)
		if err != nil {
			t.Fatal(err)
		}
		w := eng.Worker(engine.Slots(1))
		if err := w.Register(fl); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		if _, err := h.Result(ctx); err != nil {
			t.Fatal(err)
		}
		x, err := history.Read(ctx, eng.Backend(), h.Ref())
		if err != nil {
			t.Fatal(err)
		}
		if r := x.Records[0]; !slices.Equal(after, []int32{3}) || r.Tries != 1 || r.Reclaims != 0 || r.Unsure {
			t.Errorf("the action started after %v saves; %d tries, %d dead workers, unsure %v; want once, after 3 (saved, taken back, saved), and 1, 0, false", after, r.Tries, r.Reclaims, r.Unsure)
		}
	})
}

// shortLeases waits for as long as a lease lasts by the database's clock: a claim
// takes a run of its own under one, and another worker's claim gets that run only
// when it is over.
type shortLeases struct{ be *sqlstore.Backend }

func newShortLeases(t *testing.T, e enginetest.Engine) shortLeases {
	return shortLeases{e.Open(t, e.Loc(t)).Backend()}
}

func (s shortLeases) takenOver(ctx context.Context, lease time.Duration) error {
	if _, err := s.be.Create(ctx, planRun()); err != nil {
		return err
	}
	req := planClaim(1)
	req.Lease = lease
	if cs, _, err := s.be.Claim(ctx, req); err != nil {
		return err
	} else if len(cs) != 1 {
		return fmt.Errorf("a claim took %d runs, want the one made for it", len(cs))
	}
	req.Node = "n2"
	req.Lease = time.Hour // a later call gets a run of its own
	return asked(ctx, func() bool {
		cs, _, err := s.be.Claim(ctx, req)
		return err == nil && len(cs) == 1
	})
}
