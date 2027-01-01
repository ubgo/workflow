package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// blocking is a flow whose first pass waits for its ctx to end and reports
// how long it ran; later passes return at once.
func blocking(name string, first *atomic.Bool, ran chan<- time.Duration) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "one", func(c context.Context) (out, error) {
			if !first.Load() {
				return out{N: 1}, nil
			}
			t0 := time.Now()
			<-c.Done()
			first.Store(false)
			ran <- time.Since(t0)
			return out{}, c.Err()
		})
	})
}

// leaseRig is a rig with a worker for a flow whose first pass lasts as long as it
// may. fn answers the renewals of that pass, and calls counts them.
func leaseRig(t *testing.T, fn func(context.Context) error, lease time.Duration) (r *rig, calls *atomic.Int32, ran chan time.Duration, fl workflow.Flow[in, out]) {
	t.Helper()
	r = newRig(t)
	var first atomic.Bool // true while the first pass runs
	first.Store(true)
	calls = new(atomic.Int32)
	r.eng = r.engineOn(&hooked{Backend: r.be, renew: func(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
		if first.Load() {
			calls.Add(1)
			return false, fn(ctx)
		}
		return r.be.Renew(ctx, run, l, d)
	}}, engine.Lease(lease), engine.GiveBackDelay(20*time.Millisecond))
	ran = make(chan time.Duration, 1)
	fl = blocking("lease", &first, ran)
	r.worker(r.eng, defs(fl))
	return r, calls, ran, fl
}

// A renewal that hangs (a store cut off by the network) does not keep the pass
// alive: its worker stops it before the lease ends.
func TestLeaseFenceWhileRenewHangs(t *testing.T) {
	const lease = 1500 * time.Millisecond
	hang := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	r, _, ran, fl := leaseRig(t, hang, lease)
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-ran:
		if d >= lease {
			t.Fatalf("the pass ran %v, past the lease %v", d, lease)
		}
	case <-time.After(3 * lease):
		t.Fatal("the pass was not fenced while its renewal hung")
	}
	if got, err := h.Result(r.ctx); err != nil || got.N != 1 {
		t.Fatalf("result %+v, %v", got, err)
	}
}

// A renewal the store refuses at once is retried every lease/12, not in a
// tight loop, until the fence.
func TestLeaseRenewBacksOff(t *testing.T) {
	const lease = 1200 * time.Millisecond
	refuse := func(context.Context) error { return errors.New("connection refused") }
	r, calls, ran, fl := leaseRig(t, refuse, lease)
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "a"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ran:
	case <-time.After(3 * lease):
		t.Fatal("the pass was not fenced")
	}
	if n := calls.Load(); n < 2 || n > 10 {
		t.Fatalf("%d renewals in the first pass, want a few spaced lease/12 apart", n)
	}
}

// An observer that panics on a run's end is logged; the worker lives on.
func TestObserverPanicAfterSettle(t *testing.T) {
	obs := func(o journal.Observed) {
		if o.Status == journal.RunDone {
			panic("observer broke on done")
		}
	}
	r := newRig(t, engine.Observe(obs))
	var n atomic.Int32
	fl := plain("obsdone", &n)
	r.worker(r.eng, defs(fl))
	for i, id := range []string{"a", "b"} {
		h, err := fl.Start(r.ctx, r.eng, in{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := h.Result(r.ctx); err != nil || got.N != i+1 {
			t.Fatalf("run %s: %+v, %v", id, got, err)
		}
	}
	r.eventually("the panic logged", func() bool { return strings.Contains(r.log.String(), "observer panicked") })
}

var beatFlow = workflow.Define("beat", func(workflow.Ctx, in) (int, error) { return 1, nil }, workflow.Version(2))

// A worker says that it lives and what it serves, once per quarter of LiveWithin
// however often it claims, and leaves the list when it stops cleanly.
func TestWorkerSendsHeartbeats(t *testing.T) {
	r := newFakeRig(t)
	var sent atomic.Int64
	var last atomic.Pointer[backend.NodeInfo]
	be := &hooked{Backend: r.be, heartbeat: func(ctx context.Context, n backend.NodeInfo) error {
		sent.Add(1)
		last.Store(&n)
		return r.be.Heartbeat(ctx, n)
	}}
	eng := r.engineOn(be, engine.Poll(time.Second), engine.Node("n"))
	w := eng.Worker(engine.LiveWithin(40 * time.Second))
	if err := w.Register(beatFlow); err != nil {
		t.Fatal(err)
	}
	stop := r.stoppable(w)
	for range 21 { // 0 s to 20 s: due at 0, 10 and 20
		if err := w.Idle(r.ctx); err != nil {
			t.Fatal(err)
		}
		r.fk.Advance(time.Second)
	}
	if err := w.Idle(r.ctx); err != nil {
		t.Fatal(err)
	}
	if n := sent.Load(); n != 3 {
		t.Fatalf("%d heartbeats in 21 seconds, want 3", n)
	}
	n := last.Load()
	if n.Node != "n" || !slices.Equal(n.Versions("beat"), []int{2}) {
		t.Fatalf("the heartbeat says %+v, want node n with beat version 2", n)
	}
	if ns, err := eng.Nodes(r.ctx, time.Minute); err != nil || len(ns) != 1 {
		t.Fatalf("the nodes while it runs: %+v, %v", ns, err)
	}
	stop()
	if ns, err := eng.Nodes(r.ctx, time.Minute); err != nil || len(ns) != 0 {
		t.Fatalf("the nodes after a clean stop: %+v, %v; want none", ns, err)
	}
}

// A heartbeat that fails is logged, and the worker runs what is due and stops as
// usual.
func TestAFailedHeartbeatStopsNoWorker(t *testing.T) {
	r := newRig(t)
	beaten := make(chan struct{})
	beat := sync.OnceFunc(func() { close(beaten) })
	eng := r.engineOn(&hooked{Backend: r.be, before: func(_ context.Context, method string) error {
		if method == "Heartbeat" {
			beat()
		}
		if method == "Heartbeat" || method == "Leave" {
			return errors.New("no node list today")
		}
		return nil
	}})
	w := eng.Worker()
	if err := w.Register(beatFlow); err != nil {
		t.Fatal(err)
	}
	done := begin(r.ctx, w)
	// the loop claims, then sends the heartbeat: a run that is there before the first one
	// may end, and the drain stop the worker, while it is sent, which is not logged
	select {
	case <-beaten:
	case <-r.ctx.Done():
		t.Fatal("no heartbeat was sent")
	}
	h, err := beatFlow.Start(r.ctx, eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := h.Result(r.ctx); err != nil || v != 1 {
		t.Fatalf("the run beside failed heartbeats: %d, %v", v, err)
	}
	if err := w.Drain(r.ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("the worker ended with %v", err)
	}
	for _, want := range []string{"heartbeat failed", "stays listed"} {
		if !strings.Contains(r.log.String(), want) {
			t.Errorf("the log does not say %q", want)
		}
	}
}

// A backend that says it has no node list is sent no heartbeat, whatever methods it
// has.
func TestNoHeartbeatWithoutTheAbility(t *testing.T) {
	r := newRig(t)
	var asked atomic.Int64
	w := r.engineOn(&hooked{
		Backend: r.be,
		has:     func(c backend.Capability) bool { return c != backend.CapNodes },
		before: func(_ context.Context, method string) error {
			if method == "Heartbeat" || method == "Leave" {
				asked.Add(1)
			}
			return nil
		},
	}).Worker()
	if err := w.Register(beatFlow); err != nil {
		t.Fatal(err)
	}
	done := begin(r.ctx, w)
	if err := w.Idle(r.ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Drain(r.ctx); err != nil {
		t.Fatal(err)
	}
	<-done
	if n := asked.Load(); n != 0 {
		t.Fatalf("%d calls of an ability the backend does not have", n)
	}
}

// A Renew that does not return when its ctx ends (a driver blocked in a socket
// read or a COMMIT) must not keep the pass alive past the lease.
func TestLeaseFenceWhileRenewIgnoresItsCtx(t *testing.T) {
	const lease = 30 * time.Second
	stuck, renewing, finish := make(chan struct{}), make(chan struct{}, 9), make(chan struct{})
	r := newFakeRig(t)
	be := &hooked{Backend: r.be, renew: func(context.Context, workflow.RunID, journal.Lease, time.Duration) (bool, error) {
		renewing <- struct{}{}
		<-stuck
		return false, context.DeadlineExceeded
	}}
	var running, entered toldCount
	var most atomic.Int64
	fl := workflow.Define("deaf", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "pay", func(c context.Context) (out, error) {
			entered.Add(1)
			n := running.Add(1)
			defer running.Add(-1)
			if n > most.Load() {
				most.Store(n)
			}
			select { // an action that honours its ctx
			case <-c.Done():
				return out{}, c.Err()
			case <-finish:
				return out{N: 1}, nil
			}
		})
	})
	clk := &armed{fakeClock: r.fk, d: lease / 3} // the first pass's keeper, which waits that long for its renewal
	e1 := engine.New(be, engine.Clock(clk), logTo(r.log), engine.Lease(lease))
	r.worker(e1, defs(fl), engine.Slots(1))
	h, err := fl.Start(r.ctx, e1, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	// Moved before the keeper waits, the clock would leave its timer late, and the renewal
	// would never come.
	r.eventually("the first pass, and its keeper waiting", func() bool { return running.Load() == 1 && clk.set.Load() > 0 })
	r.fk.Advance(lease / 3)
	recv(t, renewing, "the renewal that hangs")
	e2 := r.engine(engine.Lease(lease))
	r.worker(e2, defs(fl))
	r.fk.Advance(2*lease/3 - time.Millisecond) // just before the store lets another worker take the run
	r.eventually("the first pass to be fenced", func() bool { return running.Load() == 0 })
	r.fk.Advance(time.Second)
	e2.Wake()
	r.eventually("another worker's pass", func() bool { return entered.Load() == 2 })
	n := most.Load()
	close(stuck)
	close(finish)
	r.eventually("the run done", func() bool { return r.status(h.Ref()) == journal.RunDone })
	if n > 1 {
		t.Fatalf("%d passes ran the action at once: the first was not fenced at its lease's end while its Renew hung", n)
	}
}

// zombie freezes one process inside the Get of a Call's timeout.
type zombie struct {
	*Backend
	frozen chan struct{}
	thaw   chan struct{}
	did    chan error
	hit    atomic.Bool
}

func (z *zombie) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	if ref.Flow == "latechild" && ref.Key != "" && !z.hit.Swap(true) {
		close(z.frozen)
		<-z.thaw
		ctx = context.WithoutCancel(ctx)
	}
	return z.Backend.Get(ctx, ref)
}

func (z *zombie) Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	cs, err := z.Backend.Cancel(context.WithoutCancel(ctx), id)
	select {
	case z.did <- err:
	default:
	}
	return cs, err
}

func (z *zombie) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if z.hit.Load() { // the whole process is frozen
		<-ctx.Done()
		return false, ctx.Err()
	}
	return z.Backend.Renew(ctx, run, l, d)
}

// Claim: a frozen process takes no run either.
func (z *zombie) Claim(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if z.hit.Load() {
		return nil, nil, nil
	}
	return z.Backend.Claim(ctx, r)
}

// A pass that froze as its Call timed out, and goes on after another worker ended
// the run and an operator reset it, does not stop the child of the new attempt.
func TestALatePassLeavesTheNextAttemptsChild(t *testing.T) {
	const lease = 600 * time.Millisecond
	r := newRig(t)
	z := &zombie{Backend: r.be, frozen: make(chan struct{}), thaw: make(chan struct{}), did: make(chan error, 1)}
	sig := workflow.NewSignal[string]("go")
	child := workflow.Define("latechild", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Wait(ctx, "w", sig); err != nil {
			return out{}, err
		}
		return out{N: 7}, nil
	}, workflow.Accepts(sig))
	parent := workflow.Define("lateparent", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Call(ctx, "c", child, v, workflow.Timeout(400*time.Millisecond))
	})
	e1 := r.engineOn(z, engine.Lease(lease))
	first := r.worker(e1, defs(parent))
	e2 := r.engine(engine.Lease(lease))
	r.worker(e2, defs(child))
	h, err := parent.Start(r.ctx, e2, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, z.frozen, "the timeout's cancel")
	e3 := r.engine(engine.Lease(lease))
	r.worker(e3, defs(parent)) // another process takes the run
	r.eventually("parent failed by its timeout", func() bool {
		row, err := r.be.Get(r.ctx, h.Ref())
		return err == nil && row.Status == journal.RunFailed
	})
	// an operator resets the run: the call starts its child again under the same key
	if err := e3.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); err != nil {
		t.Fatal(err)
	}
	var kid backend.RunRow
	r.eventually("the child's second attempt waits", func() bool {
		p, _ := r.be.Query(r.ctx, backend.RunQuery{Flow: "latechild"})
		if len(p.Runs) == 1 && p.Runs[0].Attempt == 2 && p.Runs[0].Status == journal.RunWaiting {
			kid = p.Runs[0]
			return true
		}
		return false
	})
	close(z.thaw)
	if err := first.Drain(r.ctx); err != nil { // the late pass is over
		t.Fatal(err)
	}
	select {
	case err := <-z.did:
		t.Errorf("the late pass sent a cancel to the next attempt's child: %v", err)
	default:
	}
	if row, err := r.be.Get(r.ctx, workflow.RunRef{ID: kid.ID}); err != nil || row.Status != journal.RunWaiting {
		t.Errorf("the next attempt's child is %s (%v), want it waiting", row.Status, err)
	}
}

// A pass that winds down past its lease after a cancel request (a call that
// ignores its ctx) keeps renewing until it returns: no other worker claims
// the run meanwhile, the call runs once, and the pass's own settle ends the
// run: its body finished anyway, so the run is done.
func TestLeaseKeptAfterCancelRequest(t *testing.T) {
	const lease = 30 * time.Second
	r := newFakeRig(t)
	var renewed toldCount
	be := &hooked{Backend: r.be, renew: func(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
		if err := ctx.Err(); err != nil { // as a database does
			return false, err
		}
		cancel, err := r.be.Renew(ctx, run, l, d)
		renewed.Add(1)
		return cancel, err
	}}
	clk := &armed{fakeClock: r.fk, d: lease / 3} // the holder's keeper, which waits that long for each renewal
	opts := []engine.Option{logTo(r.log), engine.Lease(lease), engine.GiveBackDelay(20 * time.Millisecond)}
	r.eng = engine.New(be, append(opts, engine.Clock(clk))...)
	other := engine.New(be, append(opts, engine.Clock(r.fk))...)
	var entered atomic.Int32
	started, release := make(chan struct{}, 4), make(chan struct{})
	fl := workflow.Define("keep-after-cancel", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "stubborn", func(context.Context) (out, error) {
			entered.Add(1)
			started <- struct{}{}
			hold(t, release) // ignores its ctx
			return out{N: 1}, nil
		})
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, started, "the step")
	r.worker(other, defs(fl)) // a second process ready to claim
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	// The clock moves on only when the keeper waits for its next renewal: moved
	// before, the timer would be set late and that renewal come after its time.
	renewals := func(due int) {
		t.Helper()
		r.eventually("the renewals due by now, and the keeper waiting for the next", func() bool {
			n := renewed.Load()
			return n >= int64(due) && clk.set.Load() > n
		})
	}
	renewals(0)
	for i := range 36 { // three leases in small steps, a renewal in each third of a lease
		r.fk.Advance(lease / 12)
		renewals((i + 1) / 4)
		r.idle(other) // it looked for work at this time and took none
	}
	close(release)
	got, err := h.Result(r.ctx) // the holder's own settle: its body finished, so done
	if err != nil || got.N != 1 {
		t.Fatalf("result %+v, %v; want the holder's done with N=1 (a second claim ends it cancelled)", got, err)
	}
	r.fk.Advance(lease)
	r.idle(r.eng)
	r.idle(other) // a second claim would have entered the call by now
	if n := entered.Load(); n != 1 {
		t.Fatalf("the call was entered %d times, want 1", n)
	}
}

// The ctx that a call got ends with its pass, while the worker goes on. Left alone,
// the ctx of the worker would hold one for each pass it ever ran.
func TestAPassEndsItsCtx(t *testing.T) {
	r := newRig(t)
	r.eng = r.engine()
	got := make(chan context.Context, 1)
	fl := workflow.Define("ctx-ends", func(ctx workflow.Ctx, _ in) (out, error) {
		return workflow.Run(ctx, "one", func(c context.Context) (out, error) {
			got <- c
			return out{}, nil
		})
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	select {
	case <-(<-got).Done():
	case <-time.After(waitMax):
		t.Fatal("the pass is over and its ctx is not")
	}
}
