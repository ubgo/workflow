package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// renewer wraps memory and answers the first pass's renewals with fn.
type renewer struct {
	*Backend
	first atomic.Bool // set while the first pass runs
	calls atomic.Int32
	fn    func(ctx context.Context) error
}

func (r *renewer) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if r.first.Load() {
		r.calls.Add(1)
		return false, r.fn(ctx)
	}
	return r.Backend.Renew(ctx, run, l, d)
}

// blocking is a flow whose first pass waits for its ctx to end and reports
// how long it ran; later passes return at once.
func blocking(name string, be *renewer, ran chan<- time.Duration) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "one", func(c context.Context) (out, error) {
			if !be.first.Load() {
				return out{N: 1}, nil
			}
			t0 := time.Now()
			<-c.Done()
			be.first.Store(false)
			ran <- time.Since(t0)
			return out{}, c.Err()
		})
	})
}

func leaseRig(t *testing.T, fn func(context.Context) error, lease time.Duration) (*rig, *renewer, chan time.Duration, workflow.Flow[in, out]) {
	t.Helper()
	r := newRig(t, engine.Lease(lease), engine.GiveBackDelay(20*time.Millisecond))
	be := &renewer{Backend: r.be, fn: fn}
	be.first.Store(true)
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), logTo(r.log), engine.Lease(lease), engine.GiveBackDelay(20*time.Millisecond))
	ran := make(chan time.Duration, 1)
	fl := blocking("lease", be, ran)
	r.worker(r.eng, defs(fl))
	return r, be, ran, fl
}

// A renewal that hangs (a store cut off by the network) does not keep the
// pass alive: the holder fences itself before the lease ends (6.5).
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
	r, be, ran, fl := leaseRig(t, refuse, lease)
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "a"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ran:
	case <-time.After(3 * lease):
		t.Fatal("the pass was not fenced")
	}
	if n := be.calls.Load(); n < 2 || n > 10 {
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

// beats is a memory backend that counts heartbeats and may refuse them.
type beats struct {
	*Backend
	n, left atomic.Int64
	fail    bool
	last    atomic.Pointer[backend.NodeInfo]
}

func (b *beats) Heartbeat(ctx context.Context, n backend.NodeInfo) error {
	b.n.Add(1)
	b.last.Store(&n)
	if b.fail {
		return errors.New("no heartbeat today")
	}
	return b.Backend.Heartbeat(ctx, n)
}

func (b *beats) Leave(ctx context.Context, node string) error {
	b.left.Add(1)
	if b.fail {
		return errors.New("no leaving today")
	}
	return b.Backend.Leave(ctx, node)
}

// mute is a backend that says it lists no nodes.
type mute struct{ *beats }

func (mute) Has(c backend.Capability) bool { return c != backend.CapNodes }

var beatFlow = workflow.Define("beat", func(workflow.Ctx, in) (int, error) { return 1, nil }, workflow.Version(2))

// TestWorkerSendsHeartbeats (design 4.9 point 7, 6.2.1): a worker says it lives
// and what it serves, once per quarter of LiveWithin however often it claims,
// and leaves the list when it stops cleanly.
func TestWorkerSendsHeartbeats(t *testing.T) {
	r := newFakeRig(t)
	be := &beats{Backend: r.be}
	eng := engine.New(be, engine.Clock(r.fk), engine.Poll(time.Second), logTo(r.log), engine.Node("n"))
	w := eng.Worker(engine.LiveWithin(40 * time.Second))
	if err := w.Register(beatFlow); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(r.ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	for range 21 { // 0 s to 20 s: due at 0, 10 and 20
		if err := w.Idle(r.ctx); err != nil {
			t.Fatal(err)
		}
		r.fk.Advance(time.Second)
	}
	if err := w.Idle(r.ctx); err != nil {
		t.Fatal(err)
	}
	if n := be.n.Load(); n != 3 {
		t.Fatalf("%d heartbeats in 21 seconds, want 3", n)
	}
	n := be.last.Load()
	if n.Node != "n" || !slices.Equal(n.Versions("beat"), []int{2}) {
		t.Fatalf("the heartbeat says %+v, want node n with beat version 2", n)
	}
	if ns, err := eng.Nodes(r.ctx, time.Minute); err != nil || len(ns) != 1 {
		t.Fatalf("the nodes while it runs: %+v, %v", ns, err)
	}
	stop()
	<-done
	if ns, err := eng.Nodes(r.ctx, time.Minute); err != nil || len(ns) != 0 {
		t.Fatalf("the nodes after a clean stop: %+v, %v; want none", ns, err)
	}
}

// TestAFailedHeartbeatStopsNoWorker: it is logged, and the worker runs what is
// due and stops as usual.
func TestAFailedHeartbeatStopsNoWorker(t *testing.T) {
	r := newRig(t)
	be := &beats{Backend: r.be, fail: true}
	eng := engine.New(be, engine.Poll(10*time.Millisecond), logTo(r.log))
	w := eng.Worker()
	if err := w.Register(beatFlow); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(r.ctx) }()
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

// TestNoHeartbeatWithoutTheAbility: a backend that says it has no node list is
// sent none, whatever methods it has.
func TestNoHeartbeatWithoutTheAbility(t *testing.T) {
	r := newRig(t)
	be := &beats{Backend: r.be}
	w := engine.New(mute{be}, engine.Poll(10*time.Millisecond), logTo(r.log)).Worker()
	if err := w.Register(beatFlow); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(r.ctx) }()
	if err := w.Idle(r.ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Drain(r.ctx); err != nil {
		t.Fatal(err)
	}
	<-done
	if n := be.n.Load() + be.left.Load(); n != 0 {
		t.Fatalf("%d calls of an ability the backend does not have", n)
	}
}

// A Renew that does not return when its ctx ends (a driver blocked in a socket
// read or a COMMIT) must not keep the pass alive past the lease.
func TestLeaseFenceWhileRenewIgnoresItsCtx(t *testing.T) {
	const lease = 30 * time.Second
	stuck, renewing, finish := make(chan struct{}), make(chan struct{}, 9), make(chan struct{})
	r := newFakeRig(t)
	be := &renewer{Backend: r.be, fn: func(context.Context) error { renewing <- struct{}{}; <-stuck; return context.DeadlineExceeded }}
	be.first.Store(true)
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
	e1 := engine.New(be, engine.Clock(r.fk), logTo(r.log), engine.Lease(lease))
	r.worker(e1, defs(fl), engine.Slots(1))
	h, err := fl.Start(r.ctx, e1, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("first pass", func() bool { return running.Load() == 1 })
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

// A pass that froze as its Call timed out, and goes on after another worker
// ended the run and an operator reset it, does not stop the child of the new
// attempt (design 6.5).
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
	opts := []engine.Option{engine.Poll(10 * time.Millisecond), logTo(r.log), engine.Lease(lease)}
	e1 := engine.New(z, opts...)
	first := r.worker(e1, defs(parent))
	e2 := engine.New(r.be, opts...)
	r.worker(e2, defs(child))
	h, err := parent.Start(r.ctx, e2, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, z.frozen, "the timeout's cancel")
	e3 := engine.New(r.be, opts...)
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

// renews is a backend that counts the renewals it answered, and refuses one
// whose ctx is over, as a database does.
type renews struct {
	*Backend
	n toldCount
}

func (b *renews) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	cancel, err := b.Backend.Renew(ctx, run, l, d)
	b.n.Add(1)
	return cancel, err
}

// A pass that winds down past its lease after a cancel request (a call that
// ignores its ctx) keeps renewing until it returns: no other worker claims
// the run meanwhile, the call runs once, and the pass's own settle ends the
// run: its body finished anyway, so the run is done.
func TestLeaseKeptAfterCancelRequest(t *testing.T) {
	const lease = 30 * time.Second
	r := newFakeRig(t)
	be := &renews{Backend: r.be}
	opts := []engine.Option{engine.Clock(r.fk), logTo(r.log), engine.Lease(lease), engine.GiveBackDelay(20 * time.Millisecond)}
	r.eng = engine.New(be, opts...)
	other := engine.New(be, opts...)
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
	for i := range 36 { // three leases in small steps, a renewal in each third of a lease
		r.fk.Advance(lease / 12)
		r.eventually("the renewals due by now", func() bool { return be.n.Load() >= int64(i+1)/4 })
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
