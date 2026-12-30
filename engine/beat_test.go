package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// beats is a memory backend that counts heartbeats and may refuse them.
type beats struct {
	*memory.Backend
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
	eng := engine.New(be, engine.Clock(r.fk), engine.Poll(time.Second), engine.Log(r.log), engine.Node("n"))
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
	if n.Node != "n" || len(n.Flows["beat"]) != 1 || n.Flows["beat"][0] != 2 || len(n.Bodies["beat"]) != 1 {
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
	eng := engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log))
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
	w := engine.New(mute{be}, engine.Poll(10*time.Millisecond), engine.Log(r.log)).Worker()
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
