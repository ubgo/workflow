package sdktest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// noticeLog keeps every notice, beside the instrumentation, to compare what
// the engine showed with what was counted.
type noticeLog struct {
	mu  sync.Mutex
	got []workflow.Observed
}

func (l *noticeLog) observe(o workflow.Observed) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.got = append(l.got, o)
}

// passes checks the rules spans rest on: a pass id runs once, ends once
// (Left), and says nothing after; a notice of no pass is no record, no running
// and no end of a pass. It returns each pass's end.
func (l *noticeLog) passes(t *testing.T) map[string]workflow.Observed {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	open, ends := map[string]bool{}, map[string]workflow.Observed{}
	for _, o := range l.got {
		_, over := ends[o.Pass]
		switch {
		case o.Pass == "":
			if o.Status == "" || o.Status == workflow.StatusRunning || o.Left != "" {
				t.Errorf("a pass's notice without its id: %+v", o)
			}
		case o.Status == workflow.StatusRunning:
			if open[o.Pass] || over {
				t.Errorf("pass %s started twice", o.Pass)
			}
			open[o.Pass] = true
		case !open[o.Pass]:
			t.Errorf("pass %s sent a notice while not running: %+v", o.Pass, o)
		case o.Left != "":
			delete(open, o.Pass)
			ends[o.Pass] = o
		}
	}
	if len(open) != 0 {
		t.Errorf("passes never ended: %v", open)
	}
	return ends
}

// Writes that change other runs: a parent woken, stopped and resumed by its
// child, children cancelled with their parent, a child whose failure its
// parent handled, and a continue. Each change is counted once under its own
// run's flow, none of them touches a span, and every pass still has one span,
// ended by its own end.
func TestOneWriteChangesOtherRuns(t *testing.T) {
	type ends map[string]int64 // runs.ended by status
	var edited atomic.Bool     // the child's code after a bad deploy
	nap := func(ctx workflow.Ctx) error { return workflow.Sleep(ctx, "nap", time.Hour) }
	step := func(ctx workflow.Ctx, id string) error {
		_, err := workflow.Run(ctx, id, func(context.Context) (item, error) { return item{}, nil })
		return err
	}
	call := func(child workflow.Flow[item, item]) workflow.Flow[item, item] {
		return workflow.Define("o-parent", func(ctx workflow.Ctx, in item) (item, error) { return workflow.Call(ctx, "c", child, in) })
	}
	napping := workflow.Define("o-child", func(ctx workflow.Ctx, in item) (item, error) { return in, nap(ctx) })
	changing := workflow.Define("o-child", func(ctx workflow.Ctx, in item) (item, error) {
		id := "a"
		if edited.Load() {
			id = "b"
		}
		if err := step(ctx, id); err != nil {
			return in, err
		}
		return in, nap(ctx)
	})
	failing := workflow.Define("o-child", func(ctx workflow.Ctx, in item) (item, error) { return in, errors.New("no") })
	var again workflow.Flow[item, item]
	again = workflow.Define("o-parent", func(ctx workflow.Ctx, in item) (item, error) {
		if in.N == 2 {
			return in, nil
		}
		return in, again.ContinueAsNew(ctx, item{2})
	})
	for name, c := range map[string]struct {
		parent, child workflow.Flow[item, item]
		do            func(w *world)
		p, c          ends
		queued        int64 // times the parent was shown queued; 0: not checked
	}{
		"a child's end wakes its parent": {call(napping), napping, func(w *world) {
			w.fk.Advance(time.Hour)
			w.until("o-parent", workflow.StatusDone)
		}, ends{"done": 1}, ends{"done": 1}, 1},
		"a cancelled parent cancels its child": {call(napping), napping, func(w *world) {
			w.must(w.eng.Cancel(w.ctx, w.run("o-parent")))
		}, ends{"cancelled": 1}, ends{"cancelled": 1}, 0},
		"a cancelled child wakes its parent": {call(napping), napping, func(w *world) {
			w.must(w.eng.Cancel(w.ctx, w.run("o-child")))
			w.until("o-parent", workflow.StatusFailed)
		}, ends{"failed": 1}, ends{"cancelled": 1}, 1},
		"a changed child stops its parent, and both are resumed": {call(changing), changing, func(w *world) {
			edited.Store(true)
			w.fk.Advance(time.Hour)
			w.until("o-parent", workflow.StatusChanged)
			edited.Store(false)
			w.must(w.eng.Resume(w.ctx, w.run("o-child")))
			w.until("o-parent", workflow.StatusDone)
		}, ends{"changed": 1, "done": 1}, ends{"changed": 1, "done": 1}, 0},
		"a parent that handled a failure cancels the failed child": {
			workflow.Define("o-parent", func(ctx workflow.Ctx, in item) (item, error) {
				if _, err := workflow.Call(ctx, "c", failing, in); err == nil {
					return in, errors.New("the child did not fail")
				}
				return in, nil
			}), failing, func(w *world) { w.until("o-parent", workflow.StatusDone) },
			ends{"done": 1}, ends{"failed": 1, "cancelled": 1}, 0}, // the child may fail before its parent parks
		"a continue": {again, napping, func(w *world) { w.until("o-parent", workflow.StatusDone) }, ends{"done": 1}, ends{}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, c.parent, c.child)
			if _, err := c.parent.Start(w.ctx, w.eng, item{1}); err != nil {
				t.Fatal(err)
			}
			if name != "a continue" && len(c.c) > 0 && c.c["failed"] == 0 {
				w.until("o-child", workflow.StatusWaiting)
				w.until("o-parent", workflow.StatusWaiting)
			}
			c.do(w)
			w.must(w.eng.Idle(w.ctx))
			for flow, want := range map[string]ends{"o-parent": c.p, "o-child": c.c} {
				for _, s := range []string{"done", "failed", "changed", "cancelled"} {
					if n := w.r.endsOf(flow, s); n != want[s] {
						t.Errorf("%s ends counted %s: %d, want %d", flow, s, n, want[s])
					}
				}
			}
			if c.queued > 0 {
				if n := w.r.statusOf("o-parent", "queued"); n != c.queued {
					t.Errorf("the parent was counted queued %d times, want %d", n, c.queued)
				}
			}
			w.spans()
		})
	}
}

// world is an engine on a fake clock with one worker, watched by an
// instrumentation and a noticeLog.
type world struct {
	t   *testing.T
	ctx context.Context
	r   *rig
	fk  *clock.Fake
	eng *engine.Engine
	log *noticeLog
}

func newWorld(t *testing.T, defs ...workflow.Definition) *world {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	fk := clock.NewFake(t0)
	w := &world{t: t, ctx: ctx, fk: fk, r: newRig(t, wfotel.WithClock(fk)), log: &noticeLog{}}
	w.eng = engine.New(memory.New(memory.WithClock(fk)), engine.Clock(fk), engine.Poll(5*time.Millisecond), engine.Lease(10*time.Hour),
		engine.Observe(w.r.inst.Observer()), engine.Observe(w.log.observe), engine.Hook(w.r.inst.Hooks()))
	startWorker(t, ctx, w.eng, 4, defs...)
	return w
}

func (w *world) must(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

// run is the one run of a flow.
func (w *world) run(flow string) workflow.RunRef {
	w.t.Helper()
	q, err := w.eng.Query(w.ctx, backend.RunQuery{Flow: flow})
	if err != nil || len(q.Runs) != 1 {
		w.t.Fatalf("runs of %s: %v, %v", flow, q.Runs, err)
	}
	return workflow.RunRef{Flow: flow, ID: q.Runs[0].ID}
}

// until runs all that is due, and moves the clock on in small steps while the
// one run of a flow has not reached a status.
func (w *world) until(flow string, s workflow.RunStatus) {
	w.t.Helper()
	for {
		w.must(w.eng.Idle(w.ctx))
		q, err := w.eng.Query(w.ctx, backend.RunQuery{Flow: flow})
		w.must(err)
		if len(q.Runs) == 1 && q.Runs[0].Status == s {
			return
		}
		w.fk.Advance(5 * time.Millisecond)
	}
}

// spans checks the run spans against the passes the engine showed: one span
// per pass, none lost, each with its own pass's end, and no event but
// continued.
func (w *world) spans() {
	w.t.Helper()
	w.must(w.r.inst.Shutdown(w.ctx)) // a span left open would end here, marked lost
	type end struct{ run, status, left string }
	want := map[end]int{}
	continued := 0
	for _, o := range w.log.passes(w.t) {
		want[end{string(o.Run), string(o.Status), string(o.Left)}]++
	}
	for _, o := range w.log.got {
		if o.Status == journal.RunContinued {
			continued++
		}
	}
	var spans []sdktrace.ReadOnlySpan
	spans = append(append(spans, w.r.named("workflow.flow o-parent")...), w.r.named("workflow.flow o-child")...)
	for _, s := range spans {
		if _, has := attr(s, wfotel.AttrRunLost); has {
			w.t.Errorf("a pass whose end was shown is lost: %v", s.Attributes())
			continue
		}
		status, _ := attr(s, wfotel.AttrRunStatus)
		want[end{str(w.t, s, wfotel.AttrRun), status.AsString(), str(w.t, s, wfotel.AttrRunLeft)}]--
		for _, e := range s.Events() {
			if e.Name != wfotel.EventRunStatus {
				continue
			}
			if len(e.Attributes) != 1 || e.Attributes[0].Value.AsString() != "continued" {
				w.t.Errorf("a notice of no pass is on a span: %v", e)
			}
			continued--
		}
	}
	for e, n := range want {
		if n != 0 {
			w.t.Errorf("pass end %+v: %d more notices than spans", e, n)
		}
	}
	if continued != 0 {
		w.t.Errorf("%d more continued notices than events", continued)
	}
}
