package engine_test

import (
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

const (
	mayBlock = "a run waits for a limit whose holder waits for a child"
	forever  = "a run waits for ever: its own parent holds the limit"
)

// warned advances one housekeeping round and counts the two warnings so far.
func warned(r *rig) (may, ever int) {
	r.advance(5 * time.Minute)
	return strings.Count(r.log.String(), mayBlock), strings.Count(r.log.String(), forever)
}

// A parent holds the account and waits for its child, the child waits for the
// talk, and the talk's holder for the account (design 6.8). The engine cannot
// open that, but it says so, once.
func TestAParentThatHoldsALimitIsNamed(t *testing.T) {
	r := newFakeRig(t)
	sig := workflow.NewSignal[string]("go")
	account, talk := func(in) string { return "account" }, func(in) string { return "talk" }
	child := workflow.Define("lw-child", func(workflow.Ctx, in) (out, error) { return out{}, nil }).LimitBy(1, talk)
	parent := workflow.Define("lw-parent", func(c workflow.Ctx, v in) (out, error) { return workflow.Call(c, "child", child, v) }).LimitBy(1, account)
	answer := workflow.Define("lw-answer", func(c workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(c, "w", sig)
		return out{}, err
	}, workflow.Accepts(sig)).LimitBy(1, talk).LimitBy(1, account, workflow.ReleaseWhileWaiting())
	r.worker(r.eng, defs(child, parent, answer))
	q := startAll(r, answer, "q")[0]
	r.idle(r.eng)
	p := startAll(r, parent, "p")[0]
	r.idle(r.eng)
	if err := workflow.Send(r.ctx, r.eng, q.Ref(), sig, "x"); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	w, err := r.eng.LimitWait(r.ctx, q.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if w.Key != "account" || w.Held != 1 || w.Max != backend.Max(1) || len(w.Holders) != 1 || w.Holders[0].Ref.ID != p.Ref().ID ||
		w.Holders[0].Status != journal.RunWaiting || w.Holders[0].Child == "" || w.Holders[0].Ancestor || w.Forever() {
		t.Errorf("LimitWait = %+v, want the account, held by the parent, which waits for its child", w)
	}
	if info, err := r.eng.Info(r.ctx, q.Ref()); err != nil || info.WaitingFor != "a slot of limit account" {
		t.Errorf("WaitingFor = %q, %v", info.WaitingFor, err)
	}
	if none, err := r.eng.LimitWait(r.ctx, p.Ref()); err != nil || none.Key != "" {
		t.Errorf("LimitWait of a run that waits for no limit: %+v, %v", none, err)
	}
	for range 2 {
		if may, ever := warned(r); may != 1 || ever != 0 {
			t.Fatalf("warnings: %d may, %d for ever, want 1 and 0\n%s", may, ever, r.log.String())
		}
	}
}

// A child that needs the limit its own parent holds waits for ever, also as one
// of a group and two levels down. A call with a time limit ends by itself.
func TestAWaitForOnesOwnParentIsForEver(t *testing.T) {
	key := func(in) string { return "tenant" }
	leaf := workflow.Define("lw-leaf", func(workflow.Ctx, in) (out, error) { return out{}, nil }).LimitBy(1, key)
	call := func(opts ...workflow.ChildOption) func(workflow.Ctx, in) (out, error) {
		return func(c workflow.Ctx, v in) (out, error) { return workflow.Call(c, "leaf", leaf, v, opts...) }
	}
	middle := workflow.Define("lw-middle", call())
	for name, c := range map[string]struct {
		top  func(workflow.Ctx, in) (out, error)
		ever bool
	}{
		"its child":       {call(), true},
		"two levels down": {func(c workflow.Ctx, v in) (out, error) { return workflow.Call(c, "middle", middle, v) }, true},
		"one of a group": {func(c workflow.Ctx, v in) (out, error) {
			g, err := workflow.Spawn(c, "all", leaf, []in{v})
			if err != nil {
				return out{}, err
			}
			_, err = workflow.Wait(c, "done", g.Done())
			return out{}, err
		}, true},
		"a call with a time limit": {call(workflow.Timeout(time.Hour)), false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t)
			top := workflow.Define("lw-top", c.top).LimitBy(1, key)
			r.worker(r.eng, defs(leaf, middle, top))
			p := startAll(r, top, "p")[0]
			r.idle(r.eng)
			page, err := r.be.Query(r.ctx, backend.RunQuery{Flow: "lw-leaf"})
			if err != nil || len(page.Runs) != 1 {
				t.Fatalf("the leaf's runs: %v, %v", page.Runs, err)
			}
			w, err := r.eng.LimitWait(r.ctx, workflow.RunRef{ID: page.Runs[0].ID})
			if err != nil || len(w.Holders) != 1 || w.Holders[0].Ref.ID != p.Ref().ID || w.Holders[0].Child == "" {
				t.Fatalf("LimitWait = %+v, %v, want the parent as holder", w, err)
			}
			if w.Holders[0].Ancestor != c.ever || w.Forever() != c.ever {
				t.Errorf("ancestor %v, for ever %v, want %v", w.Holders[0].Ancestor, w.Forever(), c.ever)
			}
			may, ever := warned(r)
			if want := map[bool][2]int{true: {0, 1}, false: {1, 0}}[c.ever]; may != want[0] || ever != want[1] {
				t.Errorf("warnings: %d may, %d for ever, want %v\n%s", may, ever, want, r.log.String())
			}
		})
	}
}

// Forever is said only when every slot is known to be held by such a parent.
func TestForeverNeedsEveryHolder(t *testing.T) {
	up, other := engine.LimitHolder{Child: "c", Ancestor: true}, engine.LimitHolder{Child: "c"}
	for name, c := range map[string]struct {
		w    engine.LimitWait
		want bool
	}{
		"the parent":              {engine.LimitWait{Max: backend.Max(1), Held: 1, Holders: []engine.LimitHolder{up}}, true},
		"no holder":               {engine.LimitWait{Max: backend.Max(0)}, false},
		"a run beside the parent": {engine.LimitWait{Max: backend.Max(2), Held: 2, Holders: []engine.LimitHolder{up, other}}, false},
		"more holders than named": {engine.LimitWait{Max: backend.Max(2), Held: 2, Holders: []engine.LimitHolder{up}}, false},
		"a slot is held outside":  {engine.LimitWait{Max: backend.Max(2), Held: 1, Holders: []engine.LimitHolder{up}}, false},
		"no limit any more":       {engine.LimitWait{Max: backend.NoLimit, Held: 1, Holders: []engine.LimitHolder{up}}, false},
	} {
		if got := c.w.Forever(); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}
