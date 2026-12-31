package engine_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

// many saves n calls.
var many = workflow.Define("hist", func(ctx workflow.Ctx, v in) (out, error) {
	for i := range 6 {
		if _, err := workflow.Run(ctx, "step"+strconv.Itoa(i), func(context.Context) (int, error) { return i, nil }); err != nil {
			return out{}, err
		}
	}
	return out{N: 6}, nil
})

// engine.History bounds a generation's history: a run that would grow past
// it stops, under the bound it ends done.
func TestHistoryLimit(t *testing.T) {
	small := newRig(t, engine.History(3, 1<<20))
	small.worker(small.eng, defs(many))
	h, err := many.Start(small.ctx, small.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(small.ctx); err == nil || !strings.Contains(err.Error(), "past its limit") {
		t.Fatalf("over the limit: %v, want the history limit error", err)
	}
	big := newRig(t, engine.History(10, 1<<20))
	big.worker(big.eng, defs(many))
	h, err = many.Start(big.ctx, big.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if o, err := h.Result(big.ctx); err != nil || o.N != 6 {
		t.Fatalf("under the limit: %v %v", o, err)
	}
}

// The records that History counts are the calls and the waits: signals do not make a run
// fail, taken or not.
func TestTheHistoryLimitCountsNoSignals(t *testing.T) {
	r := newRig(t, engine.History(3, 1<<20))
	next := workflow.NewSignal[int]("go")
	fl := workflow.Define("signalled", func(ctx workflow.Ctx, _ in) (out, error) {
		n := 0
		for range 3 {
			v, err := workflow.Wait(ctx, "next", next)
			if err != nil {
				return out{}, err
			}
			n += v
		}
		return out{N: n}, nil
	}, workflow.Accepts(next))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	for range 9 {
		if err := workflow.Send(r.ctx, r.eng, h.Ref(), next, 1); err != nil {
			t.Fatal(err)
		}
	}
	r.worker(r.eng, defs(fl))
	if o, err := h.Result(r.ctx); err != nil || o.N != 3 {
		t.Fatalf("3 waits and 9 signals under a limit of 3: %v, %v", o, err)
	}
}

// replyThenContinue replies to one request in each generation (as
// update.Reply does, a Run record), and continues as new after the first.
var replyThenContinue = workflow.Define("replycan", func(ctx workflow.Ctx, n int) (int, error) {
	if _, err := workflow.Run(ctx, "reply", func(context.Context) (int, error) { return 40 * n, nil }); err != nil {
		return 0, err
	}
	if n == 1 {
		return 0, workflow.Ref[int, int]("replycan").ContinueAsNew(ctx, 2)
	}
	return n, nil
})

// replyIn finds the done reply among a generation's current records, as
// update.Ask reads them.
func replyIn(t *testing.T, v journal.View) (int, bool) {
	t.Helper()
	for _, r := range v.Records {
		if r.Kind == journal.KindRun && r.ID == "reply" && r.Status == journal.StatusDone {
			var n int
			if err := json.Unmarshal(r.Output, &n); err != nil {
				t.Fatal(err)
			}
			return n, true
		}
	}
	return 0, false
}

// A reply saved before ContinueAsNew is read through history.All on the real
// engine: the ended generation comes back as its own View, newest first, and
// the first View is what history.Read returns.
func TestExportAllReplyThenContinue(t *testing.T) {
	r := newRig(t)
	r.worker(r.eng, defs(replyThenContinue))
	h, err := replyThenContinue.Start(r.ctx, r.eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := h.Result(r.ctx); err != nil || n != 2 {
		t.Fatalf("result %v %v, want 2", n, err)
	}
	cur, err := history.Read(r.ctx, r.eng.Backend(), h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	all, err := history.All(r.ctx, r.eng.Backend(), h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 || !reflect.DeepEqual(all[0], cur) {
		t.Fatalf("got %d views (first equals Read: %v), want 2 with Read first", len(all), len(all) > 0 && reflect.DeepEqual(all[0], cur))
	}
	g1 := all[1]
	if g1.Generation != 1 || g1.Status != journal.RunContinued || g1.Run != cur.Run || g1.Instance == cur.Instance || len(g1.Past) != 0 {
		t.Fatalf("ended generation: gen %d status %s run %s instance %q (current %q) past %d", g1.Generation, g1.Status, g1.Run, g1.Instance, cur.Instance, len(g1.Past))
	}
	if n, ok := replyIn(t, g1); !ok || n != 40 {
		t.Fatalf("generation 1's reply: %d %v, want 40", n, ok)
	}
	if n, ok := replyIn(t, all[0]); !ok || n != 80 {
		t.Fatalf("generation 2's reply: %d %v, want 80", n, ok)
	}
	// The input an ended generation ran with is not kept: a replay says so, and
	// does not call the body changed.
	if out := workflowtest.Replay(r.ctx, defs(replyThenContinue), all); len(out) != 1 || !strings.Contains(out[0].Reason, "its input is not kept") {
		t.Fatalf("a replay of every generation says %v, want generation 1 alone, for its input", out)
	}
}

// A run that never continued has one View, the same as history.Read.
func TestExportAllOneGeneration(t *testing.T) {
	r := newRig(t)
	r.worker(r.eng, defs(replyThenContinue))
	h, err := replyThenContinue.Start(r.ctx, r.eng, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	cur, err := history.Read(r.ctx, r.eng.Backend(), h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	all, err := history.All(r.ctx, r.eng.Backend(), h.Ref())
	if err != nil || len(all) != 1 || !reflect.DeepEqual(all[0], cur) {
		t.Fatalf("got %d views, %v; want Read alone", len(all), err)
	}
}
