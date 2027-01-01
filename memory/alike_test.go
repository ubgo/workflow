package memory_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// alikeCase is one case on one store, as an engine and as RunInline see it, in which memory
// answered otherwise than SQL does.
type alikeCase struct {
	t      *testing.T
	be     backend.Backend
	inline journal.InlineStore
	clk    *clock.Fake
}

func TestMemoryAnswersAsSQL(t *testing.T) {
	for name, run := range alikeCases {
		t.Run(name, func(t *testing.T) {
			clk := clock.NewFake(alikeStart)
			be := memory.New(memory.WithClock(clk))
			run(&alikeCase{t: t, be: be, inline: be.Inline(), clk: clk})
		})
	}
}

var alikeStart = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

var alikeCases = map[string]func(*alikeCase){
	"a reset is timed by the store": (*alikeCase).resetTime,
	"an inline child holds its key": (*alikeCase).inlineChildKey,
	"an inline pass has no node":    (*alikeCase).inlineNode,
}

func (c *alikeCase) ok(what string, err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatalf("%s: %v", what, err)
	}
}

func alikeRun(flow, key string) backend.NewRun {
	return backend.NewRun{
		ID: journal.NewRunID(), Flow: flow, Key: key, Instance: journal.NewInstanceID(),
		Input: []byte(`{"n":1}`), InputFP: "sha256:one", Codec: "json", KeyHash: "sha256", Version: 1,
	}
}

func (c *alikeCase) create(nr backend.NewRun) backend.Created {
	c.t.Helper()
	cs, err := c.be.Create(context.Background(), nr)
	c.ok("create", err)
	if len(cs) != 1 {
		c.t.Fatalf("setting: a create of one run answers %d", len(cs))
	}
	return cs[0]
}

// claim takes the one due run of the flow, which must be want.
func (c *alikeCase) claim(flow string, want workflow.RunID) backend.Claimed {
	c.t.Helper()
	got, _, err := c.be.Claim(context.Background(), backend.ClaimRequest{
		Node: "n1", Max: 5, Lease: time.Minute, LiveWithin: time.Hour,
		Flows: map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: 1}}, Since: alikeStart}},
	})
	c.ok("claim", err)
	if len(got) != 1 || got[0].Row.ID != want {
		c.t.Fatalf("setting: the claim took %d runs, want run %s alone", len(got), want)
	}
	return got[0]
}

func (c *alikeCase) settle(cl backend.Claimed, s journal.Settlement) {
	c.t.Helper()
	s.Run = cl.Row.ID
	_, err := c.be.Settle(context.Background(), cl.Lease, s)
	c.ok("settle", err)
}

func (c *alikeCase) get(ref workflow.RunRef) backend.RunRow {
	c.t.Helper()
	r, err := c.be.Get(context.Background(), ref)
	c.ok("get", err)
	return r
}

// doneRun makes a run of the flow and key and ends it.
func (c *alikeCase) doneRun(flow, key string) workflow.RunID {
	c.t.Helper()
	id := c.create(alikeRun(flow, key)).ID
	c.settle(c.claim(flow, id), journal.Settlement{Status: journal.RunDone, Output: []byte("1")})
	c.clk.Advance(time.Second)
	return id
}

// The caller's clock is a day ahead of the store's. The run is due by the store's.
func (c *alikeCase) resetTime() {
	ctx := context.Background()
	id := c.doneRun("late", "")
	lease, err := c.be.AcquireForOperator(ctx, id)
	c.ok("acquire", err)
	_, err = c.be.Reset(ctx, id, lease, journal.ResetRequest{From: journal.FromBody, Now: c.clk.Now().Add(24 * time.Hour)})
	c.ok("reset", err)
	if r := c.get(workflow.RunRef{ID: id}); r.Status != journal.RunQueued || r.DueAt.After(c.clk.Now()) {
		c.t.Errorf("after the reset the run is %s and due at %v; want queued and due by the store's clock, which says %v", r.Status, r.DueAt, c.clk.Now())
	}
}

// A child that RunInline started has a key of the library's, as one of an engine has. It is
// found by it, and a second start of the key makes no second run.
func (c *alikeCase) inlineChildKey() {
	kid := workflow.Define("kid", func(_ workflow.Ctx, n int) (int, error) { return n + 1, nil })
	up := workflow.Define("up", func(ctx workflow.Ctx, n int) (int, error) { return workflow.Call(ctx, "kid", kid, n) })
	got, err := workflow.RunInline(context.Background(), up, 1, workflow.Store(c.inline), workflow.RunIDOf("up-1"), workflow.Clock(c.clk))
	c.ok("run inline", err)
	page, err := c.be.(backend.Querier).Query(context.Background(), backend.RunQuery{Flow: "kid"})
	c.ok("query", err)
	if got != 2 || len(page.Runs) != 1 || page.Runs[0].Key == "" || !page.Runs[0].LibraryKey {
		c.t.Fatalf("setting: the flow gives %d and has the children %+v; want 2 and one child with a key of the library", got, page.Runs)
	}
	child := page.Runs[0]
	if r, err := c.be.Get(context.Background(), workflow.RunRef{Flow: "kid", Key: child.Key}); err != nil || r.ID != child.ID {
		c.t.Errorf("by its key the child is %q, %v; want %s", r.ID, err, child.ID)
	}
	nr := alikeRun("kid", child.Key)
	nr.LibraryKey = true
	if cr := c.create(nr); !cr.Existing || cr.ID != child.ID {
		c.t.Errorf("a second start of the child's key gives %+v, want the child %s", cr, child.ID)
	}
}

// A worker gave a run back, and a pass of this process takes it. No worker holds it.
func (c *alikeCase) inlineNode() {
	nr := alikeRun("mixed", "")
	id := c.create(nr).ID
	cl := c.claim("mixed", id)
	if r := c.get(workflow.RunRef{ID: id}); r.Node != "n1" {
		c.t.Fatalf("setting: the node of a claimed run is %q, want n1", r.Node)
	}
	c.settle(cl, journal.Settlement{Abandon: true})
	b, err := c.inline.Begin(context.Background(), journal.BeginRequest{
		Run: id, Flow: "mixed", Version: 1, Input: nr.Input, InputFP: nr.InputFP, Inline: true, Now: c.clk.Now(),
	})
	c.ok("begin", err)
	if b.Lease == (journal.Lease{}) {
		c.t.Fatal("setting: the inline pass got no lease")
	}
	if r := c.get(workflow.RunRef{ID: id}); r.Status != journal.RunRunning || r.Node != "" {
		c.t.Errorf("under an inline pass the run is %s on node %q, want running on none", r.Status, r.Node)
	}
}
