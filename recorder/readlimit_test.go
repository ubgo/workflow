package recorder_test

import (
	"context"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
)

// endless notes the reads whose ctx has no end.
type endless struct {
	asked   map[string]bool
	without map[string]bool
}

func (e endless) note(ctx context.Context, what string) {
	e.asked[what] = true
	if _, ok := ctx.Deadline(); !ok {
		e.without[what] = true
	}
}

type notedSource struct {
	recorder.Source
	e endless
}

func (s notedSource) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	s.e.note(ctx, "Query")
	return s.Source.Query(ctx, q)
}

func (s notedSource) View(ctx context.Context, id workflow.RunID) (journal.View, error) {
	s.e.note(ctx, "View")
	return s.Source.View(ctx, id)
}

type notedStore struct {
	recorder.Store
	e endless
}

func (s notedStore) Heads(ctx context.Context, ids []workflow.RunID) (map[workflow.RunID]recorder.Head, error) {
	s.e.note(ctx, "Heads")
	return s.Store.Heads(ctx, ids)
}

// TestEveryReadOfAPassHasAnEnd: the ctx of Run ends only when the app stops, so a read
// without a limit of its own on a connection that went silent would stop the copies.
func TestEveryReadOfAPassHasAnEnd(t *testing.T) {
	r := newRig(t, rigOpts{}, greet)
	if _, err := greet.Start(r.ctx, r.eng, order{ID: "o1"}); err != nil {
		t.Fatal(err)
	}
	r.settle()
	src, err := recorder.FromEngine(r.eng)
	if err != nil {
		t.Fatal(err)
	}
	e := endless{map[string]bool{}, map[string]bool{}}
	rec, err := recorder.New(notedStore{recorder.NewMemoryStore(), e}, recorder.WithClock(r.c))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := rec.Reconciler(notedSource{src, e})
	if err != nil {
		t.Fatal(err)
	}
	if rep, err := rc.Once(context.WithoutCancel(r.ctx)); err != nil || rep.Copied != 1 {
		t.Fatalf("setting: the pass: %+v, %v; want one run copied", rep, err)
	}
	for _, what := range []string{"Query", "View", "Heads"} {
		if !e.asked[what] || e.without[what] {
			t.Errorf("%s: asked %v, without an end %v; want each read with one", what, e.asked[what], e.without[what])
		}
	}
}
