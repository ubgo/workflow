package engine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// getCount counts the reads of one run.
type getCount struct {
	*memory.Backend
	id   atomic.Value // workflow.RunID
	gets atomic.Int64
}

func (b *getCount) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	if ref.ID != "" && ref.ID == b.id.Load() {
		b.gets.Add(1)
	}
	return b.Backend.Get(ctx, ref)
}

// While other runs start and end, a caller that waits for a long one reads it now
// and then, not at each of their notices; its result still comes by notice.
func TestAWaitDoesNotLookAtEachNotice(t *testing.T) {
	r := newRig(t)
	be := &getCount{Backend: r.be}
	be.id.Store(workflow.RunID("none"))
	eng := engine.New(be, engine.Poll(time.Hour), engine.Log(r.log))
	long := workflow.Define("long", func(ctx workflow.Ctx, _ int) (int, error) { return 7, nil }) // nobody runs it yet
	h, err := long.Start(r.ctx, eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	be.id.Store(h.Ref().ID)
	got := make(chan int, 1)
	go func() {
		n, err := h.Result(r.ctx)
		if err != nil {
			t.Error(err)
		}
		got <- n
	}()
	r.eventually("the caller waits", func() bool { return be.gets.Load() > 0 })
	other := workflow.Define("other", func(ctx workflow.Ctx, _ int) (int, error) { return 0, nil })
	starts := 0
	each := time.NewTicker(200 * time.Microsecond)
	defer each.Stop()
	for began := time.Now(); time.Since(began) < time.Second; starts++ { // each start is a notice
		<-each.C
		if _, err := other.Start(r.ctx, eng, starts); err != nil {
			t.Fatal(err)
		}
	}
	// 1 s: about 25 looks while the gap grows to 50 ms, then 12 more
	if n := be.gets.Load(); n < 5 || n > 100 {
		t.Errorf("%d reads of the run at %d notices in a second, want some 40", n, starts)
	}
	r.worker(eng, []workflow.Definition{long})
	if n := recv(t, got, "the result, by notice"); n != 7 {
		t.Errorf("got %d", n)
	}
}
