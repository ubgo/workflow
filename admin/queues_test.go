package admin_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
)

// Queues reads at most WithQueueScan runs, and says when it stopped there.
func TestQueueScan(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	for i := range 5 {
		if _, err := orderV1.Start(wd.ctx, eng, order{ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	wd.idle()
	for limit, want := range map[int]admin.QueueStats{3: {Scanned: 3, Truncated: true}, 0: {Scanned: 5}} {
		st, err := admin.New(eng, admin.WithQueueScan(limit)).Queues(wd.ctx)
		if err != nil || st.Scanned != want.Scanned || st.Truncated != want.Truncated || len(st.Queues) != 1 || st.Queues[0].Waiting != want.Scanned {
			t.Errorf("WithQueueScan(%d): %+v, %v; want %d runs read, stopped %v", limit, st, err, want.Scanned, want.Truncated)
		}
	}
}

// A run that is to start later is not work that waits for a worker: a queue
// counts it as delayed, and its oldest due run is one that is due.
func TestQueuesTellDueFromDelayed(t *testing.T) {
	wd := newWorld(t)
	eng := engine.New(wd.be, engine.Clock(wd.clock))
	if _, err := orderV1.Start(wd.ctx, eng, order{ID: "later"}, workflow.At(wd.clock.Now().Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	h := newHandler(t, admin.New(eng), (&allowAll{}).auth())
	read := func() (q struct {
		Queued, Delayed int
		OldestDue       time.Time
	}) {
		t.Helper()
		body := do(t, h, "GET", "/queues", "").Body
		var st struct{ Queues []json.RawMessage }
		if json.Unmarshal(body.Bytes(), &st) != nil || len(st.Queues) != 1 || json.Unmarshal(st.Queues[0], &q) != nil {
			t.Fatalf("queues: %s", body)
		}
		return q
	}
	if q := read(); q.Queued != 0 || q.Delayed != 1 || !q.OldestDue.IsZero() {
		t.Errorf("one run for later: %+v", q)
	}
	due := wd.clock.Now()
	if _, err := orderV1.Start(wd.ctx, eng, order{ID: "now"}); err != nil {
		t.Fatal(err)
	}
	if q := read(); q.Queued != 1 || q.Delayed != 1 || !q.OldestDue.Equal(due) {
		t.Errorf("and one that is due: %+v", q)
	}
	wd.clock.Advance(time.Hour)
	if q := read(); q.Queued != 2 || q.Delayed != 0 || !q.OldestDue.Equal(due) {
		t.Errorf("an hour later: %+v", q)
	}
}
