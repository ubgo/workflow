package admin_test

import (
	"fmt"
	"testing"

	"github.com/ubgo/workflow/admin"
)

// Queues reads at most QueueScan runs, and says when it stopped there.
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
		st, err := admin.New(eng, admin.QueueScan(limit)).Queues(wd.ctx)
		if err != nil || st.Scanned != want.Scanned || st.Truncated != want.Truncated || len(st.Queues) != 1 || st.Queues[0].Waiting != want.Scanned {
			t.Errorf("QueueScan(%d): %+v, %v; want %d runs read, stopped %v", limit, st, err, want.Scanned, want.Truncated)
		}
	}
}
