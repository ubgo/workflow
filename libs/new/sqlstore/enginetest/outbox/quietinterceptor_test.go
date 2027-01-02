package outboxtest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// quietHost is a host of the app's own around an engine. It starts nothing and says so to
// nobody.
type quietHost struct{ workflow.Host }

func (quietHost) Start(context.Context, workflow.StartRequest) (workflow.RunRef, error) {
	return workflow.RunRef{}, nil
}

// TestAStartThatMadeNoRunLosesNoEntry: a relay deletes an entry once its run is there. A
// start interceptor that returns no run and no error made none, and neither did a host that
// answers that. So the entry stays, and is started when they let it pass.
func TestAStartThatMadeNoRunLosesNoEntry(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		asked := 0
		eng := engine.New(r.st.Backend(), engine.InterceptStart(
			func(context.Context, workflow.StartRequest, func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
				asked++
				return workflow.RunRef{}, nil
			}))
		flush := func(h workflow.Host) int {
			t.Helper()
			relay, err := r.ob.NewRelay(h, []outbox.Route{outbox.Target(ship)}, outbox.WithBackoff(time.Nanosecond, time.Nanosecond))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
			defer cancel()
			n, err := relay.Flush(ctx)
			if err != nil && ctx.Err() == nil {
				t.Fatal(err)
			}
			return n
		}
		r.write(t, true, ship, order{Test: t.Name(), ID: "one"})
		if n := r.pending(t); n != 1 {
			t.Fatalf("setting: %d entries, want 1", n)
		}
		for name, h := range map[string]workflow.Host{"the interceptor": eng, "the host": quietHost{r.eng}} {
			if n, left := flush(h), r.pending(t); n != 0 || left != 1 {
				t.Fatalf("%s: %d entries done, %d left, want the entry left", name, n, left)
			}
		}
		if asked == 0 {
			t.Fatal("setting: the interceptor was never asked")
		}
		if n, left := flush(r.eng), r.pending(t); n != 1 || left != 0 {
			t.Errorf("a host that starts it: %d done, %d left, want the entry done", n, left)
		}
		if p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: ship.Name()}); err != nil || len(p.Runs) != 1 {
			t.Errorf("%d runs, %v, want one", len(p.Runs), err)
		}
	})
}
