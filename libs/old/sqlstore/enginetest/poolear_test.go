package enginetest_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/pgnotify"
)

// poolEar is pgnotify on the store's own pool. It counts the Listens that began to hear.
type poolEar struct {
	*pgnotify.Notifier
	heard atomic.Int64
	up    chan struct{} // closed when the first one hears
}

func (p *poolEar) Listen(ctx context.Context, channel string, wake func()) error {
	first := true
	return p.Notifier.Listen(ctx, channel, func() {
		if first && p.heard.Add(1) == 1 {
			close(p.up)
		}
		first = false
		wake()
	})
}

// TestAListenerLeavesConnectionsForWork (Postgres): with the listener on the store's own
// small pool the workers still do their runs. They share one listener. Where it would
// take the only connection there is none, and the log says so and what to change.
func TestAListenerLeavesConnectionsForWork(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	e := enginetest.Postgres(dsn)
	for name, c := range map[string]struct {
		pool   int
		queues []string
		heard  int64
	}{
		"as many workers as connections": {4, []string{"", "photos", "mails", "reports"}, 1},
		"one worker and two connections": {2, []string{""}, 1},
		"one worker and one connection":  {1, []string{""}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			ear := &poolEar{up: make(chan struct{})}
			s := e.Open(t, e.Loc(t), sqlstore.WithListener(ear))
			ear.Notifier = pgnotify.New(s.DB())
			s.DB().SetMaxOpenConns(c.pool)
			var log bytes.Buffer // the handler locks it; read when the workers have stopped
			eng := engine.New(s.Backend(), engine.Logger(slog.New(slog.NewTextHandler(&log, nil))))
			fl := workflow.Define("pool-ear", func(ctx workflow.Ctx, n int) (int, error) {
				return workflow.Run(ctx, "add", func(context.Context) (int, error) { return n + 1, nil })
			})
			var stops []func()
			for _, q := range c.queues {
				w := eng.Worker(engine.Queues(q))
				if err := w.Register(fl); err != nil {
					t.Fatal(err)
				}
				stops = append(stops, runWorker(t, ctx, w))
			}
			if c.heard > 0 {
				arrives(t, ctx, ear.up, "the listener")
			}
			var hs []workflow.Handle[int]
			for _, q := range c.queues {
				for n := range 5 {
					h, err := fl.Start(ctx, eng, n, workflow.Queue(q))
					if err != nil {
						t.Fatal(err)
					}
					hs = append(hs, h)
				}
			}
			for i, h := range hs {
				if got, err := h.Result(ctx); err != nil || got != i%5+1 {
					t.Fatalf("run %d: %d, %v", i, got, err)
				}
			}
			for _, stop := range stops {
				stop()
			}
			if n := ear.heard.Load(); n != c.heard {
				t.Errorf("%d listeners for %d workers, want %d", n, len(c.queues), c.heard)
			}
			if said := strings.Contains(log.String(), "the pool has 1 connections (SetMaxOpenConns)"); said != (c.heard == 0) {
				t.Errorf("the log names the pool: %v; log:\n%s", said, log.String())
			}
		})
	}
}
