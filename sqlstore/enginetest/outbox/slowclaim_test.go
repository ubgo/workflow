package outboxtest

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// readClock is a clock on which time passes only as it is read: a claim reads it at its
// start and once more, so the first entry is looked at two steps after the lease began. It
// stands for a database that needs that long for the statements of a claim.
type readClock struct {
	clock.Real
	mu   sync.Mutex
	at   time.Time
	step time.Duration
}

func (c *readClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(c.step)
	return c.at
}

// TestARelayWithSlowClaimsGetsOn: a claim takes longer than the lease less twice the start
// timeout. The relay starts the first entry of each claim all the same, and one line for
// each Flush says that the lease is too short. It gave the whole batch back each time, for
// ever, with no error and nothing in the log. Entries that fail do not make it go round.
func TestARelayWithSlowClaimsGetsOn(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		var log bytes.Buffer // Flush runs in this goroutine, and writes it there alone
		opts := []outbox.Option{
			outbox.WithClock(&readClock{at: time.Now().Add(time.Minute), step: 600 * time.Millisecond}), // ahead of what the database wrote
			outbox.WithLogger(slog.New(slog.NewTextHandler(&log, nil))),
		}
		if e.Name == "postgres" {
			opts = append(opts, outbox.WithTablePrefix(r.loc))
		}
		ob, err := outbox.New(r.st.DB(), e.Dialect(), opts...)
		if err != nil {
			t.Fatal(err)
		}
		relay := func(host workflow.Host, opts ...outbox.RelayOption) *outbox.Relay {
			t.Helper()
			rl, err := ob.NewRelay(host, []outbox.Route{outbox.Target(ship)}, opts...)
			if err != nil {
				t.Fatal(err)
			}
			return rl
		}
		warned := func() int { return strings.Count(log.String(), "WithLease") }
		// A lease that NewRelay takes: one second more than twice the start timeout.
		short := []outbox.RelayOption{outbox.WithStartTimeout(10 * time.Second), outbox.WithLease(21 * time.Second)}

		r.write(t, true, ship, order{Test: t.Name(), ID: "default"})
		if n, err := relay(r.eng).Flush(r.ctx); err != nil || n != 1 || warned() != 0 {
			t.Fatalf("setting: with the default lease %d were delivered, %v, and %d warnings; want 1 and none", n, err, warned())
		}
		for _, id := range []string{"a", "b", "c"} {
			r.write(t, true, ship, order{Test: t.Name(), ID: id})
		}
		if n, err := relay(r.eng, short...).Flush(r.ctx); err != nil || n != 3 {
			t.Errorf("a relay whose claims are slow delivered %d, %v; want all 3", n, err)
		}
		if got := log.String(); warned() != 1 || !strings.Contains(got, "lease=21s") || !strings.Contains(got, "start_timeout=10s") || !strings.Contains(got, "claim_took=") {
			t.Errorf("want one warning with the lease, the start timeout and the time of the claim; the log: %s", got)
		}

		// Each claim is one failed start here. Flush ends after as many as there are flows.
		for _, id := range []string{"d", "e", "f"} {
			r.write(t, true, ship, order{Test: t.Name(), ID: id})
		}
		log.Reset()
		down := &noted{Host: down{}, before: func(context.Context) {}}
		if n, err := relay(down, append(short, outbox.WithBackoff(time.Hour, time.Hour))...).Flush(r.ctx); err != nil || n != 0 {
			t.Errorf("a host that is down: %d were delivered, %v", n, err)
		}
		if len(down.flows) != 1 || warned() != 1 {
			t.Errorf("one Flush asked a host that is down %d times and warned %d times, want once each", len(down.flows), warned())
		}
	})
}

// down is a host that starts nothing and has no run.
type down struct{ workflow.Host }

func (down) Start(context.Context, workflow.StartRequest) (workflow.RunRef, error) {
	return workflow.RunRef{}, workflow.ErrNotFound
}

func (down) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	return workflow.RunInfo{}, workflow.ErrNotFound
}
