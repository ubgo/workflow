package outboxtest

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestWriteOptions: a relayed start has the due time and the queue the
// entry was written with, and the entry the id its generator made, which is
// the run's key when Write had none. A refused start is told to the logger.
func TestWriteOptions(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		var log bytes.Buffer
		n := 0
		opts := []outbox.Option{outbox.WithLogger(slog.New(slog.NewTextHandler(&log, nil))),
			outbox.WithIDGenerator(func() (string, error) { n++; return fmt.Sprintf("mine-%d", n), nil })}
		if e.Name == "postgres" {
			opts = append(opts, outbox.WithTablePrefix(r.loc))
		}
		ob, err := outbox.New(r.st.DB(), e.Dialect(), opts...)
		if err != nil {
			t.Fatal(err)
		}
		r.ob = ob
		in := order{Test: t.Name(), ID: "o"}
		due := time.Now().Add(time.Hour).Truncate(time.Millisecond)
		if id := r.write(t, true, ship, in, outbox.At(due), outbox.Queue("slow"), outbox.Priority(3)); id != "mine-1" {
			t.Fatalf("the entry is %q, want the generator's mine-1", id)
		}
		relay, err := ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, outbox.WithStartTimeout(5*time.Second), outbox.WithLease(20*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		// A lease that may end while a start still runs lets two relays start one entry.
		if _, err := ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, outbox.WithLease(2*time.Second), outbox.WithStartTimeout(time.Second)); !errors.Is(err, outbox.ErrInvalid) {
			t.Fatalf("a lease no longer than the start's timeout: %v, want ErrInvalid", err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
			t.Fatalf("flush: %d, %v; want 1", n, err)
		}
		row, err := r.eng.Get(r.ctx, ship.Key("mine-1"))
		if err != nil {
			t.Fatal(err)
		}
		if row.Status != workflow.StatusQueued || row.Queue != "slow" || row.Priority != 3 || !row.DueAt.Equal(due) {
			t.Fatalf("the run is %s on queue %q with priority %d, due %v; want queued, slow, 3, %v", row.Status, row.Queue, row.Priority, row.DueAt, due)
		}
		r.write(t, true, ship, order{Test: t.Name(), ID: "another"}, outbox.Key("mine-1")) // the key of a run with another input
		if _, err := relay.Flush(r.ctx); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(log.String(), "mine-2") {
			t.Fatalf("the refused start of mine-2 is not in the log: %s", log.String())
		}
	})
}

// TestInstallScript: the script a team runs through its own pipeline makes
// the table Migrate expects, and Migrate after it only records it.
func TestInstallScript(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		loc := e.Loc(t)
		st := e.Open(t, loc)
		var opts []outbox.Option
		if e.Name == "postgres" {
			opts = append(opts, outbox.WithTablePrefix(loc))
		}
		script, err := outbox.InstallScript(e.Dialect(), opts...)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range script.SQL() {
			if _, err := st.DB().ExecContext(t.Context(), q); err != nil {
				t.Fatalf("%v\n%s", err, q)
			}
		}
		ob, err := outbox.New(st.DB(), e.Dialect(), opts...)
		if err != nil {
			t.Fatal(err)
		}
		r := &rig{e: e, loc: loc, st: st, ob: ob, ctx: t.Context()}
		r.write(t, true, ship, order{Test: t.Name(), ID: "o"}) // into the script's table: Migrate makes none after this
		if err := ob.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if n := r.pending(t); n != 1 {
			t.Fatalf("%d entries wait, want 1", n)
		}
	})
}

// TestOptionsRefuseWhatTheyCannotUse: no option drops a bad value in silence.
func TestOptionsRefuseWhatTheyCannotUse(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		for name, opt := range map[string]outbox.Option{
			"a nil clock": outbox.WithClock(nil), "a nil generator": outbox.WithIDGenerator(nil),
		} {
			if _, err := outbox.New(r.st.DB(), e.Dialect(), opt); !errors.Is(err, outbox.ErrInvalid) {
				t.Errorf("New with %s: %v, want ErrInvalid", name, err)
			}
		}
		for name, opt := range map[string]outbox.RelayOption{
			"no poll interval":        outbox.WithPollInterval(0),
			"an empty batch":          outbox.WithBatchSize(0),
			"no lease":                outbox.WithLease(0),
			"a start timeout below 0": outbox.WithStartTimeout(-time.Second),
			"a backoff below 0":       outbox.WithBackoff(-time.Second, time.Second),
			"a max below the initial": outbox.WithBackoff(time.Minute, time.Second),
			"attempts below 0":        outbox.WithMaxAttempts(-1),
			"a nil DeadFunc":          outbox.WithOnDead(nil),
			"a nil DropFunc":          outbox.WithOnDropped(nil),
		} {
			if _, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, opt); !errors.Is(err, outbox.ErrInvalid) {
				t.Errorf("NewRelay with %s: %v, want ErrInvalid", name, err)
			}
		}
	})
}
