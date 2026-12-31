package enginetest_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// bigValue is larger than what a line that stalls lets through in one go.
func bigValue() []byte { return []byte(`"` + strings.Repeat("x", 4<<20) + `"`) }

// bigWrites are the writes that carry a value of the user's: the input of a run, the
// result of a call and the result of a run.
var bigWrites = []struct {
	name string
	do   func(ctx context.Context, be backend.Backend, c backend.Claimed) error
}{
	{"start", func(ctx context.Context, be backend.Backend, _ backend.Claimed) error {
		nr := planRun()
		nr.Input = bigValue()
		_, err := be.Create(ctx, nr)
		return err
	}},
	{"result of a call", func(ctx context.Context, be backend.Backend, c backend.Claimed) error {
		return be.Put(ctx, c.Row.ID, c.Lease, journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindDo,
			Status: journal.StatusDone, Attempt: 1, Output: bigValue()})
	}},
	{"result of a run", func(ctx context.Context, be backend.Backend, c backend.Claimed) error {
		_, err := be.Settle(ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunDone, Output: bigValue(), Codec: "json"})
		return err
	}},
}

// claimedThrough is a store behind a proxy, with one run claimed for two minutes.
func claimedThrough(t *testing.T, ctx context.Context) (*proxy, backend.Backend, backend.Claimed) {
	t.Helper()
	p, e := newProxy(t, os.Getenv(enginetest.EnvPostgres))
	be := e.Open(t, e.Loc(t)).Backend()
	if _, err := be.Create(ctx, planRun()); err != nil {
		t.Fatal(err)
	}
	cs, _, err := be.Claim(ctx, frozenClaim("a", 1, 2*time.Minute))
	if err != nil || len(cs) != 1 {
		t.Fatal(len(cs), err)
	}
	return p, be, cs[0]
}

// Postgres counts the time in which a statement arrives as silence. A big value that
// takes longer than a small write may be silent gets in all the same, within the time
// its write has. It was cut after 10 seconds, sent again from its start, and cut again.
func TestABigWriteOnASlowLineIsSaved(t *testing.T) {
	watch := enginetest.PostgresOnly(t)
	db := watch.Open(t, watch.Loc(t)).DB()
	for _, w := range bigWrites {
		t.Run(w.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			p, be, c := claimedThrough(t, ctx)
			stopped, goOn := p.stopAfter(2 << 20)
			defer goOn()
			done := make(chan error, 1)
			go func() { done <- w.do(ctx, be, c) }()
			select {
			case <-stopped:
			case err := <-done:
				t.Fatalf("the line never stalled: %v", err)
			}
			until(t, ctx, "Postgres to call the session silent for 11 seconds", func() bool {
				select {
				case err := <-done:
					t.Fatalf("the write ended while its statement was on its way: %v", err)
				default:
				}
				var n int
				if err := db.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 "+
					"AND state = 'idle in transaction' AND clock_timestamp() - state_change > interval '11 s'", p.session()).Scan(&n); err != nil {
					t.Fatal(err)
				}
				return n > 0
			})
			goOn()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A big write that does not get through in the time it has says how big it was, and
// that it was too big for its time. In an outage it does not say the second: the size is
// not the reason then, and the engine must not give the run up for it. Nor does a start,
// which may have waited for another start of its key.
func TestABigWriteThatIsTooSlowNamesItsSize(t *testing.T) {
	enginetest.PostgresOnly(t)
	for _, outage := range []bool{false, true} {
		for _, w := range bigWrites {
			t.Run(fmt.Sprintf("%s, outage %v", w.name, outage), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				p, be, c := claimedThrough(t, ctx)
				stopped, goOn := p.stopAfter(2 << 20)
				defer goOn()
				short, stop := context.WithTimeout(ctx, 3*time.Second)
				defer stop()
				done := make(chan error, 1)
				go func() { done <- w.do(short, be, c) }()
				arrives(t, ctx, stopped, "the line to stall")
				if outage {
					p.set(linkSilent)
					defer p.set(linkUp) // the tables are dropped through it
				}
				err := <-done
				if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "MiB failed after") {
					t.Errorf("got %v, want the end of its time with the size of the write", err)
				}
				if want := !outage && w.name != "start"; errors.Is(err, journal.ErrTooSlow) != want {
					t.Errorf("got %v, want ErrTooSlow in it: %v", err, want)
				}
			})
		}
	}
}

// A big write that used up its time behind a lock is not too big: sent again once the
// lock is gone, it gets in. The start waits inside its own statement, the result before
// it, for the row of its run.
func TestABigWriteBehindALockIsNotTooBig(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	for _, w := range bigWrites {
		t.Run(w.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			loc := e.Loc(t)
			s := e.Open(t, loc)
			be := s.Backend()
			if _, err := be.Create(ctx, planRun()); err != nil {
				t.Fatal(err)
			}
			cs, _, err := be.Claim(ctx, frozenClaim("a", 1, time.Minute))
			if err != nil || len(cs) != 1 {
				t.Fatal(len(cs), err)
			}
			_, goOn := stopWrites(t, ctx, s.DB(), loc, "BEFORE INSERT", "WHEN (NEW.flow = 'plan')")
			release := holdRow(t, s.DB(), loc+"runs", cs[0].Row.ID)
			defer release()
			short, stop := context.WithTimeout(ctx, 3*time.Second)
			defer stop()
			if err := w.do(short, be, cs[0]); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, journal.ErrTooSlow) {
				t.Errorf("behind a lock: %v, want the end of its time and no ErrTooSlow", err)
			}
			release()
			goOn()
			if err := w.do(ctx, be, cs[0]); err != nil {
				t.Errorf("without the lock: %v", err)
			}
		})
	}
}
