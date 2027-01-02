package outbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"testing"
	"time"
	"unsafe"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
)

// A relay stood still between its claim and its first start, for longer than its lease. When another relay has
// the entry by then, or was through with it, it starts nothing: the run of that one may be pruned already, and a
// second would begin. Else it renews the lease and starts. A suspend shows on the wall clock alone.
func TestARelayThatStoodStillAsksForItsEntryAgain(t *testing.T) {
	over := time.Now().Add(-time.Hour)
	asleep := time.Now().Add(time.Hour)               // by the running clock the lease goes on
	*(*uint64)(unsafe.Pointer(&asleep)) -= 7200 << 30 // the seconds of the wall field (package time)
	if !asleep.After(time.Now()) || asleep.Round(0).After(time.Now().Round(0)) {
		t.Fatal("setting: want a time to come by the running clock that is over by the wall clock")
	}
	for name, end := range map[string]time.Time{"stopped": over, "suspended": asleep} {
		for _, gone := range []bool{true, false} {
			d := &ctxDriver{gone: gone}
			db := sql.OpenDB(d)
			defer db.Close()
			o, err := New(db, sqlb.PostgresDialect{}, WithLogger(nil))
			if err != nil {
				t.Fatal(err)
			}
			starts, before := 0, 0
			start := func(context.Context, workflow.Host, []byte, []workflow.StartOption) (workflow.RunRef, error) {
				starts++
				before = len(d.others)
				return workflow.RunRef{Flow: "f", ID: "r"}, nil
			}
			r := &Relay{o: o, timeout: time.Second, lease: time.Minute, routes: map[string]Route{"f": {start: start}}}
			n, _, err := r.deliver(t.Context(), []*entry{{id: "a", flow: "f", labels: "{}"}}, "token", end)
			if err != nil {
				t.Fatal(err)
			}
			if gone && (starts != 0 || n != 0) {
				t.Errorf("%s, the entry gone: %d starts, %d done; want none", name, starts, n)
			}
			if !gone && (starts != 1 || n != 1 || before != 1) {
				t.Errorf("%s: %d starts after %d writes, %d done; want one start after the lease was renewed", name, starts, before, n)
			}
		}
	}
}

// noLog is a log handler that panics at each line.
type noLog struct{ slog.Handler }

func (noLog) Enabled(context.Context, slog.Level) bool  { return true }
func (noLog) Handle(context.Context, slog.Record) error { panic("no disk") }

// The start of an entry fails, and so does the log handler that hears of it. The relay goes on with the next.
func TestABrokenLogHandlerStopsNoRelay(t *testing.T) {
	db := sql.OpenDB(&ctxDriver{})
	defer db.Close()
	o, err := New(db, sqlb.PostgresDialect{}, WithLogger(slog.New(noLog{slog.DiscardHandler})))
	if err != nil {
		t.Fatal(err)
	}
	starts := 0
	start := func(context.Context, workflow.Host, []byte, []workflow.StartOption) (workflow.RunRef, error) {
		starts++
		return workflow.RunRef{}, errors.New("no")
	}
	r := &Relay{o: o, timeout: time.Second, host: noRuns{}, routes: map[string]Route{"f": {start: start}}}
	batch := []*entry{{id: "a", flow: "f", labels: "{}"}, {id: "b", flow: "f", labels: "{}"}}
	if _, _, err := r.deliver(t.Context(), batch, "token", time.Now().Add(time.Hour)); err != nil || starts != 2 {
		t.Errorf("%d starts, %v; want both", starts, err)
	}
}
