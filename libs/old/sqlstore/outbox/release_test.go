package outbox

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
)

// ctxDriver is a database without a server: it keeps what the ctx of each
// give-back, and of each other write, was when the statement came.
type ctxDriver struct {
	driver.Conn
	releases, others []seenCtx
	fails            string // the first word of the statements that fail, but for a give-back
	gone             bool   // another relay has the entries: only a give-back changes a row
}

type seenCtx struct {
	value any
	err   error
	left  time.Duration // until its deadline, 0 without one
}

type ctxKey struct{}

func (d *ctxDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *ctxDriver) Driver() driver.Driver                        { return nil }
func (d *ctxDriver) Close() error                                 { return nil }

func (d *ctxDriver) ExecContext(ctx context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	s := seenCtx{value: ctx.Value(ctxKey{}), err: ctx.Err()}
	if end, ok := ctx.Deadline(); ok {
		s.left = time.Until(end)
	}
	if strings.HasPrefix(q, "UPDATE") && strings.Contains(q, "SET lease_token = NULL") {
		d.releases = append(d.releases, s)
		return driver.RowsAffected(1), nil
	}
	d.others = append(d.others, s)
	if d.fails != "" && strings.HasPrefix(strings.TrimSpace(q), d.fails) {
		return nil, errWrite
	}
	if d.gone {
		return driver.RowsAffected(0), nil
	}
	return driver.RowsAffected(1), nil
}

var errWrite = errors.New("the connection broke")

// TestReleaseOutlivesTheRelaysCtx ends the relay's ctx in the middle of a
// batch: the write that hands the rest back reaches Postgres with a live ctx
// that has its own bound and the caller's values. SQLite cannot show it: there
// every statement drops the cancel and the deadline.
func TestReleaseOutlivesTheRelaysCtx(t *testing.T) {
	for name, startErr := range map[string]error{"the start went through": nil, "the start failed": errors.New("stopped")} {
		t.Run(name, func(t *testing.T) {
			d := &ctxDriver{}
			db := sql.OpenDB(d)
			defer db.Close()
			o, err := New(db, sqlb.PostgresDialect{})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "the caller's"))
			defer cancel()
			starts := 0
			start := func(context.Context, workflow.Host, []byte, []workflow.StartOption) (workflow.RunRef, error) {
				starts++
				cancel()
				return workflow.RunRef{Flow: "f", ID: "r"}, startErr
			}
			r := &Relay{o: o, timeout: time.Second, routes: map[string]Route{"f": {start: start}}}
			batch := []*entry{{id: "a", flow: "f", labels: "{}"}, {id: "b", flow: "f", labels: "{}"}}
			if _, _, err := r.deliver(ctx, batch, "token", time.Now().Add(time.Hour)); err != nil {
				t.Errorf("deliver: %v", err)
			}
			if starts != 1 || len(d.releases) != 1 {
				t.Fatalf("%d starts and %d give-backs reached the database, want 1 and 1", starts, len(d.releases))
			}
			if s := d.releases[0]; s.value != "the caller's" || s.err != nil || s.left <= 0 || s.left > writeTimeout {
				t.Errorf("the give-back's ctx: value %v, error %v, %s left; want the caller's value, no error, at most %s",
					s.value, s.err, s.left, writeTimeout)
			}
		})
	}
}

// TestAFailedWriteGivesTheRestBack: the write after the first start of a batch fails,
// that of a run that is there or that of a start that failed. The batch goes back at
// once, or its other entries would wait for the end of the lease, and the error is
// told. Each write has a time limit, so a database that does not answer holds up no Stop.
func TestAFailedWriteGivesTheRestBack(t *testing.T) {
	for _, c := range []struct {
		name, fails string
		startErr    error
	}{
		{"the start went through", "DELETE", nil},
		{"the start failed", "UPDATE", errors.New("no")},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := &ctxDriver{fails: c.fails}
			db := sql.OpenDB(d)
			defer db.Close()
			o, err := New(db, sqlb.PostgresDialect{}, WithLogger(nil))
			if err != nil {
				t.Fatal(err)
			}
			starts := 0
			start := func(context.Context, workflow.Host, []byte, []workflow.StartOption) (workflow.RunRef, error) {
				starts++
				return workflow.RunRef{Flow: "f", ID: "r"}, c.startErr
			}
			r := &Relay{o: o, timeout: time.Second, host: noRuns{}, routes: map[string]Route{"f": {start: start}}}
			batch := []*entry{{id: "a", flow: "f", labels: "{}"}, {id: "b", flow: "f", labels: "{}"}, {id: "c", flow: "f", labels: "{}"}}
			if _, _, err := r.deliver(t.Context(), batch, "token", time.Now().Add(time.Hour)); !errors.Is(err, errWrite) {
				t.Errorf("deliver: %v, want the error of the write", err)
			}
			if starts != 1 || len(d.releases) != 1 {
				t.Errorf("%d starts and %d give-backs, want 1 and 1", starts, len(d.releases))
			}
			for _, s := range append(d.releases, d.others...) {
				if s.left <= 0 || s.left > writeTimeout {
					t.Errorf("a write had %s until its deadline, want more than 0 and at most %s", s.left, writeTimeout)
				}
			}
		})
	}
}

// The lease of a relay ended during a start, and another relay has the entry. That one
// finds what became of the start, so this one tells the app nothing and counts nothing.
func TestARelayWithoutTheLeaseTellsNobody(t *testing.T) {
	for _, c := range []struct {
		name     string
		startErr error
		key      string
	}{
		{"the start failed for the last time", errors.New("no"), "k"},
		{"another run holds the key", workflow.ErrExists, "k"},
		{"no run may have the key", nil, "a b"},
		{"the start went through", nil, "k"},
	} {
		for _, gone := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/gone=%v", c.name, gone), func(t *testing.T) {
				d := &ctxDriver{gone: gone}
				db := sql.OpenDB(d)
				defer db.Close()
				o, err := New(db, sqlb.PostgresDialect{}, WithLogger(nil))
				if err != nil {
					t.Fatal(err)
				}
				start := func(context.Context, workflow.Host, []byte, []workflow.StartOption) (workflow.RunRef, error) {
					return workflow.RunRef{Flow: "f", ID: "r"}, c.startErr
				}
				told := 0
				hear := func(context.Context, DeadEntry, error) { told++ }
				r := &Relay{o: o, timeout: time.Second, host: noRuns{}, maxAttempts: 1, onDead: hear, onDropped: hear, routes: map[string]Route{"f": {start: start}}}
				batch := []*entry{{id: "a", flow: "f", labels: "{}", key: sql.NullString{String: c.key, Valid: true}}}
				done, _, err := r.deliver(t.Context(), batch, "token", time.Now().Add(time.Hour))
				if err != nil {
					t.Fatal(err)
				}
				wantTold, wantDone := 1, 0
				if errors.Is(c.startErr, workflow.ErrExists) {
					wantDone = 1
				} else if c.startErr == nil && c.key == "k" {
					wantTold, wantDone = 0, 1
				}
				if gone {
					wantTold, wantDone = 0, 0
				}
				if told != wantTold || done != wantDone {
					t.Errorf("the app was told %d times and %d entries are done, want %d and %d", told, done, wantTold, wantDone)
				}
			})
		}
	}
}

// A limit key that no run may have makes an entry dead at its first start, but only when
// the host says that it has no run of it: an earlier relay may have started one.
func TestABadLimitKeyIsNoEndWhileItsRunIsNotKnown(t *testing.T) {
	refused := fmt.Errorf("the start: %w", hostkit.CheckLimitKey(""))
	for _, c := range []struct {
		name string
		host workflow.Host
		told int
		says []string
	}{
		{"no run", noRuns{}, 1, []string{"the limit key is empty"}},
		{"nobody can say", brokenInfo{}, 0, []string{"the limit key is empty", "its run could not be read", "the database is away"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := sql.OpenDB(&ctxDriver{})
			defer db.Close()
			var log bytes.Buffer
			o, err := New(db, sqlb.PostgresDialect{}, WithLogger(slog.New(slog.NewTextHandler(&log, nil))))
			if err != nil {
				t.Fatal(err)
			}
			start := func(context.Context, workflow.Host, []byte, []workflow.StartOption) (workflow.RunRef, error) {
				return workflow.RunRef{}, refused
			}
			told, text := 0, ""
			dead := func(_ context.Context, _ DeadEntry, cause error) { told, text = told+1, cause.Error() }
			r := &Relay{o: o, timeout: time.Second, host: c.host, onDead: dead, routes: map[string]Route{"f": {start: start}}}
			if _, _, err := r.deliver(t.Context(), []*entry{{id: "a", flow: "f", labels: "{}"}}, "token", time.Now().Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
			if told != c.told {
				t.Errorf("OnDead was called %d times, want %d", told, c.told)
			}
			for _, w := range c.says {
				if !strings.Contains(text+log.String(), w) {
					t.Errorf("nothing says %q: %s%s", w, text, log.String())
				}
			}
		})
	}
}

// brokenInfo is a host that cannot say which runs it has.
type brokenInfo struct{ workflow.Host }

func (brokenInfo) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	return workflow.RunInfo{}, errors.New("the database is away")
}

// noRuns is a host that has no run.
type noRuns struct{ workflow.Host }

func (noRuns) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	return workflow.RunInfo{}, workflow.ErrNotFound
}
