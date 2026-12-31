package outbox

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
)

// ctxDriver is a database without a server: it keeps what the ctx of each
// give-back was when the statement came.
type ctxDriver struct {
	driver.Conn
	releases []seenCtx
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
	if strings.HasPrefix(q, "UPDATE") && strings.Contains(q, "SET lease_token = NULL") {
		s := seenCtx{value: ctx.Value(ctxKey{}), err: ctx.Err()}
		if end, ok := ctx.Deadline(); ok {
			s.left = time.Until(end)
		}
		d.releases = append(d.releases, s)
	}
	return driver.RowsAffected(1), nil
}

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
				return workflow.RunRef{}, startErr
			}
			r := &Relay{o: o, timeout: time.Second, routes: map[string]Route{"f": {start: start}}}
			batch := []*entry{{id: "a", flow: "f", labels: "{}"}, {id: "b", flow: "f", labels: "{}"}}
			if _, err := r.deliver(ctx, batch, "token", time.Now().Add(time.Hour)); err != nil {
				t.Errorf("deliver: %v", err)
			}
			if starts != 1 || len(d.releases) != 1 {
				t.Fatalf("%d starts and %d give-backs reached the database, want 1 and 1", starts, len(d.releases))
			}
			if s := d.releases[0]; s.value != "the caller's" || s.err != nil || s.left <= 0 || s.left > releaseTimeout {
				t.Errorf("the give-back's ctx: value %v, error %v, %s left; want the caller's value, no error, at most %s",
					s.value, s.err, s.left, releaseTimeout)
			}
		})
	}
}
