package outbox

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/clock"
)

// limitDriver is a database without a server. It notes for each kind of statement
// whether its ctx has an end.
type limitDriver struct {
	driver.Conn
	limited map[string]bool
}

func (d *limitDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *limitDriver) Driver() driver.Driver                        { return nil }
func (d *limitDriver) Close() error                                 { return nil }

func (d *limitDriver) note(ctx context.Context, what string) {
	_, d.limited[what] = ctx.Deadline()
}

func (d *limitDriver) ExecContext(ctx context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(q, "SET lease_token = NULL") {
		d.note(ctx, "give back")
	} else {
		d.note(ctx, "claim")
	}
	return driver.RowsAffected(1), nil
}

func (d *limitDriver) QueryContext(ctx context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(q, "WHERE lease_token") {
		d.note(ctx, "read")
		return &limitRows{}, nil
	}
	d.note(ctx, "clock")
	return &limitRows{left: 1}, nil
}

// limitRows is one column with left rows, each the time of the database.
type limitRows struct{ left int }

func (r *limitRows) Columns() []string { return []string{"n"} }
func (r *limitRows) Close() error      { return nil }
func (r *limitRows) Next(dest []driver.Value) error {
	if r.left == 0 {
		return io.EOF
	}
	r.left--
	dest[0] = int64(1_800_000_000_000_000_000)
	return nil
}

// TestEveryStatementOfAClaimHasAnEnd: the ctx of a relay that Start runs ends only at
// Stop. So each statement of its claim needs a limit of its own, or a connection that
// went silent holds the relay's one goroutine.
func TestEveryStatementOfAClaimHasAnEnd(t *testing.T) {
	d := &limitDriver{limited: map[string]bool{}}
	db := sql.OpenDB(d)
	defer db.Close()
	o, err := New(db, sqlb.PostgresDialect{}, WithLogger(nil))
	if err != nil {
		t.Fatal(err)
	}
	r := &Relay{o: o, flows: []any{"a"}, batch: 10, lease: time.Minute, timeout: defaultStartTimeout, poll: time.Second}
	if _, ok := o.clk.(clock.Real); !ok {
		t.Fatalf("setting: the outbox has the clock %T, so it does not ask the database", o.clk)
	}
	ctx, cancel := context.WithCancel(context.Background()) // as Start makes it
	defer cancel()
	if _, _, err := r.claim(ctx); err != nil {
		t.Fatalf("setting: the claim failed: %v", err)
	}
	if err := r.giveBack(ctx, "x"); err != nil {
		t.Fatalf("setting: the give back failed: %v", err)
	}
	for _, what := range []string{"clock", "claim", "read", "give back"} {
		if _, sent := d.limited[what]; !sent {
			t.Fatalf("setting: the statement %q was not sent", what)
		}
	}
	if !d.limited["give back"] {
		t.Fatal("setting: a later write of the relay has no limit either, or the driver does not see it")
	}
	for _, what := range []string{"clock", "claim", "read"} {
		if !d.limited[what] {
			t.Errorf("the statement %q of a claim has no time limit", what)
		}
	}
}

// TestAClaimSaysThatNoAnswerCame: the error of a statement that came to its limit goes
// into the log, so it says what happened, whatever words the driver has for it.
func TestAClaimSaysThatNoAnswerCame(t *testing.T) {
	r := &Relay{}
	err := r.ask(context.Background(), func(ctx context.Context) error {
		if end, ok := ctx.Deadline(); !ok || time.Until(end) > claimTimeout {
			t.Errorf("the statement has until %v (%v), want at most %s", end, ok, claimTimeout)
		}
		return errWrite
	})
	if !errors.Is(err, errWrite) || errors.Is(err, errNoAnswer) {
		t.Errorf("a statement that failed in time: %v, want its own error alone", err)
	}
	gone, cancel := context.WithDeadlineCause(context.Background(), time.Now(), errNoAnswer)
	defer cancel()
	if err := r.ask(gone, func(context.Context) error { return errWrite }); !errors.Is(err, errNoAnswer) || !errors.Is(err, errWrite) {
		t.Errorf("a statement that came to its limit: %v, want both errors", err)
	}
}
