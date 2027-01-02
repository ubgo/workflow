package outbox

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/clock"
)

// bulkyDriver is a database that always has entries of every flow due, and whose connection
// needs each for the input of one entry of the flow "a", and no time for another. A read that takes longer than claimTimeout is cut off.
type bulkyDriver struct {
	driver.Conn
	clk   *clock.Fake
	each  time.Duration
	flow  string // of the last claim
	taken int64
	sizes []int64 // what the claims asked for
}

func (d *bulkyDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *bulkyDriver) Driver() driver.Driver                        { return nil }
func (d *bulkyDriver) Close() error                                 { return nil }

func (d *bulkyDriver) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(q, "LIMIT") {
		d.taken, _ = args[len(args)-1].Value.(int64)
		d.sizes = append(d.sizes, d.taken)
		for _, a := range args {
			if s, ok := a.Value.(string); ok && (s == "a" || s == "b") {
				d.flow = s
			}
		}
	}
	return driver.RowsAffected(d.taken), nil
}

func (d *bulkyDriver) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	took := time.Duration(d.taken) * d.each
	if d.flow != "a" {
		took = 0
	}
	d.clk.Advance(min(took, claimTimeout))
	if took > claimTimeout {
		return nil, errNoAnswer
	}
	return &bulkyRows{left: d.taken}, nil
}

// bulkyRows is left entries of the flow "a".
type bulkyRows struct{ left int64 }

func (r *bulkyRows) Columns() []string { return strings.Split(entryCols, ", ") }
func (r *bulkyRows) Close() error      { return nil }
func (r *bulkyRows) Next(dest []driver.Value) error {
	if r.left == 0 {
		return io.EOF
	}
	r.left--
	for i, col := range r.Columns() {
		switch col {
		case "id", "queue":
			dest[i] = "x"
		case "flow":
			dest[i] = "a"
		case "labels", "input":
			dest[i] = "{}"
		case "run_key":
			dest[i] = nil
		default:
			dest[i] = int64(1)
		}
	}
	return nil
}

// TestABatchThatCannotBeReadInTimeIsHalved: entries with large inputs over a slow
// connection. The same batch again would come to the same limit, each time, and no entry
// would ever start.
func TestABatchThatCannotBeReadInTimeIsHalved(t *testing.T) {
	d, r := bulkyRelay(t, 3*time.Second, "a")
	claims := func(n int) (sizes []int64, last error) {
		t.Helper()
		d.sizes = nil
		for range n {
			var c claimed
			if c, last = r.claim(t.Context()); last == nil && len(c.entries) != int(d.taken) {
				t.Fatalf("a claim read %d entries of %d", len(c.entries), d.taken)
			}
			if last != nil && !errors.Is(last, errNoAnswer) {
				t.Fatal(last)
			}
		}
		return d.sizes, last
	}

	sizes, err := claims(1)
	if !errors.Is(err, errNoAnswer) {
		t.Fatalf("setting: 100 entries of 3 seconds each were read in 30: %v, %v", sizes, err)
	}
	if !strings.Contains(err.Error(), "WithBatchSize") {
		t.Errorf("the error does not name the option that helps: %v", err)
	}
	if sizes, err := claims(6); err != nil || !slices.Equal(sizes, []int64{50, 25, 12, 6, 6, 6}) {
		t.Errorf("the next claims asked for %v entries (%v), want half as many each until they are read in time", sizes, err)
	}
	d.each = time.Millisecond
	if sizes, err := claims(7); err != nil || !slices.Equal(sizes, []int64{6, 12, 24, 48, 96, 100, 100}) {
		t.Errorf("with small inputs again the claims asked for %v entries (%v), want twice as many each up to 100", sizes, err)
	}
	d.each = time.Hour
	if sizes, err := claims(9); !errors.Is(err, errNoAnswer) || !slices.Equal(sizes, []int64{100, 50, 25, 12, 6, 3, 1, 1, 1}) {
		t.Errorf("of a database that is silent the claims asked for %v entries (%v), want one at least", sizes, err)
	}
}

// bulkyRelay is a relay of these flows on such a database.
func bulkyRelay(t *testing.T, each time.Duration, flows ...string) (*bulkyDriver, *Relay) {
	t.Helper()
	d := &bulkyDriver{clk: clock.NewFake(time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)), each: each}
	db := sql.OpenDB(d)
	t.Cleanup(func() { _ = db.Close() })
	o, err := New(db, sqlb.PostgresDialect{}, WithLogger(nil), WithClock(d.clk))
	if err != nil {
		t.Fatal(err)
	}
	return d, &Relay{o: o, flows: flows, batch: 100, lease: time.Hour, timeout: defaultStartTimeout, poll: time.Second}
}

// TestAFlowWithSmallInputsDoesNotUndoTheHalving: a relay of two flows, each with a long
// backlog. 50 entries of the one take 25 seconds to read, those of the other no time. The
// quick claims between must not bring back the size that the first cannot have.
func TestAFlowWithSmallInputsDoesNotUndoTheHalving(t *testing.T) {
	d, r := bulkyRelay(t, 500*time.Millisecond, "a", "b")
	cut, read := 0, 0
	for range 20 {
		_, err := r.claim(t.Context())
		switch {
		case err == nil && d.flow == "a":
			read++
		case errors.Is(err, errNoAnswer):
			cut++
		case err != nil:
			t.Fatal(err)
		}
	}
	if cut != 1 || read != 9 {
		t.Errorf("of 10 claims of the flow with large inputs %d were cut off and %d read, want 1 and 9", cut, read)
	}
}
