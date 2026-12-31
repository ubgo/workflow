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
	"github.com/ubgo/workflow/clock"
)

// leaseDriver is a database without a server, in which one entry of each flow is
// due. It keeps which tokens hold a lease.
type leaseDriver struct {
	driver.Conn
	claims int
	fail   int // the claim that fails; the read of the entries always does
	held   map[string]int
}

var errDown = errors.New("down")

func (d *leaseDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *leaseDriver) Driver() driver.Driver                        { return nil }
func (d *leaseDriver) Close() error                                 { return nil }

func (d *leaseDriver) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(q, "SET lease_token = NULL") {
		delete(d.held, args[0].Value.(string))
		return driver.RowsAffected(1), nil
	}
	d.claims++
	if d.claims == d.fail {
		return nil, errDown
	}
	d.held[args[0].Value.(string)]++
	return driver.RowsAffected(1), nil
}

func (d *leaseDriver) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return nil, errDown
}

// TestAFailedClaimKeepsNoEntry: the claim of the second flow fails, or the read of
// what was claimed. What the relay had taken is free again at once.
func TestAFailedClaimKeepsNoEntry(t *testing.T) {
	for what, fail := range map[string]int{"the second flow's claim": 2, "the read": 0} {
		d := &leaseDriver{fail: fail, held: map[string]int{}}
		db := sql.OpenDB(d)
		defer db.Close()
		o, err := New(db, sqlb.PostgresDialect{}, WithClock(clock.NewFake(time.Unix(1_800_000_000, 0))))
		if err != nil {
			t.Fatal(err)
		}
		r := &Relay{o: o, flows: []string{"a", "b"}, batch: 10, lease: time.Minute}
		if _, err := r.claim(context.Background()); !errors.Is(err, errDown) {
			t.Fatalf("%s fails, and the claim answers %v", what, err)
		}
		if d.claims != 2 || len(d.held) != 0 {
			t.Errorf("%s failed: %d claims, and the leases %v are left; want 2 and none", what, d.claims, d.held)
		}
	}
}
