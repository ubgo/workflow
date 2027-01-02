package outbox

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/sqlb"
)

// brokenOnce is a database without a server, whose connection breaks at the first save of
// a failed start: before the save went through, or after it.
type brokenOnce struct {
	driver.Conn
	through bool // the first save went through
	taken   bool // another relay has the entry, with a token of its own
	saves   [][]driver.NamedValue
}

func (d *brokenOnce) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *brokenOnce) Driver() driver.Driver                        { return nil }
func (d *brokenOnce) Close() error                                 { return nil }

func (d *brokenOnce) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	d.saves = append(d.saves, args)
	switch {
	case len(d.saves) == 1:
		return nil, errors.New("the connection broke")
	case d.taken, d.through && strings.Contains(q, "lease_token = NULL"): // no row has the token of this relay
		return driver.RowsAffected(0), nil
	}
	return driver.RowsAffected(1), nil
}

// The connection breaks while a relay saves that an entry is dead. OnDead hears of it once,
// with the error of the start, whether the save had gone through or not. It hears nothing
// when another relay has the entry by then.
func TestADeadEntryWhoseSaveLostItsAnswerIsTold(t *testing.T) {
	for name, c := range map[string]struct {
		through, taken bool
		want           int
	}{
		"the save went through":       {true, false, 1},
		"the save did not go through": {false, false, 1},
		"another relay has the entry": {false, true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			d := &brokenOnce{through: c.through, taken: c.taken}
			db := sql.OpenDB(d)
			defer db.Close()
			o, err := New(db, sqlb.PostgresDialect{})
			if err != nil {
				t.Fatal(err)
			}
			var told []DeadEntry
			r := &Relay{o: o, maxAttempts: 1, onDead: func(_ context.Context, e DeadEntry, _ error) { told = append(told, e) }}
			if err := r.fail(t.Context(), &entry{id: "a", flow: "f", labels: "{}"}, "token", errors.New("no such shop"), false); err != nil {
				t.Errorf("fail: %v", err)
			}
			if len(told) != c.want || c.want == 1 && told[0].LastErr != "no such shop" {
				t.Errorf("OnDead heard %+v, want %d entries with the error of the start", told, c.want)
			}
			last := d.saves[len(d.saves)-1]
			if !slices.ContainsFunc(last, func(a driver.NamedValue) bool {
				s, ok := a.Value.(string)
				return ok && strings.Contains(s, "no such shop")
			}) {
				t.Errorf("the last save has the arguments %v, want the error of the start", last)
			}
		})
	}
}
