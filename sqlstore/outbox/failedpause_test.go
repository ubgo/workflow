package outbox

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// downDriver is a database that answers each statement with an error, and counts them.
type downDriver struct {
	driver.Conn
	asked atomic.Int64
}

func (d *downDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *downDriver) Driver() driver.Driver                        { return nil }
func (d *downDriver) Close() error                                 { return nil }

func (d *downDriver) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	d.asked.Add(1)
	return nil, errDown
}

func (d *downDriver) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	d.asked.Add(1)
	return nil, errDown
}

// An app that commits entries all the time calls Notify all the time. A relay whose passes fail hears none of
// it for a second, and a poll that is longer does not make it wait longer.
func TestARelayThatFailsPausesForASecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &downDriver{}
		db := sql.OpenDB(d)
		defer db.Close()
		o, err := New(db, sqlb.PostgresDialect{})
		if err != nil {
			t.Fatal(err)
		}
		fl := workflow.Define("pause", func(workflow.Ctx, string) (string, error) { return "", nil })
		r, err := o.NewRelay(engine.New(memory.New(), engine.Logger(nil)), []Route{Target(fl)}, WithPollInterval(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer r.Stop()
		synctest.Wait()
		one := d.asked.Load() // what one pass asks
		over, cancel := context.WithTimeout(t.Context(), 4500*time.Millisecond)
		defer cancel()
		for over.Err() == nil {
			r.Notify()
			next, stop := context.WithTimeout(over, 5*time.Millisecond)
			<-next.Done()
			stop()
		}
		if got := d.asked.Load(); one == 0 || got != 5*one {
			t.Errorf("%d statements in 4.5 s, and one pass makes %d: want 5 passes", got, one)
		}
	})
}

// On SQLite a statement in the transaction of the app is not cut off: Write gives it a ctx that does not end,
// and looks first whether the caller's has ended.
func TestWriteIsNotCutOffOnSQLite(t *testing.T) {
	d := &wholeDriver{}
	db := sql.OpenDB(d)
	defer db.Close()
	o, err := New(db, sqlb.SQLiteDialect{})
	if err != nil {
		t.Fatal(err)
	}
	fl := workflow.Define("whole", func(workflow.Ctx, string) (string, error) { return "", nil })
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := Write(ctx, o, tx, fl, "a"); err != nil || d.writes != 1 || d.canEnd {
		t.Errorf("%v; %d statements, one under a ctx that can end: %v", err, d.writes, d.canEnd)
	}
	cancel()
	if _, err := Write(ctx, o, tx, fl, "b"); !errors.Is(err, context.Canceled) || d.writes != 1 {
		t.Errorf("Write with a ctx that has ended: %v, %d statements; want its error and none more", err, d.writes)
	}
}

// wholeDriver looks at the ctx of each statement.
type wholeDriver struct {
	driver.Conn
	writes int
	canEnd bool
}

func (d *wholeDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *wholeDriver) Driver() driver.Driver                        { return nil }
func (d *wholeDriver) Close() error                                 { return nil }
func (d *wholeDriver) Begin() (driver.Tx, error)                    { return d, nil }
func (d *wholeDriver) Commit() error                                { return nil }
func (d *wholeDriver) Rollback() error                              { return nil }

func (d *wholeDriver) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	d.writes++
	d.canEnd = d.canEnd || ctx.Done() != nil
	return driver.RowsAffected(1), nil
}
