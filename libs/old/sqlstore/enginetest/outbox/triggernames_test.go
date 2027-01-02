package outboxtest

import (
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// triggers installs triggers on tables of a rig.
type triggers struct {
	*rig
	t    *testing.T
	opts []outbox.Option
}

func newTriggers(t *testing.T, e enginetest.Engine) *triggers {
	r := &triggers{rig: newRig(t, e), t: t}
	if e.Name == "postgres" {
		r.opts = append(r.opts, outbox.WithTablePrefix(r.loc))
	}
	return r
}

func (r *triggers) table(name string) string {
	if r.e.Name == "postgres" {
		return r.loc + name
	}
	return name
}

func (r *triggers) exec(q string) {
	r.t.Helper()
	if _, err := r.st.DB().ExecContext(r.ctx, q); err != nil {
		r.t.Fatalf("%v\n%s", err, q)
	}
}

// render is the SQL of a trigger; what it made goes with the test.
func (r *triggers) render(table, name, flow string, op outbox.ChangeOp) outbox.TriggerSQL {
	r.t.Helper()
	trg, err := outbox.ChangeTrigger(r.e.Dialect(), outbox.TriggerSpec{Table: r.table(table), Name: name, Ops: []outbox.ChangeOp{op},
		Flow: flow, Columns: []string{"id"}}, r.opts...)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() {
		for _, q := range trg.Drop {
			if _, err := r.st.DB().ExecContext(r.ctx, q); err != nil {
				r.t.Error(err)
			}
		}
	})
	return trg
}

// install runs Create in a transaction, as its doc says.
func (r *triggers) install(trg outbox.TriggerSQL) error {
	r.t.Helper()
	conn, err := r.st.DB().Conn(r.ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	defer conn.Close()
	begin := "BEGIN"
	if r.e.Name == "sqlite" {
		begin = "BEGIN IMMEDIATE"
	}
	for _, q := range slices.Concat([]string{begin}, trg.Create, []string{"COMMIT"}) {
		if _, err := conn.ExecContext(r.ctx, q); err != nil {
			if _, back := conn.ExecContext(r.ctx, "ROLLBACK"); back != nil {
				r.t.Fatal(back)
			}
			return err
		}
	}
	return nil
}

func (r *triggers) entries(flow string) (n int) {
	r.t.Helper()
	q := "SELECT COUNT(*) FROM " + r.rig.table() + " WHERE flow = '" + flow + "'"
	if err := r.st.DB().QueryRowContext(r.ctx, q).Scan(&n); err != nil {
		r.t.Fatal(err)
	}
	return n
}

// TestTwoTriggersOnOneTableBothFire: an app starts one flow for each new row and another for
// each deleted one, and gives neither trigger a Name.
func TestTwoTriggersOnOneTableBothFire(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newTriggers(t, e)
		sales := r.table("sales")
		r.exec("CREATE TABLE " + sales + " (id INTEGER PRIMARY KEY)")
		for range 2 { // a second deploy changes nothing
			for flow, op := range map[string]outbox.ChangeOp{"ship": outbox.OnInsert, "refund": outbox.OnDelete} {
				if err := r.install(r.render("sales", "", flow, op)); err != nil {
					t.Fatal(err)
				}
			}
		}
		r.exec("INSERT INTO " + sales + " (id) VALUES (1), (2)")
		r.exec("DELETE FROM " + sales + " WHERE id = 2")
		if ship, refund := r.entries("ship"), r.entries("refund"); ship != 2 || refund != 1 {
			t.Errorf("%d entries of ship and %d of refund, want 2 for the new rows and 1 for the deleted one", ship, refund)
		}
	})
}

// TestCreateRefusesATriggerOfAnotherSpec: a Name that serves another flow or another table is
// not replaced without a word. On Postgres a trigger belongs to its table, so there one Name on
// two tables gives two triggers, each with a function of its own.
func TestCreateRefusesATriggerOfAnotherSpec(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newTriggers(t, e)
		sales, users, name := r.table("sales"), r.table("users"), r.table("changed")
		r.exec("CREATE TABLE " + sales + " (id INTEGER PRIMARY KEY)")
		r.exec("CREATE TABLE " + users + " (id INTEGER PRIMARY KEY)")
		ship := r.render("sales", name, "ship", outbox.OnInsert)
		if err := r.install(ship); err != nil {
			t.Fatal(err)
		}
		if err := r.install(r.render("sales", name, "refund", outbox.OnDelete)); err == nil || !strings.Contains(err.Error(), "run Drop of its spec first") {
			t.Errorf("the Name of another flow: %v, want an error that says what to do", err)
		}
		err := r.install(r.render("users", name, "ship", outbox.OnInsert))
		if e.Name == "sqlite" && (err == nil || !strings.Contains(err.Error(), "run Drop of its spec first")) {
			t.Errorf("the Name of another table: %v, want an error that says what to do", err)
		}
		if e.Name == "postgres" && err != nil {
			t.Errorf("the Name of another table: %v, want a trigger of its own", err)
		}
		r.exec("INSERT INTO " + sales + " (id) VALUES (1)")
		if n := r.entries("ship"); n != 1 {
			t.Errorf("%d entries of ship, want 1: its trigger is still there", n)
		}
		for _, q := range ship.Drop {
			r.exec(q)
		}
		if err := r.install(r.render("sales", name, "refund", outbox.OnDelete)); err != nil {
			t.Errorf("after the Drop: %v", err)
		}
	})
}

// TestTheLongestPrefixMigrates: a store and an outbox under the longest prefix there is, and
// under another one that differs in its last letter, are made and found again.
func TestTheLongestPrefixMigrates(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		start := "long_"
		if e.Name == "postgres" {
			start = r.loc // the tables go with it
		}
		start += strings.Repeat("x", 30-len(start))
		for range 2 {
			for _, prefix := range []string{start + "a", start + "b"} {
				st, err := sqlstore.Open(r.st.DB(), e.Dialect(), sqlstore.WithTablePrefix(prefix))
				if err != nil {
					t.Fatal(err)
				}
				if err := st.Migrate(r.ctx); err != nil {
					t.Fatal(err)
				}
				ob, err := outbox.New(r.st.DB(), e.Dialect(), outbox.WithTablePrefix(prefix))
				if err != nil {
					t.Fatal(err)
				}
				if err := ob.Migrate(r.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
	})
}
