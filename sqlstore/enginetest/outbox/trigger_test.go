package outboxtest

import (
	"context"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

type account struct {
	ID    int
	Email string
	Op    string
}

// changes records each account change a run saw, by test.
var changes = workflow.Define("outbox-account-changed", func(ctx workflow.Ctx, in account) (string, error) {
	return workflow.Run(ctx, "seen", func(context.Context) (string, error) {
		return in.Op + ":" + in.Email, nil
	})
})

// TestChangeTriggerLive installs the rendered triggers on a real table:
// each change of a row, made by plain SQL, writes an entry in the same
// statement, and the relay starts a run whose input is the row.
func TestChangeTriggerLive(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		tbl := "accounts"
		var opts []outbox.Option
		if e.Name == "postgres" {
			tbl = r.loc + "accounts"
			opts = append(opts, outbox.WithTablePrefix(r.loc))
		}
		db := r.st.DB()
		if _, err := db.ExecContext(r.ctx, "CREATE TABLE "+tbl+" (id INTEGER PRIMARY KEY, email TEXT NOT NULL)"); err != nil {
			t.Fatal(err)
		}
		ins, err := outbox.ChangeTrigger(e.Dialect(), outbox.TriggerSpec{Table: tbl, Ops: []outbox.ChangeOp{outbox.OnInsert}, Flow: changes.Name(),
			Columns: []string{"id", "email"}, OpField: "op", KeyColumn: "id", Name: tbl + "_ins"}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		upd, err := outbox.ChangeTrigger(e.Dialect(), outbox.TriggerSpec{Table: tbl, Ops: []outbox.ChangeOp{outbox.OnUpdate, outbox.OnDelete}, Flow: changes.Name(),
			Columns: []string{"id", "email"}, OpField: "op", Name: tbl + "_chg"}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		begin := "BEGIN"
		if e.Name == "sqlite" {
			begin = "BEGIN IMMEDIATE" // else a write of the engine after the DROP refuses the CREATE
		}
		conn, err := db.Conn(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, trg := range []outbox.TriggerSQL{ins, upd, ins} { // twice: Create replaces
			for _, q := range append(append([]string{begin}, trg.Create...), "COMMIT") {
				if _, err := conn.ExecContext(r.ctx, q); err != nil {
					t.Fatalf("%v\n%s", err, q)
				}
			}
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			for _, q := range append(ins.Drop, upd.Drop...) {
				if _, err := db.ExecContext(r.ctx, q); err != nil {
					t.Error(err)
				}
			}
		})
		for _, q := range []string{"INSERT INTO " + tbl + " (id, email) VALUES (7, 'a@example.com')", "UPDATE " + tbl + " SET email = 'b@example.com' WHERE id = 7", "DELETE FROM " + tbl + " WHERE id = 7"} {
			if _, err := db.ExecContext(r.ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		if r.pending(t) != 3 {
			t.Fatalf("%d entries, want 3", r.pending(t))
		}
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(changes)})
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 3 {
			t.Fatalf("flush: %d, %v; want 3", n, err)
		}
		out, err := changes.Attach(r.eng, changes.Key("7")).Result(r.ctx)
		if err != nil || out != "insert:a@example.com" {
			t.Fatalf("insert run: %q, %v", out, err)
		}
	})
}
