package outboxtest

import (
	"context"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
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
		// An older spec of the second one, which also fired on inserts.
		old, err := outbox.ChangeTrigger(e.Dialect(), outbox.TriggerSpec{Table: tbl, Ops: []outbox.ChangeOp{outbox.OnInsert, outbox.OnUpdate}, Flow: changes.Name(),
			Columns: []string{"id"}, Name: tbl + "_chg"}, opts...)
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
		for _, trg := range []outbox.TriggerSQL{ins, old, upd, ins} { // twice each: Create replaces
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
		page, err := r.st.Backend().Query(r.ctx, backend.RunQuery{Flow: changes.Name()})
		if err != nil {
			t.Fatal(err)
		}
		var saw []string
		for _, row := range page.Runs {
			out, err := changes.Attach(r.eng, workflow.RunRef{Flow: changes.Name(), ID: row.ID}).Result(r.ctx)
			if err != nil {
				t.Fatal(err)
			}
			saw = append(saw, out)
		}
		slices.Sort(saw)
		if want := []string{"delete:b@example.com", "insert:a@example.com", "update:b@example.com"}; !slices.Equal(saw, want) {
			t.Errorf("the runs saw %v, want %v", saw, want)
		}
	})
}

// TestATriggerFiresForAnyWriter: a session with another search_path than the one
// that made the trigger changes a row, and a row whose key is empty text gives a run
// with a key of its own.
func TestATriggerFiresForAnyWriter(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		tbl, path := "members", ""
		var opts []outbox.Option
		db := r.st.DB()
		if e.Name == "postgres" {
			tbl = r.loc + "members"
			opts = append(opts, outbox.WithTablePrefix(r.loc))
			var schema string
			if err := db.QueryRowContext(r.ctx, "SELECT current_schema()").Scan(&schema); err != nil {
				t.Fatal(err)
			}
			path = `"` + schema + `".`
		}
		trg, err := outbox.ChangeTrigger(e.Dialect(), outbox.TriggerSpec{Table: tbl, Ops: []outbox.ChangeOp{outbox.OnInsert}, Flow: changes.Name(),
			Columns: []string{"id", "email"}, OpField: "op", KeyColumn: "email"}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := db.BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		todo := append([]string{"CREATE TABLE " + tbl + " (id INTEGER PRIMARY KEY, email TEXT NOT NULL)"}, trg.Create...)
		if path != "" {
			todo = append(todo, "SET LOCAL search_path = pg_catalog")
		}
		todo = append(todo, "INSERT INTO "+path+tbl+" (id, email) VALUES (1, ''), (2, 'b@example.com')")
		for _, q := range todo {
			if _, err := tx.ExecContext(r.ctx, q); err != nil {
				t.Fatalf("%v\n%s", err, q)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if path != "" {
			t.Cleanup(func() {
				for _, q := range trg.Drop {
					if _, err := db.ExecContext(r.ctx, q); err != nil {
						t.Error(err)
					}
				}
			})
		}
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(changes)})
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 2 || r.pending(t) != 0 {
			t.Fatalf("flush: %d, %v, %d entries left; want both rows started", n, err, r.pending(t))
		}
	})
}
