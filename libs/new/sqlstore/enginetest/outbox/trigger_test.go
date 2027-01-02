package outboxtest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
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

// changes answers the account change its run was started with.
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

// TestATriggerFiresForAnotherRole (Postgres): the search_path names the schema "$user", as it
// does by default, and another role than the one that made the trigger changes a row. The
// entry goes to the outbox of the one that made it. All of it is rolled back: a schema with
// the name of the role would be the first one of every other session of it.
func TestATriggerFiresForAnotherRole(t *testing.T) {
	r := newRig(t, enginetest.PostgresOnly(t))
	trg, err := outbox.ChangeTrigger(r.e.Dialect(), outbox.TriggerSpec{Table: r.loc + "members", Ops: []outbox.ChangeOp{outbox.OnInsert}, Flow: changes.Name(),
		Columns: []string{"id"}}, outbox.WithTablePrefix(r.loc))
	if err != nil {
		t.Fatal(err)
	}
	tx, err := r.st.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var role, public string
	if err := tx.QueryRowContext(r.ctx, "SELECT quote_ident(current_user), quote_ident(current_schema())").Scan(&role, &public); err != nil {
		t.Fatal(err)
	}
	const other = "pg_monitor" // a role that every server has
	box, members := r.loc+"outboxes", r.loc+"members"
	todo := []string{
		"CREATE SCHEMA " + role,
		"CREATE TABLE " + role + "." + box + " (LIKE " + public + "." + box + " INCLUDING ALL)",
		`SET LOCAL search_path = "$user", ` + public,
		"CREATE TABLE " + members + " (id INTEGER PRIMARY KEY)",
	}
	todo = append(todo, trg.Create...)
	todo = append(todo,
		"GRANT USAGE ON SCHEMA "+role+" TO "+other,
		"GRANT INSERT ON "+members+", "+box+" TO "+other,
		"GRANT USAGE ON ALL SEQUENCES IN SCHEMA "+public+" TO "+other, // the copied table counts with that one
		"SET LOCAL ROLE "+other,
		"INSERT INTO "+role+"."+members+" (id) VALUES (1)",
		"RESET ROLE")
	for _, q := range todo {
		if _, err := tx.ExecContext(r.ctx, q); err != nil {
			t.Fatalf("%v\n%s", err, q)
		}
	}
	n := 0
	if err := tx.QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+role+"."+box).Scan(&n); err != nil || n != 1 {
		t.Errorf("the outbox of the role that made the trigger has %d entries, %v; want that of the change", n, err)
	}
}

// startOrder is a host that keeps in which order it was asked for starts.
type startOrder struct {
	workflow.Host
	inputs []string
}

func (h *startOrder) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	h.inputs = append(h.inputs, string(req.Input))
	return h.Host.Start(ctx, req)
}

// TestATriggersEntryWaitsItsTurn: entries of Write and of a trigger are relayed in the
// order they were written.
func TestATriggersEntryWaitsItsTurn(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		tbl := "clients"
		var opts []outbox.Option
		if e.Name == "postgres" {
			tbl = r.loc + "clients"
			opts = append(opts, outbox.WithTablePrefix(r.loc))
		}
		trg, err := outbox.ChangeTrigger(e.Dialect(), outbox.TriggerSpec{Table: tbl, Ops: []outbox.ChangeOp{outbox.OnInsert}, Flow: changes.Name(),
			Columns: []string{"id", "email"}}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := r.st.DB().BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		exec := func(q string) {
			if _, err := tx.ExecContext(r.ctx, q); err != nil {
				t.Fatalf("%v\n%s", err, q)
			}
		}
		exec("CREATE TABLE " + tbl + " (id INTEGER PRIMARY KEY, email TEXT NOT NULL)")
		for _, q := range trg.Create {
			exec(q)
		}
		var want []string
		for i := 0; i < 6; i += 2 {
			if _, err := outbox.Write(r.ctx, r.ob, tx, changes, account{ID: i, Email: "w"}); err != nil {
				t.Fatal(err)
			}
			exec(fmt.Sprintf("INSERT INTO %s (id, email) VALUES (%d, 't')", tbl, i+1))
			want = append(want, fmt.Sprintf(`{"Email":"w","ID":%d,"Op":""}`, i), fmt.Sprintf(`{"Email":"t","ID":%d,"Op":""}`, i+1))
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if e.Name == "postgres" {
			t.Cleanup(func() {
				for _, q := range trg.Drop {
					if _, err := r.st.DB().ExecContext(r.ctx, q); err != nil {
						t.Error(err)
					}
				}
			})
		}
		host := &startOrder{Host: r.eng}
		relay, err := r.ob.NewRelay(host, []outbox.Route{outbox.Target(changes)}, outbox.WithBatchSize(1))
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != len(want) || !slices.Equal(host.inputs, want) {
			t.Errorf("relayed %d, %v, in the order\n%v, want\n%v", n, err, host.inputs, want)
		}
	})
}

// The column of a trigger's key holds what somebody typed. A text that no run may have as
// its key starts none, however often it is tried: the entry is dead at once and the app
// hears of it, without WithMaxAttempts too. The rows beside it start their runs.
func TestAKeyColumnThatIsNoKeyIsDeadAtOnce(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		db, tbl := r.st.DB(), "guests"
		var opts []outbox.Option
		if e.Name == "postgres" {
			tbl = r.loc + "guests"
			opts = append(opts, outbox.WithTablePrefix(r.loc))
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
		for i, email := range []string{"one@example.com", "Ann Example", "caf\u00e9", "r_" + strings.Repeat("0", 32), "two@example.com"} {
			todo = append(todo, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (%d, '%s')", tbl, i, email))
		}
		for _, q := range todo {
			if _, err := tx.ExecContext(r.ctx, q); err != nil {
				t.Fatalf("%v\n%s", err, q)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if e.Name == "postgres" {
			t.Cleanup(func() {
				for _, q := range trg.Drop {
					if _, err := db.ExecContext(r.ctx, q); err != nil {
						t.Error(err)
					}
				}
			})
		}
		told := map[string]string{} // by key: the entry
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(changes)}, outbox.WithOnDead(func(_ context.Context, d outbox.DeadEntry, cause error) {
			if !errors.Is(cause, workflow.ErrMisuse) || strings.Contains(cause.Error(), d.Key) || !strings.Contains(cause.Error(), d.ID) {
				t.Errorf("the cause is %q, want an ErrMisuse that names the entry %s and not the text of its key", cause, d.ID)
			}
			told[d.Key] = d.ID
		}))
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 2 {
			t.Fatalf("flush: %d, %v; want the two rows with a good key", n, err)
		}
		dead, err := r.ob.ListDead(r.ctx, outbox.DeadQuery{})
		if err != nil || len(dead) != 3 || len(told) != 3 {
			t.Fatalf("dead: %+v, %v; the app heard of %v; want the three rows whose text is no key", dead, err, told)
		}
		if err := r.ob.Requeue(r.ctx, told["Ann Example"]); err != nil {
			t.Fatal(err)
		}
		delete(told, "Ann Example")
		if n, err := relay.Flush(r.ctx); err != nil || n != 0 || told["Ann Example"] == "" {
			t.Fatalf("flush after a requeue: %d, %v; want the entry dead again, and told: %v", n, err, told)
		}
	})
}
