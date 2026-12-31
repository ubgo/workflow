package outbox

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/sqlb"
)

func validSpec() TriggerSpec {
	return TriggerSpec{
		Table:   "accounts",
		Ops:     []ChangeOp{OnInsert, OnDelete},
		Flow:    "account.changed",
		Columns: []string{"id", "email"},
		OpField: "op",
	}
}

// TestChangeTriggerRefusals proves every name that reaches the SQL is
// checked: anything that is not a plain identifier (or, for the flow, a
// name that Define takes) is refused before any SQL is rendered.
func TestChangeTriggerRefusals(t *testing.T) {
	many := make([]string, maxTriggerColumns)
	for i := range many {
		many[i] = "c" + strings.Repeat("x", i)
	}
	cases := []struct {
		name string
		d    sqlb.Dialect
		edit func(*TriggerSpec)
	}{
		{"table with a quote", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.Table = `accounts"; DROP TABLE x; --` }},
		{"table with a space", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Table = "my accounts" }},
		{"empty table", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.Table = "" }},
		{"column with a quote", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.Columns = []string{"id", `a"b`} }},
		{"repeated column", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Columns = []string{"id", "id"} }},
		{"no columns", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Columns = nil }},
		{"too many fields", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.Columns = many }},
		{"flow with a quote", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Flow = "ship'); DELETE FROM x; --" }},
		{"flow with a backslash", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.Flow = `ship\` }},
		{"flow with a slash", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Flow = "shop/ship" }},
		{"flow with a long name", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.Flow = strings.Repeat("f", 129) }},
		{"no flow", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.Flow = "" }},
		{"the lowest priority", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.Priority = math.MinInt }},
		{"no operation", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Ops = nil }},
		{"unknown operation", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Ops = []ChangeOp{"TRUNCATE"} }},
		{"repeated operation", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Ops = []ChangeOp{OnInsert, OnInsert} }},
		{"op field is a column", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.OpField = "email" }},
		{"op field not an identifier", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.OpField = "o'p" }},
		{"key column not an identifier", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.KeyColumn = "id)" }},
		{"name not an identifier", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Name = "trg-1" }},
		{"name too long for its suffix", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.Name = strings.Repeat("n", 60) }},
		{"default name too long", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.Table = strings.Repeat("t", 60) }},
		{"schema on SQLite", sqlb.SQLiteDialect{}, func(s *TriggerSpec) { s.TableSchema = "app" }},
		{"schema not an identifier", sqlb.PostgresDialect{}, func(s *TriggerSpec) { s.TableSchema = "app.x" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := validSpec()
			tc.edit(&spec)
			got, err := ChangeTrigger(tc.d, spec)
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("err = %v, want ErrInvalid", err)
			}
			if len(got.Create) != 0 || len(got.Drop) != 0 {
				t.Fatalf("a refused spec rendered SQL: %+v", got)
			}
		})
	}
	spec := validSpec()
	spec.Flow = "Ab9._-:@+=" // each sign that a flow's name may have
	spec.Priority = math.MinInt + 1
	if _, err := ChangeTrigger(sqlb.PostgresDialect{}, spec); err != nil {
		t.Errorf("a name that Define takes, and the lowest priority there is: %v", err)
	}
	if _, err := ChangeTrigger(nil, validSpec()); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil dialect: %v, want ErrInvalid", err)
	}
	if _, err := ChangeTrigger(sqlb.MySQLDialect{}, validSpec()); !errors.Is(err, ErrInvalid) {
		t.Fatalf("MySQL: %v, want ErrInvalid", err)
	}
}

// TestChangeTriggerShape checks what each engine renders: the outbox table
// under its prefix and schema, a trigger per operation on SQLite, the old
// row on delete, the default name, and identifiers quoted.
func TestChangeTriggerShape(t *testing.T) {
	spec := validSpec()
	spec.KeyColumn = "id"
	pg, err := ChangeTrigger(sqlb.PostgresDialect{}, spec, WithTablePrefix("app_"), WithSchema("jobs"))
	if err != nil {
		t.Fatal(err)
	}
	if len(pg.Create) != 3 || len(pg.Drop) != 2 {
		t.Fatalf("postgres: %d create and %d drop statements, want 3 and 2", len(pg.Create), len(pg.Drop))
	}
	for _, want := range []string{
		`INSERT INTO jobs.app_outboxes`,
		`"app_accounts_outbox_fn"()`,
		`json_build_object('id', r."id", 'email', r."email", 'op', lower(TG_OP))`,
		`NULLIF(r."id"::text, '')`,
		"'account.changed'",
	} {
		if !strings.Contains(pg.Create[0], want) {
			t.Errorf("postgres function lacks %q:\n%s", want, pg.Create[0])
		}
	}
	want := `CREATE TRIGGER "app_accounts_outbox" AFTER INSERT OR DELETE ON "accounts" ` +
		`FOR EACH ROW EXECUTE FUNCTION "app_accounts_outbox_fn"()`
	if pg.Create[2] != want {
		t.Errorf("postgres trigger:\n%s\nwant:\n%s", pg.Create[2], want)
	}

	lite, err := ChangeTrigger(sqlb.SQLiteDialect{}, spec)
	if err != nil {
		t.Fatal(err)
	}
	if len(lite.Create) != 5 || len(lite.Drop) != 3 {
		t.Fatalf("sqlite: %d create and %d drop statements, want 5 and 3", len(lite.Create), len(lite.Drop))
	}
	if !strings.Contains(lite.Create[3], "FOR EACH ROW BEGIN INSERT INTO flow_outboxes") || !strings.HasSuffix(lite.Create[3], "; END") ||
		!strings.Contains(lite.Create[3], `json_object('id', NEW."id", 'email', NEW."email", 'op', 'insert')`) {
		t.Errorf("sqlite insert trigger:\n%s", lite.Create[3])
	}
	if !strings.Contains(lite.Create[4], `json_object('id', OLD."id", 'email', OLD."email", 'op', 'delete')`) ||
		!strings.Contains(lite.Create[4], `NULLIF(CAST(OLD."id" AS TEXT), '')`) {
		t.Errorf("sqlite delete trigger does not read the old row:\n%s", lite.Create[4])
	}
}

// TestCreateDropsWhatAnOlderSpecMade: SQLite has a trigger for each operation, so
// one that a spec no longer has is dropped by name, by Create and by Drop.
func TestCreateDropsWhatAnOlderSpecMade(t *testing.T) {
	spec := validSpec()
	spec.Ops = []ChangeOp{OnInsert} // it was OnInsert and OnUpdate
	got, err := ChangeTrigger(sqlb.SQLiteDialect{}, spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"_ins", "_upd", "_del"} {
		drop := `DROP TRIGGER IF EXISTS "flow_accounts_outbox` + suffix + `"`
		if !slices.Contains(got.Create, drop) {
			t.Errorf("Create leaves the trigger of an older spec: it lacks %s", drop)
		}
		if !slices.Contains(got.Drop, drop) {
			t.Errorf("Drop leaves the trigger of an older spec: it lacks %s", drop)
		}
	}
}
