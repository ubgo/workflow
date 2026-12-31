package outbox

import (
	"errors"
	"math"
	"regexp"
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
	named := regexp.MustCompile(`CREATE TRIGGER ("app_accounts_[0-9a-f]{8}_outbox") .* EXECUTE FUNCTION ("app_accounts_[0-9a-f]{8}_outbox_[0-9a-f]{8}_fn"\(\))$`)
	names := named.FindStringSubmatch(pg.Create[len(pg.Create)-1])
	if names == nil {
		t.Fatalf("postgres trigger:\n%s", pg.Create[len(pg.Create)-1])
	}
	trg, fn := names[1], names[2]
	if len(pg.Create) != 4 || len(pg.Drop) != 2 {
		t.Fatalf("postgres: %d create and %d drop statements, want 4 and 2", len(pg.Create), len(pg.Drop))
	}
	for _, want := range []string{
		`INSERT INTO jobs.app_outboxes`,
		"CREATE OR REPLACE FUNCTION " + fn,
		`json_build_object('id', r."id", 'email', r."email", 'op', lower(TG_OP))`,
		`NULLIF(r."id"::text, '')`,
		"'account.changed'",
	} {
		if !strings.Contains(pg.Create[1], want) {
			t.Errorf("postgres function lacks %q:\n%s", want, pg.Create[1])
		}
	}
	want := "CREATE TRIGGER " + trg + ` AFTER INSERT OR DELETE ON "accounts" FOR EACH ROW EXECUTE FUNCTION ` + fn
	if pg.Create[3] != want {
		t.Errorf("postgres trigger:\n%s\nwant:\n%s", pg.Create[3], want)
	}

	lite, err := ChangeTrigger(sqlb.SQLiteDialect{}, spec)
	if err != nil {
		t.Fatal(err)
	}
	if len(lite.Create) != 6 || len(lite.Drop) != 3 {
		t.Fatalf("sqlite: %d create and %d drop statements, want 6 and 3", len(lite.Create), len(lite.Drop))
	}
	if !strings.Contains(lite.Create[4], "FOR EACH ROW BEGIN INSERT INTO flow_outboxes") || !strings.HasSuffix(lite.Create[4], "; END") ||
		!strings.Contains(lite.Create[4], `json_object('id', NEW."id", 'email', NEW."email", 'op', 'insert')`) {
		t.Errorf("sqlite insert trigger:\n%s", lite.Create[4])
	}
	if !strings.Contains(lite.Create[5], `json_object('id', OLD."id", 'email', OLD."email", 'op', 'delete')`) ||
		!strings.Contains(lite.Create[5], `NULLIF(CAST(OLD."id" AS TEXT), '')`) {
		t.Errorf("sqlite delete trigger does not read the old row:\n%s", lite.Create[5])
	}
}

// TestCreateDropsWhatAnOlderSpecMade: SQLite has a trigger for each operation, so
// one that a spec no longer has is dropped by name, by Create and by Drop.
func TestCreateDropsWhatAnOlderSpecMade(t *testing.T) {
	spec := validSpec()
	spec.Ops, spec.Name = []ChangeOp{OnInsert}, "accounts_changed" // it was OnInsert and OnUpdate
	got, err := ChangeTrigger(sqlb.SQLiteDialect{}, spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"_ins", "_upd", "_del"} {
		drop := `DROP TRIGGER IF EXISTS "accounts_changed` + suffix + `"`
		if !slices.Contains(got.Create, drop) {
			t.Errorf("Create leaves the trigger of an older spec: it lacks %s", drop)
		}
		if !slices.Contains(got.Drop, drop) {
			t.Errorf("Drop leaves the trigger of an older spec: it lacks %s", drop)
		}
	}
}

// TestTriggersOfTwoSpecsHaveTwoNames: a name that is made of a part of a spec would let the
// Create of one spec take away the trigger of another, or its function on Postgres, where
// only triggers belong to a table. Here two specs differ in one thing that is not a new
// version of the same trigger, or in how the letters fall on the prefix and the table.
func TestTriggersOfTwoSpecsHaveTwoNames(t *testing.T) {
	type made struct{ prefix, schema, table, name, flow string }
	long := strings.Repeat("t", 62)
	for what, two := range map[string][2]made{
		"another flow":                         {{"flow_", "", "sales", "", "ship"}, {"flow_", "", "sales", "", "refund"}},
		"another flow, a long table":           {{"flow_", "", long, "", "ship"}, {"flow_", "", long, "", "refund"}},
		"another long table":                   {{"flow_", "", long + "a", "", "ship"}, {"flow_", "", long + "b", "", "ship"}},
		"another table":                        {{"flow_", "", "sales", "", "ship"}, {"flow_", "", "users", "", "ship"}},
		"the same letters in prefix and table": {{"a_b_", "", "c", "", "ship"}, {"a_", "", "b_c", "", "ship"}},
	} {
		for _, d := range []sqlb.Dialect{sqlb.SQLiteDialect{}, sqlb.PostgresDialect{}} {
			var drops [2]string
			for i, m := range two {
				spec := TriggerSpec{Table: m.table, Ops: []ChangeOp{OnInsert}, Flow: m.flow, Columns: []string{"id"}}
				trg, err := ChangeTrigger(d, spec, WithTablePrefix(m.prefix))
				if err != nil {
					t.Fatalf("%s, %s: %v", what, sqlb.DialectName(d), err)
				}
				for _, q := range trg.Drop {
					name := strings.Split(q, `"`)[1]
					if len(name) > 63 {
						t.Errorf("%s: %s has %d bytes, and Postgres keeps 63", what, name, len(name))
					}
					drops[i] += name + " "
				}
			}
			for name := range strings.FieldsSeq(drops[0]) {
				if slices.Contains(strings.Fields(drops[1]), name) {
					t.Errorf("%s, on %s: both make %s", what, sqlb.DialectName(d), name)
				}
			}
		}
	}
	fn := func(table, name string) string {
		trg, err := ChangeTrigger(sqlb.PostgresDialect{}, TriggerSpec{Table: table, Name: name, Ops: []ChangeOp{OnInsert}, Flow: "ship", Columns: []string{"id"}})
		if err != nil {
			t.Fatal(err)
		}
		return trg.Drop[1]
	}
	if one, other := fn("sales", "changed"), fn("users", "changed"); one == other {
		t.Errorf("one Name on two tables shares a function on Postgres: %s", one)
	}
	if one, other := fn("b_c", "a"), fn("c", "a_b"); one == other {
		t.Errorf("two Names on two tables share a function: %s", one)
	}
}
