package outbox

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// ChangeOp is a kind of change a trigger fires on.
type ChangeOp string

// The changes a trigger can fire on.
const (
	OnInsert ChangeOp = "INSERT"
	OnUpdate ChangeOp = "UPDATE"
	OnDelete ChangeOp = "DELETE"
)

// suffix ends the name of a trigger on SQLite, where a trigger fires on one kind of
// change only.
func (op ChangeOp) suffix() string {
	switch op {
	case OnInsert:
		return "_ins"
	case OnUpdate:
		return "_upd"
	default:
		return "_del"
	}
}

// TriggerSpec says which changes of an app's table write an entry, and what is in
// it. Names are plain identifiers: letters, digits and _, at most 63.
type TriggerSpec struct {
	// Table is the app's table. Required.
	Table string
	// TableSchema is the Postgres schema of Table and of the trigger's
	// function; empty: the search_path decides. SQLite refuses it.
	TableSchema string
	// Ops are the changes to fire on, each once. Required.
	Ops []ChangeOp
	// Flow is the name of the flow to start. Required. Take it from the flow, as
	// ship.Name(), and do not write it as a text: an entry of a flow that no relay
	// has waits for ever, and nobody is told. A name that workflow.Define refuses is
	// refused here too.
	Flow string
	// Columns are the fields of the input, a JSON object, under their own
	// names: the row's new values, or the old ones on a delete. Required, at
	// most 50 with OpField. Each value is what the database makes of it in
	// JSON, and nobody checks here that the flow can read it. In Go, take
	//
	//	a boolean on SQLite                 as an int, 0 or 1
	//	a time on SQLite                    as a string, the text that was stored
	//	a timestamp on Postgres             as a string: it has no zone, which a time.Time needs
	//	a timestamptz on Postgres           as a time.Time
	//	a bytea on Postgres                 as a string, such as \x6869
	//	a column that may be NULL           as a pointer
	//
	// On SQLite leave out binary columns: JSON cannot hold them, and the app's
	// own statement would fail.
	Columns []string
	// OpField, when set, is one more field of the input: "insert", "update"
	// or "delete". No column in Columns may have the same name.
	OpField string
	// KeyColumn, when set, makes this column's value the run's key, kept after
	// the run ends: one run for each row. Use it with OnInsert alone. A later
	// change of the row has another input, so its start is refused
	// (workflow.ErrKeyConflict). A row where it is NULL or empty text gives a
	// run without such a key. Any other value must be a key as workflow.Key
	// takes it: 1 to 255 bytes of letters, digits, "/" and ". _ - : @ + =". No run
	// ever starts for a row with another text, such as one with a space: its entry
	// is dead at once, and WithOnDead hears of it. So take an id or a number, and
	// not a name that a person typed. On Postgres a value of more than 255
	// characters fails the app's own statement. KeyColumn empty: a run for each
	// change.
	KeyColumn string
	// Priority is the run's priority, any but math.MinInt.
	Priority int
	// Name is the trigger's name, at most 59 characters. Empty: one is made of the
	// prefix, Table and a hash that tells them and Flow from others
	// (flow_orders_c4364257_outbox), so two flows on one table get two triggers. SQLite
	// has a trigger for each change, with _ins, _upd or _del after the name.
	//
	// Two specs need two names, on whichever tables. Two that start the same flow for the
	// same table have the same one when it is empty, so give one of them a Name: Create
	// takes the second for a new version of the first, and replaces it. Before you change
	// Flow, Table or the prefix, run Drop of the old spec. Without it Create fails when you
	// gave a Name, since the trigger of that name is of another flow. When the name was made,
	// the old trigger stays and both fire.
	Name string
}

// TriggerSQL is the SQL of a trigger, for the app's migrations.
type TriggerSQL struct {
	// Create installs the trigger, or replaces the one of the same Name, also
	// one that fired on other Ops. Its first statement fails when that one starts
	// another flow, writes to another outbox or, on SQLite, is on another table: it is
	// not an older version of this one. Run the statements in
	// order, after Outbox.Migrate and in one transaction: a change made
	// between a DROP and its CREATE writes no entry. On SQLite begin with
	// BEGIN IMMEDIATE, or another connection can make a CREATE fail.
	Create []string
	// Drop removes what Create installed, now or for an older spec of this Name.
	Drop []string
}

// identPattern is a plain SQL identifier: with nothing else in a name, a name can never
// carry a statement of its own.
var identPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)

// maxTriggerColumns is how many fields the input may have: Postgres's json_build_object
// takes 100 arguments, two for each.
const maxTriggerColumns = 50

// maxTriggerName is the longest Name: the suffix of each trigger has to fit too.
const maxTriggerName = dbx.MaxName - len("_ins")

// ChangeTrigger is the SQL of a trigger that writes an entry for each change of a
// row, whoever makes it: another program, a migration, a person at a prompt. The
// entry commits or rolls back with the change, and a relay starts spec.Flow for it.
// It only writes text, for dialect d and opts (WithTablePrefix, WithSchema).
// Postgres 13 or later. A spec it cannot use is ErrInvalid.
//
// The trigger is part of the statement that changes the row: when it fails, so does
// that statement. On Postgres it runs with the rights of whoever changes the row, so
// each role that may change the table needs INSERT on the outbox table, and USAGE on
// the sequence of its column seq. The outbox table is looked for in the schema of
// WithSchema, else in the schemas that the search_path of the session stood for when it
// ran Create, "$user" among them.
//
// On Postgres the entry takes a number from the sequence of the outbox table, so lastval()
// in the writer's session gives that one afterwards. A program that asks for the id of its
// new row has to use RETURNING or currval.
//
// Nothing compares the input with what the flow reads, as Outbox.Write does. An entry
// whose input the flow cannot read is tried again and again, and never starts a run.
// So change a row in a test and let a relay deliver it (Relay.Flush); see
// TriggerSpec.Columns for the types.
//
// An update that sets a column to the value it has is a change too. Not every change
// fires a trigger: TRUNCATE on Postgres fires none, and the row that INSERT OR REPLACE
// takes away on SQLite counts as deleted only under PRAGMA recursive_triggers.
func ChangeTrigger(d sqlb.Dialect, spec TriggerSpec, opts ...Option) (TriggerSQL, error) {
	o, err := build(nil, d, opts)
	if err != nil {
		return TriggerSQL{}, err
	}
	if err := o.checkTrigger(&spec); err != nil {
		return TriggerSQL{}, err
	}
	if o.base.PG() {
		return o.pgTrigger(spec), nil
	}
	return o.sqliteTrigger(spec), nil
}

// checkTrigger refuses a spec that cannot be used, and gives it a Name when it has none.
func (o *Outbox) checkTrigger(spec *TriggerSpec) error {
	if err := ident("Table", spec.Table); err != nil {
		return err
	}
	if spec.TableSchema != "" {
		if !o.base.PG() {
			return invalid("TableSchema is for Postgres; a SQLite trigger lives beside its table")
		}
		if err := ident("TableSchema", spec.TableSchema); err != nil {
			return err
		}
	}
	if err := hostkit.CheckFlowName(spec.Flow); err != nil { // such a name has no quote and no backslash, so it may stand in SQL
		return invalid("Flow: %w", err)
	}
	if err := hostkit.CheckPriority(spec.Priority); err != nil {
		return invalid("Priority: %w", err)
	}
	if len(spec.Ops) == 0 {
		return invalid("no operation: set Ops to OnInsert, OnUpdate and/or OnDelete")
	}
	seenOp := map[ChangeOp]bool{}
	for _, op := range spec.Ops {
		if op != OnInsert && op != OnUpdate && op != OnDelete {
			return invalid("unknown operation %q", op)
		}
		if seenOp[op] {
			return invalid("operation %s given twice", op)
		}
		seenOp[op] = true
	}
	if err := spec.checkInput(); err != nil {
		return err
	}
	if spec.Name == "" {
		hash := "_" + dbx.ShortHash(o.base.Schema, o.base.Prefix, spec.TableSchema, spec.Table, spec.Flow) + "_outbox"
		start := o.base.Prefix + spec.Table
		spec.Name = start[:min(len(start), maxTriggerName-len(hash))] + hash
	}
	if err := ident("Name", spec.Name); err != nil {
		return err
	}
	if len(spec.Name) > maxTriggerName {
		return invalid("trigger name %q is too long for its suffix; set a Name of at most %d characters", spec.Name, maxTriggerName)
	}
	return nil
}

// checkInput refuses columns that cannot make an input or a key.
func (spec *TriggerSpec) checkInput() error {
	n := len(spec.Columns)
	if spec.OpField != "" {
		n++
	}
	if len(spec.Columns) == 0 || n > maxTriggerColumns {
		return invalid("%d input fields; give 1 to %d (Columns plus OpField)", n, maxTriggerColumns)
	}
	seenCol := map[string]bool{}
	for _, col := range spec.Columns {
		if err := ident("column", col); err != nil {
			return err
		}
		if seenCol[col] {
			return invalid("column %q given twice", col)
		}
		seenCol[col] = true
	}
	if spec.OpField != "" {
		if err := ident("OpField", spec.OpField); err != nil {
			return err
		}
		if seenCol[spec.OpField] {
			return invalid("OpField %q is also a column", spec.OpField)
		}
	}
	if spec.KeyColumn != "" {
		if err := ident("KeyColumn", spec.KeyColumn); err != nil {
			return err
		}
	}
	return nil
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: outbox.ChangeTrigger: "+format, append([]any{ErrInvalid}, args...)...)
}

// ident refuses a name that is no plain identifier.
func ident(what, v string) error {
	if !identPattern.MatchString(v) {
		return invalid("%s %q is not a plain identifier ([A-Za-z_][A-Za-z0-9_]*, at most 63 characters)", what, v)
	}
	return nil
}

// insertColumns are the columns a trigger writes, in the order of triggerInsert.
const insertColumns = "id, flow, version, input, run_key, keep_key, run_at, queue, priority, labels, " +
	"status, attempts, due, lease_until, created_at"

// triggerInsert is the INSERT a trigger runs. id, input and key are SQL: a new
// entry ID, the input as JSON, and the run's key or NULL.
// The entry is due from now on, as one of Write is, so a relay takes both in the order
// they were written.
func (o *Outbox) triggerInsert(spec TriggerSpec, id, input, key string) string {
	now := o.base.NowNanos() // as a relay reads it, so no entry is due a moment later
	return "INSERT INTO " + o.base.Name(tableStem) + " (" + insertColumns + ") VALUES (" +
		id + ", '" + spec.Flow + "', 0, " + input + ", " +
		key + ", 1, 0, '', " + strconv.Itoa(spec.Priority) + ", '{}', " +
		"'" + statusPending + "', 0, " + now + ", 0, " + now + ")"
}

// isOther is the SQL condition that the trigger whose code is in the column code was not
// written for this flow and this outbox.
func (o *Outbox) isOther(spec TriggerSpec, position func(text string) string) string {
	return position("INSERT INTO "+o.base.Name(tableStem)+" (") + " = 0 OR " + position("''"+spec.Flow+"'', 0, ") + " = 0"
}

// whyRefused ends the error of a Create that would replace the trigger of another spec.
const whyRefused = " has this Name and is of another flow, outbox or table: run Drop of its spec first, or give this one another Name"

// jsonPairs are the arguments of the function that builds the JSON of the input: each
// column's name and its value in row (NEW, OLD or r), then OpField and op.
func (o *Outbox) jsonPairs(spec TriggerSpec, row, op string) string {
	parts := make([]string, 0, 2*len(spec.Columns)+2)
	for _, col := range spec.Columns {
		parts = append(parts, "'"+col+"'", row+"."+o.base.Dialect.QuoteIdent(col))
	}
	if spec.OpField != "" {
		parts = append(parts, "'"+spec.OpField+"'", op)
	}
	return strings.Join(parts, ", ")
}

// pgTrigger is the trigger on Postgres: one function, and one trigger for all changes
// that calls it.
func (o *Outbox) pgTrigger(spec TriggerSpec) TriggerSQL {
	qual := func(name string) string {
		if spec.TableSchema == "" {
			return o.base.Dialect.QuoteIdent(name)
		}
		return o.base.Dialect.QuoteIdent(spec.TableSchema) + "." + o.base.Dialect.QuoteIdent(name)
	}
	table, trg := qual(spec.Table), o.base.Dialect.QuoteIdent(spec.Name)
	// A trigger belongs to its table, so two tables may have one of the same name. A
	// function belongs to the schema: with the table in its name each has its own.
	fnEnd := "_" + dbx.ShortHash(spec.Name, spec.Table) + "_fn"
	fn := qual(spec.Name[:min(len(spec.Name), dbx.MaxName-len(fnEnd))] + fnEnd)
	key := "NULL"
	if spec.KeyColumn != "" {
		key = "NULLIF(r." + o.base.Dialect.QuoteIdent(spec.KeyColumn) + "::text, '')"
	}
	input := "convert_to(json_build_object(" + o.jsonPairs(spec, "r", "lower(TG_OP)") + ")::text, 'UTF8')"
	insert := o.triggerInsert(spec, "'obx_' || replace(gen_random_uuid()::text, '-', '')", input, key)
	body := "CREATE OR REPLACE FUNCTION " + fn + "() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $ubgo_outbox$\n" +
		"DECLARE r record;\nBEGIN\n" +
		"\tIF TG_OP = 'DELETE' THEN r := OLD; ELSE r := NEW; END IF;\n" +
		"\t" + insert + ";\n" +
		"\tRETURN NULL;\nEND\n$ubgo_outbox$"
	check := "DO $ubgo_outbox$\nBEGIN\n\tIF EXISTS (SELECT 1 FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid\n" +
		"\t\tWHERE t.tgrelid = '" + table + "'::regclass AND t.tgname = '" + spec.Name + "' AND (" +
		o.isOther(spec, func(text string) string { return "position('" + text + "' IN p.prosrc)" }) + ")) THEN\n" +
		"\t\tRAISE EXCEPTION 'trigger " + spec.Name + whyRefused + "';\n\tEND IF;\nEND\n$ubgo_outbox$"
	// What FROM CURRENT saves is the text of the setting, and a "$user" in it is the schema
	// of whoever changes a row. So the function gets the schemas it stands for now.
	path := "DO $ubgo_outbox$\nBEGIN\n\tEXECUTE 'ALTER FUNCTION " + strings.ReplaceAll(fn, "'", "''") + "() SET search_path = ' ||\n" +
		"\t\tcoalesce((SELECT string_agg(quote_ident(s), ', ' ORDER BY i) FROM unnest(current_schemas(false)) WITH ORDINALITY AS p(s, i)), 'pg_catalog');\n" +
		"END\n$ubgo_outbox$"
	ops := make([]string, len(spec.Ops))
	for i, op := range spec.Ops {
		ops[i] = string(op)
	}
	return TriggerSQL{
		Create: []string{
			check,
			body,
			path,
			"DROP TRIGGER IF EXISTS " + trg + " ON " + table,
			"CREATE TRIGGER " + trg + " AFTER " + strings.Join(ops, " OR ") + " ON " + table + " FOR EACH ROW EXECUTE FUNCTION " + fn + "()",
		},
		Drop: []string{
			"DROP TRIGGER IF EXISTS " + trg + " ON " + table,
			"DROP FUNCTION IF EXISTS " + fn + "()",
		},
	}
}

// sqliteTrigger is the trigger on SQLite: one for each kind of change. The drops name
// all three kinds, since an older spec may have had another.
func (o *Outbox) sqliteTrigger(spec TriggerSpec) TriggerSQL {
	var out TriggerSQL
	table := o.base.Dialect.QuoteIdent(spec.Table)
	trigger := func(op ChangeOp) string { return o.base.Dialect.QuoteIdent(spec.Name + op.suffix()) }
	for _, op := range []ChangeOp{OnInsert, OnUpdate, OnDelete} {
		out.Drop = append(out.Drop, "DROP TRIGGER IF EXISTS "+trigger(op))
	}
	// Only a trigger may RAISE here, so the error is one of json_extract: it prints a path that
	// is none. No row, no error.
	out.Create = append(out.Create, "SELECT json_extract('{}', 'trigger ' || name || '"+whyRefused+"') FROM sqlite_master "+
		"WHERE type = 'trigger' AND name COLLATE NOCASE IN ('"+spec.Name+"_ins', '"+spec.Name+"_upd', '"+spec.Name+"_del') "+
		"AND (tbl_name <> '"+spec.Table+"' COLLATE NOCASE OR "+
		o.isOther(spec, func(text string) string { return "instr(sql, '" + text + "')" })+")")
	out.Create = append(out.Create, out.Drop...)
	for _, op := range spec.Ops {
		row := "NEW"
		if op == OnDelete {
			row = "OLD"
		}
		key := "NULL"
		if spec.KeyColumn != "" {
			key = "NULLIF(CAST(" + row + "." + o.base.Dialect.QuoteIdent(spec.KeyColumn) + " AS TEXT), '')"
		}
		input := "json_object(" + o.jsonPairs(spec, row, "'"+strings.ToLower(string(op))+"'") + ")"
		insert := o.triggerInsert(spec, "'obx_' || lower(hex(randomblob(16)))", input, key)
		out.Create = append(out.Create,
			"CREATE TRIGGER "+trigger(op)+" AFTER "+string(op)+" ON "+table+" FOR EACH ROW BEGIN "+insert+"; END")
	}
	return out
}
