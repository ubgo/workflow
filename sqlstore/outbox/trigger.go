package outbox

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/ubgo/sqlb"
)

// ChangeOp is a row change a trigger fires on.
type ChangeOp string

// The row changes ChangeTrigger can fire on.
const (
	OnInsert ChangeOp = "INSERT"
	OnUpdate ChangeOp = "UPDATE"
	OnDelete ChangeOp = "DELETE"
)

// suffix is the per-operation suffix of a trigger's name on SQLite, which
// takes one operation per trigger.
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

// TriggerSpec describes a row trigger on an app table that writes an
// outbox entry for every change it fires on, so a relay starts a run for it
// after the change commits: a change made by any program, a migration or a
// person at a SQL prompt, not only by Go code that calls Write.
type TriggerSpec struct {
	// Table is the app table the trigger watches. Required.
	Table string
	// TableSchema is the Postgres schema holding Table (and the trigger
	// function); empty uses the search_path. Refused on SQLite.
	TableSchema string
	// Ops are the changes the trigger fires on, each at most once.
	// Required.
	Ops []ChangeOp
	// Flow is the flow's name. Required. It is written into the SQL as a
	// string literal, so it is limited to letters, digits and _ . : / @ -
	// (1 to 191 characters).
	Flow string
	// Columns are copied into the input, a JSON object with one field per
	// column under the column's name: the new row's values on insert and
	// update, the old row's on delete. Required, 1 to 50 (Postgres's
	// json_build_object takes 100 arguments). SQLite's json_object refuses
	// a binary column at change time, failing the app's statement: leave it
	// out.
	Columns []string
	// OpField, when set, adds the change to the input under this name:
	// "insert", "update" or "delete". A plain identifier, not one of
	// Columns.
	OpField string
	// KeyColumn, when set, makes the column's value (as text) the run's
	// key, kept for good: one run per row, ever. It suits an OnInsert
	// trigger: a later change of the row has another input, so its start
	// is a key conflict, retried and then dead. Empty: every change gets
	// its own run, keyed by the entry's ID.
	KeyColumn string
	// Priority is the run's priority.
	Priority int
	// Name is the trigger's name. The default is the outbox's table prefix,
	// Table and "_outbox" (flow_orders_outbox). On SQLite it gets a suffix
	// per operation (_ins, _upd, _del); on Postgres the function is Name
	// plus "_fn". A plain identifier of at most 59 characters.
	Name string
}

// TriggerSQL is a change trigger as SQL text.
type TriggerSQL struct {
	// Create installs the trigger, in order. Running it again replaces the
	// trigger (each CREATE follows a DROP ... IF EXISTS; the Postgres
	// function is CREATE OR REPLACE), so it is safe in a migration that may
	// run again. Apply it after the outbox table exists, and in one
	// transaction, on SQLite begun with BEGIN IMMEDIATE: between a DROP and
	// its CREATE no change is written down, and on SQLite the CREATE can be
	// refused, by another connection of a pool that still knows the dropped
	// trigger or by a write that came between the two.
	Create []string
	// Drop removes what Create installed.
	Drop []string
}

// identPattern is a plain SQL identifier, so a quoted name can never carry
// another statement.
var identPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)

// flowLiteral is what a flow name may hold to be written as a string
// literal: no quote and no backslash.
var flowLiteral = regexp.MustCompile(`^[A-Za-z0-9_.:/@-]{1,191}$`)

// maxTriggerColumns bounds Columns plus OpField: json_build_object takes at
// most 100 arguments.
const maxTriggerColumns = 50

// maxTriggerName is Postgres's identifier limit.
const maxTriggerName = 63

// ChangeTrigger returns the SQL that installs a row trigger on spec.Table
// writing an outbox entry for each change in spec.Ops, for dialect d
// (Postgres or SQLite) and the table options among opts (WithTablePrefix,
// WithSchema). It renders text only and touches no database.
//
// The entry is what Write keeps for spec.Flow with the JSON object of
// spec.Columns as input, spec.Priority, spec.KeyColumn's value as the key
// when set, no labels and no due time, due at once. Its ID is "obx_" and 32
// random hex digits, made by the database (Postgres 13's gen_random_uuid,
// SQLite's randomblob), and it is written inside the statement that changed
// the row, so it commits or rolls back with it. Its version is 0: the relay
// starts its Route's version.
//
// Every name is checked before it reaches the SQL; anything else is
// refused with ErrInvalid.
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

// checkTrigger validates spec and fills in its default Name.
func (o *Outbox) checkTrigger(spec *TriggerSpec) error {
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: outbox.ChangeTrigger: "+format, append([]any{ErrInvalid}, args...)...)
	}
	ident := func(what, v string) error {
		if !identPattern.MatchString(v) {
			return invalid("%s %q is not a plain identifier ([A-Za-z_][A-Za-z0-9_]*, at most 63 characters)", what, v)
		}
		return nil
	}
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
	if !flowLiteral.MatchString(spec.Flow) {
		return invalid("Flow %q must match %s to be written as a SQL literal", spec.Flow, flowLiteral)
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
	if spec.Name == "" {
		spec.Name = o.base.Prefix + spec.Table + "_outbox"
	}
	if err := ident("Name", spec.Name); err != nil {
		return err
	}
	if longest := maxTriggerName - len(OnInsert.suffix()); len(spec.Name) > longest {
		return invalid("trigger name %q is too long for its suffix; set a Name of at most %d characters", spec.Name, longest)
	}
	return nil
}

// insertColumns is the column list every trigger writes, in the order
// triggerInsert renders its values.
const insertColumns = "id, flow, version, input, run_key, keep_key, run_at, queue, priority, labels, " +
	"status, attempts, due, lease_until, created_at"

// triggerInsert is the INSERT a trigger runs: id and now are the engine's
// expressions for a new entry ID and the current Unix nanoseconds, input and
// key the row's input and key (NULL: none).
func (o *Outbox) triggerInsert(spec TriggerSpec, id, input, key, now string) string {
	return "INSERT INTO " + o.base.Name(tableStem) + " (" + insertColumns + ") VALUES (" +
		id + ", '" + spec.Flow + "', 0, " + input + ", " +
		key + ", 1, 0, '', " + strconv.Itoa(spec.Priority) + ", '{}', " +
		"'" + statusPending + "', 0, 0, 0, " + now + ")"
}

// jsonPairs renders the key/value arguments of a JSON object builder: each
// column's name and the row's value (row is NEW, OLD or r), then the
// operation under OpField.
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

// pgTrigger is the Postgres form: one plpgsql function that reads OLD on a
// delete and NEW otherwise, and one trigger for every operation chosen.
func (o *Outbox) pgTrigger(spec TriggerSpec) TriggerSQL {
	qual := func(name string) string {
		if spec.TableSchema == "" {
			return o.base.Dialect.QuoteIdent(name)
		}
		return o.base.Dialect.QuoteIdent(spec.TableSchema) + "." + o.base.Dialect.QuoteIdent(name)
	}
	table, fn, trg := qual(spec.Table), qual(spec.Name+"_fn"), o.base.Dialect.QuoteIdent(spec.Name)
	key := "NULL"
	if spec.KeyColumn != "" {
		key = "r." + o.base.Dialect.QuoteIdent(spec.KeyColumn) + "::text"
	}
	input := "convert_to(json_build_object(" + o.jsonPairs(spec, "r", "lower(TG_OP)") + ")::text, 'UTF8')"
	insert := o.triggerInsert(spec, "'obx_' || replace(gen_random_uuid()::text, '-', '')", input, key,
		"(extract(epoch from clock_timestamp()) * 1000000000)::bigint")
	body := "CREATE OR REPLACE FUNCTION " + fn + "() RETURNS trigger LANGUAGE plpgsql AS $ubgo_outbox$\n" +
		"DECLARE r record;\nBEGIN\n" +
		"\tIF TG_OP = 'DELETE' THEN r := OLD; ELSE r := NEW; END IF;\n" +
		"\t" + insert + ";\n" +
		"\tRETURN NULL;\nEND\n$ubgo_outbox$"
	ops := make([]string, len(spec.Ops))
	for i, op := range spec.Ops {
		ops[i] = string(op)
	}
	return TriggerSQL{
		Create: []string{
			body,
			"DROP TRIGGER IF EXISTS " + trg + " ON " + table,
			"CREATE TRIGGER " + trg + " AFTER " + strings.Join(ops, " OR ") + " ON " + table + " FOR EACH ROW EXECUTE FUNCTION " + fn + "()",
		},
		Drop: []string{
			"DROP TRIGGER IF EXISTS " + trg + " ON " + table,
			"DROP FUNCTION IF EXISTS " + fn + "()",
		},
	}
}

// sqliteTrigger is the SQLite form: one trigger per operation, whose body
// is the one INSERT.
func (o *Outbox) sqliteTrigger(spec TriggerSpec) TriggerSQL {
	var out TriggerSQL
	table := o.base.Dialect.QuoteIdent(spec.Table)
	for _, op := range spec.Ops {
		row := "NEW"
		if op == OnDelete {
			row = "OLD"
		}
		key := "NULL"
		if spec.KeyColumn != "" {
			key = "CAST(" + row + "." + o.base.Dialect.QuoteIdent(spec.KeyColumn) + " AS TEXT)"
		}
		input := "json_object(" + o.jsonPairs(spec, row, "'"+strings.ToLower(string(op))+"'") + ")"
		insert := o.triggerInsert(spec, "'obx_' || lower(hex(randomblob(16)))", input, key,
			"CAST((julianday('now') - 2440587.5) * 86400000000000 AS INTEGER)")
		trg := o.base.Dialect.QuoteIdent(spec.Name + op.suffix())
		out.Create = append(out.Create,
			"DROP TRIGGER IF EXISTS "+trg,
			"CREATE TRIGGER "+trg+" AFTER "+string(op)+" ON "+table+" FOR EACH ROW BEGIN "+insert+"; END")
		out.Drop = append(out.Drop, "DROP TRIGGER IF EXISTS "+trg)
	}
	return out
}
