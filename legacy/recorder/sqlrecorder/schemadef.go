package sqlrecorder

import (
	"strconv"
	"strings"
)

// The tables, declared one per file: table_<name>.go holds a comment saying
// what one row is, the columns one per line in their real order with the
// engine's type (Dialect.idType and its width, textType, blobType, intType)
// and nullability, the key, and each index with the query it serves. The
// names in those comments are the default prefix's (wf_rec_);
// WithTablePrefix changes the prefix only. render turns a declaration into
// the statements Migrate runs.
//
// Names follow one naming convention: a table is the snake_case plural of
// its type (WfRecRun is wf_rec_runs), an index the type in lower case and
// its columns (wfrecrun_status_enqueued_at), and a one-column unique index
// <table>_<column>_key on Postgres and SQLite and the column's own name on
// MySQL. The prefix's words are part of the type.

// The nullability and key of a column, as written after its type.
const (
	// notNull is a column that always holds a value.
	notNull = "NOT NULL"
	// nullable is a column that may hold NULL.
	nullable = "NULL"
	// primaryKey is the table's one-column key.
	primaryKey = "NOT NULL PRIMARY KEY"
)

// tableDef is one declared table.
type tableDef struct {
	// name is the table's name after the prefix: the snake_case plural of
	// typ.
	name string
	// typ is the table's type without the prefix's words (Run for
	// wf_rec_runs); index names start with the whole type in lower case.
	typ string
	// was is the name the table had before the naming convention (SchemaVersion 1),
	// or empty when it kept it.
	was string
	// cols are the columns in their real order.
	cols []columnDef
	// key is a key of several columns, written after the columns; empty
	// when one column is declared primaryKey.
	key []string
	// indexes are the table's secondary indexes, named by the naming convention
	// (indexName).
	indexes []indexDef
}

// columnDef is one column: its name, its type on the engine and its rule
// (notNull, nullable or primaryKey).
type columnDef struct {
	name, typ, rule string
}

// indexDef is one secondary index.
type indexDef struct {
	cols   []string
	unique bool
	// was is the suffix the index had before the naming convention, when it was
	// named <prefix><table>_<suffix>.
	was string
	// mysqlPrefix is how much of a TEXT column MySQL indexes, by column;
	// InnoDB indexes only a prefix of TEXT.
	mysqlPrefix map[string]int
}

// formerly is ix with the suffix it had before the naming convention.
func (ix indexDef) formerly(suffix string) indexDef {
	ix.was = suffix
	return ix
}

// indexName is the convention's name for index ix of t: a one-column unique index is a
// unique field, <table>_<column>_key (the column alone on MySQL); any other
// is the type in lower case under the prefix's words, then the columns,
// joined by "_".
func (s *Store) indexName(t tableDef, ix indexDef) string {
	if ix.unique && len(ix.cols) == 1 {
		if s.d == MySQL {
			return ix.cols[0]
		}
		return s.prefix + t.name + "_" + ix.cols[0] + "_key"
	}
	return strings.ReplaceAll(s.prefix, "_", "") + strings.ToLower(t.typ) + "_" + strings.Join(ix.cols, "_")
}

// formerIndexName is the name every release before the naming convention gave index
// ix of t: <prefix><former table>_<suffix>.
func (s *Store) formerIndexName(t tableDef, ix indexDef) string {
	return s.prefix + t.formerName() + "_" + ix.was
}

// formerName is the table's name before the naming convention.
func (t tableDef) formerName() string {
	if t.was != "" {
		return t.was
	}
	return t.name
}

// render is the statements that create tables, each idempotent (IF NOT
// EXISTS), so a Migrate that died half way runs again cleanly: every
// CREATE TABLE in order, then every index in order. MySQL declares its
// indexes inside CREATE TABLE because it has no CREATE INDEX IF NOT EXISTS.
func (s *Store) render(tables []tableDef) []string {
	d := s.d
	q := d.quote
	cols := func(ix indexDef) string {
		parts := make([]string, len(ix.cols))
		for i, c := range ix.cols {
			parts[i] = q(c)
			if n, ok := ix.mysqlPrefix[c]; ok && d == MySQL {
				parts[i] += "(" + strconv.Itoa(n) + ")"
			}
		}
		return strings.Join(parts, ", ")
	}
	kind := func(ix indexDef) string {
		if ix.unique {
			return "UNIQUE INDEX"
		}
		return "INDEX"
	}
	suffix := ""
	if d == MySQL {
		suffix = " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
	}
	var out, indexes []string
	for _, t := range tables {
		defs := make([]string, 0, len(t.cols)+1+len(t.indexes))
		for _, c := range t.cols {
			defs = append(defs, q(c.name)+" "+c.typ+" "+c.rule)
		}
		if len(t.key) > 0 {
			keys := make([]string, len(t.key))
			for i, k := range t.key {
				keys[i] = q(k)
			}
			defs = append(defs, "PRIMARY KEY ("+strings.Join(keys, ", ")+")")
		}
		for _, ix := range t.indexes {
			name := q(s.indexName(t, ix))
			if d == MySQL {
				defs = append(defs, kind(ix)+" "+name+" ("+cols(ix)+")")
				continue
			}
			indexes = append(indexes, "CREATE "+kind(ix)+" IF NOT EXISTS "+name+" ON "+s.table(t.name)+" ("+cols(ix)+")")
		}
		out = append(out, "CREATE TABLE IF NOT EXISTS "+s.table(t.name)+" (\n  "+strings.Join(defs, ",\n  ")+"\n)"+suffix)
	}
	return append(out, indexes...)
}
