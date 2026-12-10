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
// the statements Migrate runs, exactly as every release wrote them.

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
	// name is the table's name after the prefix.
	name string
	// cols are the columns in their real order.
	cols []columnDef
	// key is a key of several columns, written after the columns; empty
	// when one column is declared primaryKey.
	key []string
	// indexes are the table's secondary indexes, named
	// <prefix><table>_<name>.
	indexes []indexDef
}

// columnDef is one column: its name, its type on the engine and its rule
// (notNull, nullable or primaryKey).
type columnDef struct {
	name, typ, rule string
}

// indexDef is one secondary index.
type indexDef struct {
	name   string
	cols   []string
	unique bool
	// mysqlPrefix is how much of a TEXT column MySQL indexes, by column;
	// InnoDB indexes only a prefix of TEXT.
	mysqlPrefix map[string]int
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
			name := q(s.prefix + t.name + "_" + ix.name)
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
