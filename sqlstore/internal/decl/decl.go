// Package decl turns sqlstore's table declarations into the CREATE TABLE
// builders contrib/migrate's auto mode compares with the live database. It
// is shared by sqlstore and its outbox, whose tables are written the same
// way, in the same few column kinds.
package decl

import (
	"strings"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/ddl"
	"github.com/ubgo/sqlb/mysql"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
)

// Kind is one of the few column kinds the tables use; Type spells it for
// an engine.
type Kind uint8

// The column kinds.
const (
	ID    Kind = iota + 1 // a generated id (run, step, schedule, lease token)
	Name                  // an indexed short text: workflow, step, event name or key
	Short                 // a closed-set status word
	Blob                  // payloads and step outputs, any size
	Text                  // labels (JSON) and error messages, unindexed
	Int                   // 64-bit integer: Unix nanoseconds, counters, flags
	Float                 // 64-bit IEEE float: a bucket's level
)

// Column is one declared column. Serial marks the auto-numbered 64-bit
// primary key (bigserial, pg.BigSerial; INTEGER PRIMARY KEY AUTOINCREMENT;
// AUTO_INCREMENT); a table has at most one and then no other key.
type Column struct {
	Name     string
	Kind     Kind
	Nullable bool
	Serial   bool
}

// Col is a NOT NULL column.
func Col(name string, k Kind) Column { return Column{Name: name, Kind: k} }

// Null is a nullable column.
func Null(name string, k Kind) Column { return Column{Name: name, Kind: k, Nullable: true} }

// Serial is the auto-numbered key.
func Serial(name string) Column { return Column{Name: name, Kind: Int, Serial: true} }

// Index is one secondary index, named by the naming convention: the table's
// type in lower case under the prefix, then its columns (Builder.IndexName).
type Index struct {
	Cols []string
}

// Ix is an Index over cols.
func Ix(cols ...string) Index { return Index{Cols: cols} }

// Keys is a primary key or unique column list.
func Keys(cols ...string) []string { return cols }

// Table is one declared table under its stem (the name without the
// prefix).
type Table struct {
	// Stem is the table's name after the prefix: the snake_case plural of
	// Type (wf_ + run_exts for WfRunExt).
	Stem string
	// Type is the table's type without the prefix's words (RunExt for
	// wf_run_exts). Every index name starts with the whole type in lower
	// case, prefix included (wfrunext_queue).
	Type string
	Cols []Column
	// Key is the primary key, unless a column is Serial.
	Key []string
	// Uniques are the unique keys. A one-column key is named
	// <table>_<column>_key on Postgres and SQLite (UniqueName) and after its
	// column on MySQL, where it is declared unnamed so MySQL names it so. A
	// key of several columns is named as an index (IndexName) and kept a
	// UNIQUE constraint on Postgres and MySQL.
	Uniques [][]string
	Indexes []Index
}

// Type is kind k's spelling on engine, as each engine's catalogue prints
// it, so a live database compares equal to the declaration. Times are
// BIGINT Unix nanoseconds on every engine, and MySQL tables use utf8mb4_bin
// (MySQLTableOptions), so names and keys compare byte for byte.
func Type(engine string, k Kind) string {
	switch engine {
	case sqlb.DialectPostgres:
		return [...]string{ID: "VARCHAR(64)", Name: "VARCHAR(191)", Short: "VARCHAR(16)", Blob: "BYTEA", Text: "TEXT", Int: "BIGINT", Float: "DOUBLE PRECISION"}[k]
	case sqlb.DialectMySQL:
		return [...]string{ID: "varchar(64)", Name: "varchar(191)", Short: "varchar(16)", Blob: "longblob", Text: "longtext", Int: "bigint", Float: "double"}[k]
	}
	return [...]string{ID: "TEXT", Name: "TEXT", Short: "TEXT", Blob: "BLOB", Text: "TEXT", Int: "INTEGER", Float: "REAL"}[k]
}

// MySQLTableOptions ends every MySQL CREATE TABLE. utf8mb4_bin: names and
// keys compare byte for byte, so the event key "Order-1" never matches
// "order-1" the way MySQL's default collation would.
const MySQLTableOptions = "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"

// Builder builds declarations for one engine, table prefix and schema.
type Builder struct {
	// Engine is sqlb.DialectName of the dialect.
	Engine string
	// Schema is the Postgres schema the tables live in, or empty.
	Schema string
	// Prefix starts every table and index name.
	Prefix string
}

// Table is stem's table: prefixed, and in the schema when one is set.
func (b Builder) Table(stem string) sqlb.Table {
	return sqlb.Table{Schema: b.Schema, Name: b.Prefix + stem}
}

// spec is c's column definition on table t.
func (b Builder) spec(c Column, t sqlb.Table) ddl.ColumnSpec {
	typ := Type(b.Engine, c.Kind)
	switch c.Kind {
	case Int:
		if c.Serial && b.Engine == sqlb.DialectPostgres {
			// bigserial, as every release created these keys: the column,
			// its owned sequence and its nextval default in one word.
			return ddl.Column(sqlb.Col[int64](t, c.Name)).As(pg.BigSerial[int64]())
		}
		return nullability(ddl.Column(sqlb.Col[int64](t, c.Name)).As(ddl.RawType[int64](typ)), c.Nullable && !c.Serial)
	case Float:
		return nullability(ddl.Column(sqlb.Col[float64](t, c.Name)).As(ddl.RawType[float64](typ)), c.Nullable)
	case Blob:
		return nullability(ddl.Column(sqlb.Col[[]byte](t, c.Name)).As(ddl.RawType[[]byte](typ)), c.Nullable)
	}
	return nullability(ddl.Column(sqlb.Col[string](t, c.Name)).As(ddl.RawType[string](typ)), c.Nullable)
}

// nullability sets a definition's NULL rule explicitly.
func nullability[T any](d ddl.ColumnDef[T], nullable bool) ddl.ColumnDef[T] {
	if nullable {
		return d.Nullable()
	}
	return d.NotNull()
}

// colRefs names columns of t for a key or an index.
func colRefs(t sqlb.Table, names []string) []ddl.ColumnRef {
	out := make([]ddl.ColumnRef, len(names))
	for i, n := range names {
		out[i] = sqlb.Col[string](t, n)
	}
	return out
}

// UniqueName is the name Postgres gives an unnamed UNIQUE over cols of the
// table named table, <table>_<columns>_key, which is also the convention's
// name for a one-column unique key on Postgres and SQLite. SQLite keeps an unnamed key
// as sqlite_autoindex_<table>_<n>, which a unique index over the same
// columns is matched to, so it is declared under this name too; MySQL's is
// declared unnamed (mysql.UnnamedUnique) and MySQL names it after its first
// column.
func UniqueName(table string, cols []string) string {
	return table + "_" + strings.Join(cols, "_") + "_key"
}

// typeBase is the start of every index name of t: the type in lower case,
// the prefix's words and the table's type joined (wfrunext for WfRunExt).
func (b Builder) typeBase(t Table) string {
	return strings.ReplaceAll(b.Prefix, "_", "") + strings.ToLower(t.Type)
}

// IndexName is the convention's name for an index of t over cols: the type in lower
// case and the columns, joined by "_" (wfrun_status_workflow).
func (b Builder) IndexName(t Table, cols []string) string {
	return b.typeBase(t) + "_" + strings.Join(cols, "_")
}

// index is ix as the engine's CREATE INDEX on st, unique when unique.
func (b Builder) index(st sqlb.Table, name string, cols []string, unique bool) migrate.NamedIndex {
	r := colRefs(st, cols)
	switch b.Engine {
	case sqlb.DialectPostgres:
		q := pg.CreateIndex(pg.Index{Name: name}, st)
		if unique {
			q = q.Unique()
		}
		return q.OnColumns(r[0], r[1:]...)
	case sqlb.DialectMySQL:
		q := mysql.CreateIndex(mysql.Index{Name: name}, st)
		if unique {
			q = q.Unique()
		}
		return q.OnColumns(r[0], r[1:]...)
	}
	q := sqlite.CreateIndex(sqlite.Index{Name: name}, st)
	if unique {
		q = q.Unique()
	}
	return q.OnColumns(r[0], r[1:]...)
}

// Build is t's CREATE TABLE builder.
func (b Builder) Build(t Table) migrate.Table {
	st := b.Table(t.Stem)
	specs := make([]ddl.ColumnSpec, 0, len(t.Cols))
	serial := ""
	for _, c := range t.Cols {
		specs = append(specs, b.spec(c, st))
		if c.Serial {
			serial = c.Name
		}
	}
	key := t.Key
	if serial != "" {
		key = []string{serial}
	}
	pk := colRefs(st, key)
	switch b.Engine {
	case sqlb.DialectPostgres:
		cls := []pg.TableClause{pg.PrimaryKey(pk[0], pk[1:]...)}
		for _, u := range t.Uniques {
			r := colRefs(st, u)
			cls = append(cls, pg.Unique(pg.TableConstraint{Table: st, Name: b.uniqueName(t, u)}, r[0], r[1:]...))
		}
		ct := pg.CreateTable(st).Columns(specs).Clause(cls...)
		for _, i := range t.Indexes {
			r := colRefs(st, i.Cols)
			ct = ct.Index(pg.CreateIndex(pg.Index{Name: b.IndexName(t, i.Cols)}, st).OnColumns(r[0], r[1:]...))
		}
		return ct
	case sqlb.DialectMySQL:
		cls := []mysql.TableClause{mysql.PrimaryKey(pk[0], pk[1:]...)}
		if serial != "" {
			cls = append(cls, mysql.AutoIncrement(sqlb.Col[int64](st, serial)))
		}
		for _, u := range t.Uniques {
			r := colRefs(st, u)
			if len(u) == 1 {
				// Unnamed, as every release wrote it: MySQL names the key
				// after its column, which is the convention's name for a one-column unique key.
				cls = append(cls, mysql.UnnamedUnique(r[0]))
				continue
			}
			cls = append(cls, mysql.Unique(mysql.TableConstraint{Table: st, Name: b.IndexName(t, u)}, r[0], r[1:]...))
		}
		cls = append(cls, mysql.RawTableOption(MySQLTableOptions))
		ct := mysql.CreateTable(st).Columns(specs).Clause(cls...)
		for _, i := range t.Indexes {
			r := colRefs(st, i.Cols)
			ct = ct.Index(mysql.CreateIndex(mysql.Index{Name: b.IndexName(t, i.Cols)}, st).OnColumns(r[0], r[1:]...))
		}
		return ct
	}
	ct := sqlite.CreateTable(st).Columns(specs)
	if serial != "" {
		ct = ct.Clause(sqlite.AutoincrementKey(sqlb.Col[int64](st, serial)))
	} else {
		ct = ct.Clause(sqlite.PrimaryKey(pk[0], pk[1:]...))
	}
	for _, u := range t.Uniques {
		r := colRefs(st, u)
		ct = ct.Index(sqlite.CreateIndex(sqlite.Index{Name: b.uniqueName(t, u)}, st).Unique().OnColumns(r[0], r[1:]...))
	}
	for _, i := range t.Indexes {
		r := colRefs(st, i.Cols)
		ct = ct.Index(sqlite.CreateIndex(sqlite.Index{Name: b.IndexName(t, i.Cols)}, st).OnColumns(r[0], r[1:]...))
	}
	return ct
}

// uniqueName is the name of unique key u of t on Postgres and SQLite:
// <table>_<column>_key for one column, the index name for several.
func (b Builder) uniqueName(t Table, u []string) string {
	if len(u) == 1 {
		return UniqueName(b.Prefix+t.Stem, u)
	}
	return b.IndexName(t, u)
}

// Builds is every table of ts as its CREATE TABLE builder.
func (b Builder) Builds(ts []Table) []migrate.Table {
	out := make([]migrate.Table, len(ts))
	for i, t := range ts {
		out[i] = b.Build(t)
	}
	return out
}
