// Package decl turns sqlstore's table declarations into the CREATE TABLE
// builders contrib/migrate's auto mode compares with the live database. It
// is shared by sqlstore and its outbox, whose tables are written the same
// way, in the same few column kinds, and must compare equal to what the
// numbered releases created on every engine.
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

// KeyNoNotNull is a primary key column written without NOT NULL, as some
// releases wrote one: a primary key implies NOT NULL on Postgres and MySQL,
// and SQLite, which does not, keeps it nullable, so it is declared nullable
// and each engine's catalogue reads it as it made it.
func KeyNoNotNull(name string, k Kind) Column { return Column{Name: name, Kind: k, Nullable: true} }

// Index is one secondary index, named <prefix><stem>_<suffix> as every
// release has named it.
type Index struct {
	Suffix string
	Cols   []string
}

// Ix is an Index over cols.
func Ix(suffix string, cols ...string) Index { return Index{Suffix: suffix, Cols: cols} }

// Keys is a primary key or unique column list.
func Keys(cols ...string) []string { return cols }

// Table is one declared table under its stem (the name without the
// prefix).
type Table struct {
	Stem string
	Cols []Column
	// Key is the primary key, unless a column is Serial.
	Key []string
	// Uniques are UNIQUE constraints written inside CREATE TABLE without a
	// name, as every release wrote them; each engine names them its own
	// way, and UniqueName declares that name.
	Uniques [][]string
	Indexes []Index
}

// Type is kind k's spelling on engine, as each engine's catalogue prints
// it, so a database the numbered migrations made compares equal. Times are
// BIGINT Unix nanoseconds on every engine, and MySQL tables use utf8mb4_bin
// (MySQLTableOptions), so names and keys compare byte for byte.
//
//ds:def id=decl-type-v6n2xk8p owner=@khanakia stability=stable
func Type(engine string, k Kind) string {
	switch engine {
	case sqlb.DialectPostgres:
		return [...]string{ID: "VARCHAR(64)", Name: "VARCHAR(191)", Short: "VARCHAR(16)", Blob: "BYTEA", Text: "TEXT", Int: "BIGINT"}[k]
	case sqlb.DialectMySQL:
		return [...]string{ID: "varchar(64)", Name: "varchar(191)", Short: "varchar(16)", Blob: "longblob", Text: "longtext", Int: "bigint"}[k]
	}
	return [...]string{ID: "TEXT", Name: "TEXT", Short: "TEXT", Blob: "BLOB", Text: "TEXT", Int: "INTEGER"}[k]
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

// UniqueName is the name Postgres gave an unnamed UNIQUE over cols of the
// table named table, <table>_<columns>_key. SQLite keeps such a key as
// sqlite_autoindex_<table>_<n>, which a unique index over the same columns
// is matched to, so it is declared under the Postgres name too; MySQL's is
// declared unnamed (mysql.UnnamedUnique).
func UniqueName(table string, cols []string) string {
	return table + "_" + strings.Join(cols, "_") + "_key"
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
	idxName := func(i Index) string { return b.Prefix + t.Stem + "_" + i.Suffix }
	switch b.Engine {
	case sqlb.DialectPostgres:
		cls := []pg.TableClause{pg.PrimaryKey(pk[0], pk[1:]...)}
		for _, u := range t.Uniques {
			r := colRefs(st, u)
			cls = append(cls, pg.Unique(pg.TableConstraint{Table: st, Name: UniqueName(st.Name, u)}, r[0], r[1:]...))
		}
		ct := pg.CreateTable(st).Columns(specs).Clause(cls...)
		for _, i := range t.Indexes {
			r := colRefs(st, i.Cols)
			ct = ct.Index(pg.CreateIndex(pg.Index{Name: idxName(i)}, st).OnColumns(r[0], r[1:]...))
		}
		return ct
	case sqlb.DialectMySQL:
		cls := []mysql.TableClause{mysql.PrimaryKey(pk[0], pk[1:]...)}
		if serial != "" {
			cls = append(cls, mysql.AutoIncrement(sqlb.Col[int64](st, serial)))
		}
		for _, u := range t.Uniques {
			// Unnamed, as every release wrote it: MySQL names the key after
			// its first column, and contrib/migrate matches it by columns.
			r := colRefs(st, u)
			cls = append(cls, mysql.UnnamedUnique(r[0], r[1:]...))
		}
		cls = append(cls, mysql.RawTableOption(MySQLTableOptions))
		ct := mysql.CreateTable(st).Columns(specs).Clause(cls...)
		for _, i := range t.Indexes {
			r := colRefs(st, i.Cols)
			ct = ct.Index(mysql.CreateIndex(mysql.Index{Name: idxName(i)}, st).OnColumns(r[0], r[1:]...))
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
		ct = ct.Index(sqlite.CreateIndex(sqlite.Index{Name: UniqueName(st.Name, u)}, st).Unique().OnColumns(r[0], r[1:]...))
	}
	for _, i := range t.Indexes {
		r := colRefs(st, i.Cols)
		ct = ct.Index(sqlite.CreateIndex(sqlite.Index{Name: idxName(i)}, st).OnColumns(r[0], r[1:]...))
	}
	return ct
}

// Builds is every table of ts as its CREATE TABLE builder.
func (b Builder) Builds(ts []Table) []migrate.Table {
	out := make([]migrate.Table, len(ts))
	for i, t := range ts {
		out[i] = b.Build(t)
	}
	return out
}
