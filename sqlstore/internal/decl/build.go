package decl

import (
	"strings"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/ddl"
	"github.com/ubgo/sqlb/mysql"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// Build is each table of ts as the CREATE TABLE of db's engine, with its keys
// and indexes, under db's prefix and schema.
func Build(db dbx.DB, ts ...Table) []migrate.Table {
	out := make([]migrate.Table, len(ts))
	for i, t := range ts {
		b := builder{db: db, t: t, name: sqlb.Table{Schema: db.Schema, Name: db.Prefix + t.Stem}}
		switch db.Engine {
		case sqlb.DialectPostgres:
			out[i] = b.postgres()
		case sqlb.DialectMySQL: // not supported yet: sqlstore.Open refuses it
			out[i] = b.mysql()
		default:
			out[i] = b.sqlite()
		}
	}
	return out
}

// builder builds one table for one engine.
type builder struct {
	db   dbx.DB
	t    Table
	name sqlb.Table
}

func (b builder) postgres() migrate.Table {
	pk := b.primaryKey()
	cls := []pg.TableClause{pg.PrimaryKey(pk[0], pk[1:]...)}
	for _, u := range b.t.Uniques {
		r := b.refs(u)
		cls = append(cls, pg.Unique(pg.TableConstraint{Table: b.name, Name: b.uniqueName(u)}, r[0], r[1:]...))
	}
	ct := pg.CreateTable(b.name).Columns(b.columns()).Clause(cls...)
	for _, i := range b.t.Indexes {
		r := b.refs(i.Cols)
		ix := pg.CreateIndex(pg.Index{Name: b.indexName(i.Cols)}, b.name).OnColumns(r[0], r[1:]...)
		if i.Only != "" {
			ix = ix.Where(sqlb.IsNotNull(sqlb.Col[string](b.name, i.Only)))
		}
		ct = ct.Index(ix)
	}
	return ct
}

// mysqlTableOptions ends a CREATE TABLE of MySQL. With utf8mb4_bin names and keys
// compare byte for byte: under MySQL's own default the key "Order-1" would match
// "order-1".
const mysqlTableOptions = "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"

// mysql builds the table for MySQL. Nothing calls it yet: sqlstore.Open refuses MySQL.
func (b builder) mysql() migrate.Table {
	pk := b.primaryKey()
	cls := []mysql.TableClause{mysql.PrimaryKey(pk[0], pk[1:]...)}
	if serial := b.serial(); serial != "" {
		cls = append(cls, mysql.AutoIncrement(sqlb.Col[int64](b.name, serial)))
	}
	for _, u := range b.t.Uniques {
		r := b.refs(u)
		if len(u) == 1 {
			// Without a name of ours, MySQL names the key after its column.
			cls = append(cls, mysql.UnnamedUnique(r[0]))
			continue
		}
		cls = append(cls, mysql.Unique(mysql.TableConstraint{Table: b.name, Name: b.indexName(u)}, r[0], r[1:]...))
	}
	cls = append(cls, mysql.RawTableOption(mysqlTableOptions))
	ct := mysql.CreateTable(b.name).Columns(b.columns()).Clause(cls...)
	for _, i := range b.t.Indexes {
		r := b.refs(i.Cols)
		ct = ct.Index(mysql.CreateIndex(mysql.Index{Name: b.indexName(i.Cols)}, b.name).OnColumns(r[0], r[1:]...))
	}
	return ct
}

func (b builder) sqlite() migrate.Table {
	ct := sqlite.CreateTable(b.name).Columns(b.columns())
	if serial := b.serial(); serial != "" {
		ct = ct.Clause(sqlite.AutoincrementKey(sqlb.Col[int64](b.name, serial)))
	} else {
		pk := b.primaryKey()
		ct = ct.Clause(sqlite.PrimaryKey(pk[0], pk[1:]...))
	}
	for _, u := range b.t.Uniques {
		r := b.refs(u)
		ct = ct.Index(sqlite.CreateIndex(sqlite.Index{Name: b.uniqueName(u)}, b.name).Unique().OnColumns(r[0], r[1:]...))
	}
	for _, i := range b.t.Indexes {
		r := b.refs(i.Cols)
		ix := sqlite.CreateIndex(sqlite.Index{Name: b.indexName(i.Cols)}, b.name).OnColumns(r[0], r[1:]...)
		if i.Only != "" {
			ix = ix.Where(sqlb.IsNotNull(sqlb.Col[string](b.name, i.Only)))
		}
		ct = ct.Index(ix)
	}
	return ct
}

// serial is the column the database numbers itself, or "".
func (b builder) serial() (name string) {
	for _, c := range b.t.Cols {
		if c.Serial {
			name = c.Name
		}
	}
	return name
}

// primaryKey is the columns of the primary key: the serial one when there is
// one, else Table.Key.
func (b builder) primaryKey() []ddl.ColumnRef {
	if serial := b.serial(); serial != "" {
		return b.refs([]string{serial})
	}
	return b.refs(b.t.Key)
}

// refs names columns of the table for a key or an index.
func (b builder) refs(names []string) []ddl.ColumnRef {
	out := make([]ddl.ColumnRef, len(names))
	for i, n := range names {
		out[i] = sqlb.Col[string](b.name, n)
	}
	return out
}

func (b builder) columns() []ddl.ColumnSpec {
	specs := make([]ddl.ColumnSpec, len(b.t.Cols))
	for i, c := range b.t.Cols {
		specs[i] = b.column(c)
	}
	return specs
}

// column is the definition of c.
func (b builder) column(c Column) ddl.ColumnSpec {
	typ := Type(b.db.Engine, c.Kind)
	switch c.Kind {
	case Int:
		if c.Serial && b.db.PG() {
			// bigserial is the column, its sequence and its default in one word.
			return ddl.Column(sqlb.Col[int64](b.name, c.Name)).As(pg.BigSerial[int64]())
		}
		return nullability(ddl.Column(sqlb.Col[int64](b.name, c.Name)).As(ddl.RawType[int64](typ)), c.Nullable && !c.Serial)
	case Float:
		return nullability(ddl.Column(sqlb.Col[float64](b.name, c.Name)).As(ddl.RawType[float64](typ)), c.Nullable)
	case Blob:
		return nullability(ddl.Column(sqlb.Col[[]byte](b.name, c.Name)).As(ddl.RawType[[]byte](typ)), c.Nullable)
	}
	return nullability(ddl.Column(sqlb.Col[string](b.name, c.Name)).As(ddl.RawType[string](typ)), c.Nullable)
}

// nullability says NULL or NOT NULL, never neither.
func nullability[T any](d ddl.ColumnDef[T], nullable bool) ddl.ColumnDef[T] {
	if nullable {
		return d.Nullable()
	}
	return d.NotNull()
}

// indexName is the name of an index over cols: the table's type in lower case,
// the prefix's words before it, and the columns (flowrun_queue_status).
func (b builder) indexName(cols []string) string {
	typ := strings.ReplaceAll(b.db.Prefix, "_", "") + strings.ToLower(b.t.Type)
	return typ + "_" + strings.Join(cols, "_")
}

// uniqueName is the name of the unique key over cols on Postgres and SQLite. Of
// one column it is <table>_<column>_key, the name Postgres gives such a key when
// it has none; of several it is the name of an index.
func (b builder) uniqueName(cols []string) string {
	if len(cols) == 1 {
		return b.name.Name + "_" + cols[0] + "_key"
	}
	return b.indexName(cols)
}
