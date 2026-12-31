// Package decl declares the tables of sqlstore and of its outbox: a table is a
// value (Table), and Build makes of it the CREATE TABLE that contrib/migrate
// compares with the database.
package decl

import "github.com/ubgo/sqlb"

// Kind is one of the few column kinds the tables use; Type is its name on an
// engine.
type Kind uint8

// The column kinds.
const (
	ID    Kind = iota + 1 // a hash, or an id the store or the outbox makes: at most 64 bytes
	Key                   // a run's id or key: the author of an inline run names it, in up to 255 bytes
	Name                  // a short text an index may hold: a flow, a queue, a worker
	Short                 // a status word
	Blob                  // bytes of any size: a run's state, an input
	Text                  // text of any size: JSON, an error message
	Int                   // a 64-bit integer: Unix nanoseconds, a count, a flag
	Float                 // a 64-bit float: a bucket's level
)

// Column is one column. Serial marks the primary key the database numbers
// itself; a table has at most one, and then no other primary key.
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

// Index is one index that is not a key. Its name is made from the table's type
// and the columns (indexName).
type Index struct {
	Cols []string
	// Only names a column: a row in which it is NULL is not in the index.
	// MySQL has no such index and keeps every row.
	Only string
}

// Where is the index without the rows whose column col is NULL.
func (i Index) Where(col string) Index {
	i.Only = col
	return i
}

// Ix is an Index over cols.
func Ix(cols ...string) Index { return Index{Cols: cols} }

// Keys is the columns of a primary key or of a unique key.
func Keys(cols ...string) []string { return cols }

// Table is one table.
type Table struct {
	// Stem is the table's name without the prefix: run_labels is
	// flow_run_labels under the prefix flow_.
	Stem string
	// Type names the table in the names of its indexes, in the singular:
	// RunLabel gives flowrunlabel_name_value_run.
	Type string
	Cols []Column
	// Key is the primary key, unless a column is Serial.
	Key []string
	// Uniques are the unique keys (uniqueName says how each is named).
	Uniques [][]string
	Indexes []Index
}

// The column type of each kind, written as the engine's own catalogue prints it,
// so a database that has the column compares equal to the declaration.
var (
	postgresTypes = [...]string{
		ID:    "VARCHAR(64)",
		Key:   "VARCHAR(255)",
		Name:  "VARCHAR(191)",
		Short: "VARCHAR(16)",
		Blob:  "BYTEA",
		Text:  "TEXT",
		Int:   "BIGINT",
		Float: "DOUBLE PRECISION",
	}
	// Not supported yet: sqlstore.Open refuses MySQL.
	mysqlTypes = [...]string{
		ID:    "varchar(64)",
		Key:   "varchar(255)",
		Name:  "varchar(191)",
		Short: "varchar(16)",
		Blob:  "longblob",
		Text:  "longtext",
		Int:   "bigint",
		Float: "double",
	}
	sqliteTypes = [...]string{
		ID:    "TEXT",
		Key:   "TEXT",
		Name:  "TEXT",
		Short: "TEXT",
		Blob:  "BLOB",
		Text:  "TEXT",
		Int:   "INTEGER",
		Float: "REAL",
	}
)

// Type is the column type of kind k on engine.
func Type(engine string, k Kind) string {
	switch engine {
	case sqlb.DialectPostgres:
		return postgresTypes[k]
	case sqlb.DialectMySQL:
		return mysqlTypes[k]
	}
	return sqliteTypes[k]
}
