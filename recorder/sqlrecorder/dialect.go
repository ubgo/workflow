package sqlrecorder

import (
	"database/sql"
	"strconv"
	"strings"
)

// Dialect is the SQL a database speaks. The app opens the *sql.DB with its
// own driver; this module imports none.
type Dialect struct {
	name      string
	dollar    bool   // $1 placeholders instead of ?
	key       string // a column that is part of a key or an index: exact bytes, up to KeyLimit
	text      string // a long text
	blob      string // bytes
	forUpdate string // the suffix that locks the rows a read in a write returns
	inlineIdx bool   // indexes go inside CREATE TABLE (no CREATE INDEX IF NOT EXISTS)

	// write is the isolation of every write transaction. Postgres and MySQL
	// take READ COMMITTED whatever the database's default is: each statement
	// then reads what is committed when it starts, so what is read after a
	// lock is never older than the lock (under MySQL's REPEATABLE READ a
	// prune archived calls from an old snapshot and deleted the current
	// ones), and a locking read that finds no row locks nothing (there it
	// locks the gap, and writers of different runs deadlock). SQLite keeps
	// its own: one writer at a time, on one snapshot.
	write sql.IsolationLevel

	object  string // finds a table or an index, by name: one row when it exists
	column  string // finds a column, by table and name: one row when it exists
	collate string // makes ORDER BY sort a key column by its bytes
}

// The dialects this module speaks.
var (
	SQLite = Dialect{name: "sqlite", key: "TEXT", text: "TEXT", blob: "BLOB",
		object: "SELECT 1 FROM sqlite_master WHERE name = ?",
		column: "SELECT 1 FROM pragma_table_info(?) WHERE name = ?"}
	Postgres = Dialect{name: "postgres", dollar: true, key: "TEXT", text: "TEXT", blob: "BYTEA", forUpdate: " FOR UPDATE",
		write: sql.LevelReadCommitted,
		// in the schema a CREATE goes to; a name is cut as the database cuts it
		object: "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace " +
			"WHERE n.nspname = current_schema() AND c.relname = CAST(CAST(? AS text) AS name)",
		column: "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid " +
			"WHERE n.nspname = current_schema() AND c.relname = CAST(CAST(? AS text) AS name) AND a.attname = ? AND NOT a.attisdropped",
		collate: ` COLLATE "C"`}
	// MySQL keys are VARBINARY: compared byte for byte, never by a
	// collation that would fold case, and short enough for InnoDB's index
	// limit with every key of the calls table together.
	MySQL = Dialect{name: "mysql", key: "VARBINARY(512)", text: "LONGTEXT", blob: "LONGBLOB", forUpdate: " FOR UPDATE", inlineIdx: true,
		write:  sql.LevelReadCommitted,
		object: "SELECT 1 FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
		column: "SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?"}
)

// Name is the dialect's name.
func (d Dialect) Name() string { return d.name }

// bind writes a statement's ? placeholders in the dialect's form. No
// statement of this package has a ? in a literal.
func (d Dialect) bind(q string) string {
	if !d.dollar {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r == '?' {
			n++
			b.WriteString("$" + strconv.Itoa(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// marks is n placeholders joined by commas.
func marks(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}
