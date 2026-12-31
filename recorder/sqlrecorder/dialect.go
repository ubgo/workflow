package sqlrecorder

import (
	"strconv"
	"strings"

	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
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
	countLock string // locks what a COUNT goes over, where the database can: it waits for a row that is not committed
	inlineIdx bool   // indexes go inside CREATE TABLE (no CREATE INDEX IF NOT EXISTS)

	object  string // finds a table or an index, by name: one row when it exists
	column  string // finds a column, by table and name: one row when it exists
	collate string // makes ORDER BY sort a key column by its bytes
	table   string // ends a CREATE TABLE
	byRun   string // makes a statement on one run's rows of calls or labels find them by the primary key
}

// The dialects this module speaks.
var (
	SQLite = Dialect{name: dbconn.SQLite, key: "TEXT", text: "TEXT", blob: "BLOB",
		object: "SELECT 1 FROM sqlite_master WHERE name = ?",
		column: "SELECT 1 FROM pragma_table_info(?) WHERE name = ?"}
	Postgres = Dialect{name: dbconn.Postgres, dollar: true, key: "TEXT", text: "TEXT", blob: "BYTEA", forUpdate: " FOR UPDATE",
		// in the schema a CREATE goes to; a name is cut as the database cuts it
		object: "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace " +
			"WHERE n.nspname = current_schema() AND c.relname = CAST(CAST(? AS text) AS name)",
		column: "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid " +
			"WHERE n.nspname = current_schema() AND c.relname = CAST(CAST(? AS text) AS name) AND a.attname = ? AND NOT a.attisdropped",
		collate: ` COLLATE "C"`}
	// MySQL keys are VARBINARY: compared byte for byte, never by a
	// collation that would fold case, and short enough for InnoDB's index
	// limit with every key of the calls table together.
	MySQL = Dialect{name: dbconn.MySQL, key: "VARBINARY(512)", text: "LONGTEXT", blob: "LONGBLOB", forUpdate: " FOR UPDATE", countLock: " FOR SHARE", inlineIdx: true,
		// else a database of another character set refuses text it lacks
		table: " DEFAULT CHARACTER SET utf8mb4",
		// else MySQL reads a small table whole, and locks, or waits for, the
		// rows of other runs
		byRun:  " FORCE INDEX (PRIMARY)",
		object: "SELECT 1 FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
		column: "SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?"}
)

// callSize is about the bytes of a call, found without reading its output: of
// is what stands before the column names. MySQL alone would read the whole of
// an output to tell its LENGTH, or if it is NULL.
func (d Dialect) callSize(of string) string {
	size := "COALESCE(LENGTH(" + of + "output), 0)"
	if d.name == MySQL.name {
		size = of + "output_size"
	}
	return size + " + COALESCE(LENGTH(" + of + "err_msg), 0)"
}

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
