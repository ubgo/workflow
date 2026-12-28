package sqlrecorder

import (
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
}

// The dialects this module speaks.
var (
	SQLite   = Dialect{name: "sqlite", key: "TEXT", text: "TEXT", blob: "BLOB"}
	Postgres = Dialect{name: "postgres", dollar: true, key: "TEXT", text: "TEXT", blob: "BYTEA", forUpdate: " FOR UPDATE"}
	// MySQL keys are VARBINARY: compared byte for byte, never by a
	// collation that would fold case, and short enough for InnoDB's index
	// limit with every key of the calls table together.
	MySQL = Dialect{name: "mysql", key: "VARBINARY(512)", text: "MEDIUMTEXT", blob: "LONGBLOB", forUpdate: " FOR UPDATE", inlineIdx: true}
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
