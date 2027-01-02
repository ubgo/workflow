// Package dbx is what sqlstore and its outbox share about the database they
// keep their tables in: how a table is named, how a statement is written for the
// engine, and where the migrations are recorded and locked.
package dbx

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/ubgo/sqlb"
)

// DB is one database as a store sees it. The zero value is not usable: build it
// with New.
type DB struct {
	Dialect sqlb.Dialect
	Engine  string // sqlb.DialectName of Dialect
	Schema  string // the Postgres schema of the tables, or empty
	Prefix  string // starts the name of every table
	tables  *strings.Replacer
}

// New is the database of dialect d whose tables are named prefix and one of
// stems, in schema when that is not empty.
func New(d sqlb.Dialect, schema, prefix string, stems ...string) DB {
	db := DB{Dialect: d, Engine: sqlb.DialectName(d), Schema: schema, Prefix: prefix}
	pairs := make([]string, 0, 2*len(stems))
	for _, stem := range stems {
		pairs = append(pairs, "{"+stem+"}", db.Name(stem))
	}
	db.tables = strings.NewReplacer(pairs...)
	return db
}

// PG reports whether the engine is Postgres.
func (db DB) PG() bool { return db.Engine == sqlb.DialectPostgres }

// Name is the table of stem as a statement writes it: with the prefix, and with
// the schema when there is one.
func (db DB) Name(stem string) string {
	if db.Schema != "" {
		return db.Schema + "." + db.Prefix + stem
	}
	return db.Prefix + stem
}

// SQL writes a statement for the engine: "{runs}" becomes the name of the table
// with that stem, and on Postgres every "?" becomes "$n". Neither may appear
// inside a literal of the statement: values are arguments.
func (db DB) SQL(q string) string {
	q = db.tables.Replace(q)
	if !db.PG() {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// Whole is the ctx a statement runs under. On SQLite it is ctx without its
// cancel and its deadline: a query cut off there can leave the pool a connection
// that reads an old snapshot of the file (modernc.org/sqlite before v1.41.0).
func (db DB) Whole(ctx context.Context) context.Context {
	if db.PG() {
		return ctx
	}
	return context.WithoutCancel(ctx)
}

// Conn is a pool, or one connection of it.
type Conn interface {
	sqlb.DBTX
	QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row
}

// Single runs one statement, which fn sends to q under the ctx it is handed. On SQLite
// that is Whole's, and q is one connection: ctx ends the wait for it, which may be long when
// the app holds the only one, and not the statement.
func (db DB) Single(ctx context.Context, pool *sql.DB, fn func(ctx context.Context, q Conn) error) error {
	if db.PG() {
		return fn(ctx, pool)
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return fn(db.Whole(ctx), conn)
}

// SkipLocked ends a read that takes the rows no other write holds and passes
// over the rest. It is empty on SQLite, which runs one writer at a time.
func (db DB) SkipLocked() string {
	if db.PG() {
		return " FOR UPDATE SKIP LOCKED"
	}
	return ""
}

// IDInFree is the condition, for an UPDATE, that id is one that the query first reads
// and no other write holds. On Postgres it is an array, which is read once. The planner
// may read an IN once for each row: with SKIP LOCKED it then passes over the rows the
// UPDATE has just changed and gives the next ones, so a LIMIT in first held nothing.
func (db DB) IDInFree(first string) string {
	if db.PG() {
		return "id = ANY(ARRAY(" + first + db.SkipLocked() + "))"
	}
	return "id IN (" + first + ")"
}

// MaxName is the longest name that Postgres keeps, in bytes; it cuts off the rest of a
// longer one without an error.
const MaxName = 63

// Fit is name when it has at most n bytes, and else its start and a hash of the whole: two
// long names that begin alike stay two.
func Fit(name string, n int) string {
	if len(name) <= n {
		return name
	}
	h := "_" + ShortHash(name)
	return name[:n-len(h)] + h
}

// ShortHash tells names apart that are made of several parts, in 8 letters of hex.
func ShortHash(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(h[:4])
}

// nameRE is what a table prefix and a schema may be: they are written into
// statements, so nothing that needs quoting is accepted.
var nameRE = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,30}$`)

// CheckName refuses a table prefix or a schema (what says which) that a
// statement could not hold unquoted. The error wraps invalid.
func CheckName(invalid error, what, name string) error {
	if !nameRE.MatchString(name) {
		return fmt.Errorf("%w: %s %q: lower-case letters, digits and _ only", invalid, what, name)
	}
	return nil
}
