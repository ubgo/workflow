// Package dbconn takes a store's connections and sends its statements. Outside
// it the store has no other way to its database: a Conn is handed to the
// function that works in a transaction, and neither it nor the Pool gives away
// the connection or the pool of database/sql that it holds.
package dbconn

import (
	"database/sql"
	"time"
)

// The names of the dialects.
const (
	SQLite   = "sqlite"
	Postgres = "postgres"
	MySQL    = "mysql"
)

// Settings are what a Pool knows of the store it works for.
type Settings struct {
	Dialect    string              // SQLite, Postgres or MySQL
	Bind       func(string) string // writes a statement's ? in the dialect's form
	Prefix     string              // of the store's tables: stores with another one do not wait for each other's Migrate
	OpenTables string              // for MySQL: takes the metadata lock of each table a write may use, and no row
	Retries    int                 // how often a transaction starts again after a failure that is no lost lock
	Timeout    time.Duration       // ends a write; 0: never
}

// Pool runs a store's transactions.
type Pool struct {
	db  *sql.DB
	set Settings
}

// New makes a pool over db. It touches nothing.
func New(db *sql.DB, set Settings) *Pool { return &Pool{db: db, set: set} }
