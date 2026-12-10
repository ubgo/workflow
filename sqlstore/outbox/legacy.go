package outbox

import (
	"strings"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/sqlb/ddl"
)

// The numbered migration the outbox shipped before auto mode, kept as
// history only: a database it made is adopted from the old ledger,
// <prefix>migrations, where its row is checked once against this script
// and copied into the auto-mode ledger as a baseline row (contribute.go).
// The table is declared in contribute.go. Never edit the script: its
// checksum is the one the old ledger holds.

// migrations is every outbox schema change, in order. A released migration
// is never edited (the ledger checks its checksum); a change is a new,
// numbered migration appended here. Each script is safe to run twice (IF
// NOT EXISTS), because MySQL commits DDL implicitly.
func (o *Outbox) migrations() []migrate.Migration {
	return []migrate.Migration{{Owner: o.owner(), Name: "001_outbox", Script: o.script001()}}
}

// script001 creates the outbox table. Its text is frozen once released.
func (o *Outbox) script001() ddl.Script {
	id, name, short, blob, text, integer, serial, suffix := "VARCHAR(64)", "VARCHAR(191)", "VARCHAR(16)", "BYTEA", "TEXT", "BIGINT", "BIGSERIAL PRIMARY KEY", ""
	switch o.engine {
	case sqlb.DialectMySQL:
		// utf8mb4_bin: keys compare byte for byte, as in sqlstore.
		blob, text, serial = "LONGBLOB", "LONGTEXT", "BIGINT AUTO_INCREMENT PRIMARY KEY"
		suffix = " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	case sqlb.DialectSQLite:
		id, name, short, blob, integer, serial = "TEXT", "TEXT", "TEXT", "BLOB", "INTEGER", "INTEGER PRIMARY KEY AUTOINCREMENT"
	}
	index := o.d.QuoteIdent(o.prefix + formerStem + "_claim")
	lines := []string{
		// seq is the relay order: first written, first relayed.
		"seq " + serial,
		// id is the entry's ID and the default idempotency key.
		"id " + id + " NOT NULL",
		"workflow " + name + " NOT NULL",
		"payload " + blob,
		"labels " + text + " NOT NULL",
		// idem is the job's own idempotency key; NULL when it had none.
		"idem " + name,
		"priority " + integer + " NOT NULL",
		// run_at is Job.RunAt (0: now), passed on to the target.
		"run_at " + integer + " NOT NULL",
		// status is statusPending or statusDead.
		"status " + short + " NOT NULL",
		// attempts counts failed enqueues.
		"attempts " + integer + " NOT NULL",
		// due is when the entry may be claimed (after a failure: its backoff).
		"due " + integer + " NOT NULL",
		"lease_token " + id,
		"lease_until " + integer + " NOT NULL",
		"created_at " + integer + " NOT NULL",
		"last_err " + text,
		"UNIQUE (id)",
	}
	if o.engine == sqlb.DialectMySQL { // no CREATE INDEX IF NOT EXISTS
		lines = append(lines, "INDEX "+index+" (status, due)", "INDEX "+o.d.QuoteIdent(o.prefix+formerStem+"_lease")+" (lease_token)")
	}
	stmts := []string{"CREATE TABLE IF NOT EXISTS {t} (\n\t" + strings.Join(lines, ",\n\t") + "\n)" + suffix}
	if o.engine != sqlb.DialectMySQL {
		stmts = append(stmts,
			"CREATE INDEX IF NOT EXISTS "+index+" ON {t} (status, due)",
			"CREATE INDEX IF NOT EXISTS "+o.d.QuoteIdent(o.prefix+formerStem+"_lease")+" ON {t} (lease_token)")
	}
	out := make(ddl.Script, len(stmts))
	for i, q := range stmts {
		out[i] = ddl.Statement{SQL: o.legacySQL(q), Transactional: true}
	}
	return out
}
