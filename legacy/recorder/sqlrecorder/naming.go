package sqlrecorder

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// renameToConventionNames moves a database an earlier release made (SchemaVersion
// 1) to the convention's names in place, rows and all: the schema and archive tables
// (with, on Postgres, the key and NOT NULL constraints Postgres named after
// the old table) and every index. Each step first checks that the old name
// is there and the new one is not, so it does nothing on a database that
// already has the convention's names, a fresh one, or one a concurrent Migrate renamed
// first; a step that loses such a race fails on the missing object and the
// whole rename runs again, finding it done. On Postgres and SQLite it is one
// transaction; MySQL commits each ALTER on its own, and a Migrate that dies
// half way finishes the rest the next time.
func (s *Store) renameToConventionNames(ctx context.Context) error {
	again := func(err error) bool { return s.retryable(err) || catalogRace(err) || missingObject(err) }
	err := s.retryOn(ctx, again, func() error {
		if s.d == MySQL {
			return s.renameSteps(ctx, s.db)
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		if err := s.renameSteps(ctx, tx); err != nil {
			return err
		}
		return tx.Commit()
	})
	if err != nil {
		return fmt.Errorf("sqlrecorder: rename to the convention's names: %w", err)
	}
	return nil
}

// execer is a *sql.DB or a *sql.Tx.
type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// renameSteps renames every table and index of the declarations that had
// another name before the naming convention, on x.
func (s *Store) renameSteps(ctx context.Context, x execer) error {
	q := s.d.quote
	for _, t := range []tableDef{runsTable(s.d), stepsTable(s.d), eventsTable(s.d), labelsTable(s.d), schemaTable(s.d), archiveTable(s.d)} {
		if t.was != "" {
			from, to := s.prefix+t.was, s.prefix+t.name
			oldThere, err := s.exists(ctx, x, "table", from, "")
			if err != nil {
				return err
			}
			newThere, err := s.exists(ctx, x, "table", to, "")
			if err != nil {
				return err
			}
			if oldThere && !newThere {
				if _, err := x.ExecContext(ctx, "ALTER TABLE "+q(from)+" RENAME TO "+q(to)); err != nil {
					return err
				}
				if s.d == Postgres {
					if err := s.renamePostgresConstraints(ctx, x, from, to); err != nil {
						return err
					}
				}
			}
		}
		for _, ix := range t.indexes {
			from, to := s.formerIndexName(t, ix), s.indexName(t, ix)
			if ix.was == "" || from == to {
				continue
			}
			there, err := s.exists(ctx, x, "index", from, s.prefix+t.name)
			if err != nil {
				return err
			}
			if !there {
				continue
			}
			if err := s.renameIndex(ctx, x, t, ix, from, to); err != nil {
				return err
			}
		}
	}
	return nil
}

// renameIndex renames index ix of t from from to to: ALTER INDEX on
// Postgres, ALTER TABLE ... RENAME INDEX on MySQL, and on SQLite, which
// cannot rename an index, a DROP and a CREATE of the same index in the
// rename's transaction.
func (s *Store) renameIndex(ctx context.Context, x execer, t tableDef, ix indexDef, from, to string) error {
	q := s.d.quote
	var stmts []string
	switch s.d {
	case Postgres:
		stmts = []string{"ALTER INDEX " + q(from) + " RENAME TO " + q(to)}
	case MySQL:
		stmts = []string{"ALTER TABLE " + s.table(t.name) + " RENAME INDEX " + q(from) + " TO " + q(to)}
	default:
		cols := make([]string, len(ix.cols))
		for i, c := range ix.cols {
			cols[i] = q(c)
		}
		kind := "INDEX"
		if ix.unique {
			kind = "UNIQUE INDEX"
		}
		stmts = []string{"DROP INDEX " + q(from), "CREATE " + kind + " " + q(to) + " ON " + s.table(t.name) + " (" + strings.Join(cols, ", ") + ")"}
	}
	for _, stmt := range stmts {
		if _, err := x.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// renamePostgresConstraints renames, after table from was renamed to to,
// every constraint Postgres named after the old table (its primary key,
// <table>_pkey, and on Postgres 18 each NOT NULL, <table>_<column>_not_null)
// to the name a fresh table gets, so the database reads as a fresh install
// does.
func (s *Store) renamePostgresConstraints(ctx context.Context, x execer, from, to string) error {
	rows, err := x.QueryContext(ctx, "SELECT conname FROM pg_constraint WHERE conrelid = to_regclass($1) AND starts_with(conname::text, $2)", s.d.quote(to), from+"_")
	if err != nil {
		return err
	}
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			rows.Close()
			return err
		}
		names = append(names, n)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, n := range names {
		renamed := to + strings.TrimPrefix(n, from)
		if _, err := x.ExecContext(ctx, "ALTER TABLE "+s.d.quote(to)+" RENAME CONSTRAINT "+s.d.quote(n)+" TO "+s.d.quote(renamed)); err != nil {
			return err
		}
	}
	return nil
}

// exists reports whether the database holds a table or an index (of table
// on) named name.
func (s *Store) exists(ctx context.Context, x execer, kind, name, on string) (bool, error) {
	var n int
	var err error
	switch s.d {
	case Postgres:
		err = x.QueryRowContext(ctx, "SELECT COUNT(*) FROM pg_class WHERE oid = to_regclass($1)", s.d.quote(name)).Scan(&n)
	case MySQL:
		if kind == "table" {
			err = x.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?", name).Scan(&n)
		} else {
			err = x.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ?", on, name).Scan(&n)
		}
	default:
		err = x.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE type = ? AND name = ?", kind, name).Scan(&n)
	}
	return n > 0, err
}

// missingObject reports whether err is a statement naming a table or index
// that is no longer there: what a rename that lost a race to another
// Migrate's sees.
func missingObject(err error) bool {
	if err == nil {
		return false
	}
	if missingTable(err) {
		return true
	}
	msg := err.Error()
	for _, m := range []string{"42704", "no such index", "Error 1091", "Error 1176"} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}
