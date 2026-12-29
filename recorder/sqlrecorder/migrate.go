package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Migrate creates the store's tables, and adds the columns a table made by
// an earlier version lacks (Upgrades). It is explicit: New never touches
// the database. Every replica may call it as it starts: with nothing
// missing it only reads the database's catalog, and takes no lock. Else it
// holds a lock of the database (migratelock.go), so replicas take turns, and
// starts again when the change met a deadlock with a write; the change waits
// for the writes under way. It uses one connection and ends with ctx.
func (s *Store) Migrate(ctx context.Context) error {
	for try := 1; ; try++ {
		err := onConn(ctx, s.db, func(c *sql.Conn) error {
			if stmts, err := s.missing(ctx, c); err != nil || len(stmts) == 0 {
				return err
			}
			return s.alone(ctx, c, func() error { return s.migrateOn(ctx, c) })
		})
		if err == nil {
			return nil
		}
		if !conflict(err) || !pause(ctx, pauseBound(try)) {
			return fmt.Errorf("sqlrecorder: migrate: %w", err)
		}
	}
}

func (s *Store) migrateOn(ctx context.Context, c *sql.Conn) error {
	stmts, err := s.missing(ctx, c) // again: the holder before may have made it
	if err != nil {
		return err
	}
	for _, stmt := range stmts {
		if _, err := c.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// missing is the SQL that makes what the database lacks: tables, then the
// columns of tables an earlier version made, then indexes. What exists is
// left out, since IF NOT EXISTS is not free: on Postgres, CREATE INDEX locks
// its table against writes first and looks after.
func (s *Store) missing(ctx context.Context, c *sql.Conn) ([]string, error) {
	var stmts []string
	made := map[string]bool{} // the tables that exist
	tables, indexes := s.schema()
	for _, o := range tables {
		has, err := s.has(ctx, c, s.d.object, o.name)
		if err != nil {
			return nil, err
		}
		if made[o.name] = has; !has {
			stmts = append(stmts, o.stmt)
		}
	}
	for _, u := range s.upgrades() {
		if !made[s.table(u.table)] {
			continue // made with every column
		}
		has, err := s.has(ctx, c, s.d.column, s.table(u.table), u.column)
		if err != nil {
			return nil, err
		}
		if !has {
			stmts = append(stmts, u.stmt)
		}
	}
	for _, o := range indexes {
		has, err := s.has(ctx, c, s.d.object, o.name)
		if err != nil {
			return nil, err
		}
		if !has {
			stmts = append(stmts, o.stmt)
		}
	}
	return stmts, nil
}

// upgrade adds a column a table made by an earlier version lacks.
type upgrade struct{ table, column, stmt string }

func (s *Store) upgrades() []upgrade {
	return []upgrade{
		{"runs", "copied", "ALTER TABLE " + s.table("runs") + " ADD COLUMN copied BIGINT NOT NULL DEFAULT 0"},
	}
}

// Upgrades is the SQL that adds the columns a table made by an earlier
// version lacks, for a DBA's pipeline that ran an earlier Schema; Migrate
// runs each only when its column is missing.
func (s *Store) Upgrades() []string {
	var out []string
	for _, u := range s.upgrades() {
		out = append(out, u.stmt)
	}
	return out
}

// has reports whether a catalog query finds a row.
func (s *Store) has(ctx context.Context, c *sql.Conn, query string, args ...any) (bool, error) {
	if s.d.name == SQLite.name {
		// a read of the local file, not cancelled: modernc.org/sqlite before
		// v1.40.1 leaves the statement open then, and with it a lock
		ctx = context.WithoutCancel(ctx)
	}
	var one int
	err := c.QueryRowContext(ctx, s.d.bind(query), args...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
