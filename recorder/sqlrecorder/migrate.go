package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"

	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// Migrate creates the store's tables, and adds the columns a table made by
// an earlier version lacks (Upgrades). It is explicit: New never touches
// the database. Every replica may call it as it starts: with nothing
// missing it only reads the database's catalog, and takes no lock. Else the
// replicas take turns: CREATE TABLE IF NOT EXISTS is not safe to race. A
// change waits for the writes and reads under way for a moment at a time,
// letting others pass in between, until ctx ends.
func (s *Store) Migrate(ctx context.Context) error {
	return s.pool.Again(ctx, "migrate", 0, dbconn.LockWait, func() error {
		var stmts []string
		look := func(ctx context.Context, c *dbconn.Conn) (err error) {
			stmts, err = s.missing(ctx, c)
			return err
		}
		if err := s.pool.Transact(ctx, dbconn.Reading, look); err != nil || len(stmts) == 0 {
			return err
		}
		return s.pool.Transact(ctx, dbconn.Changing, func(ctx context.Context, c *dbconn.Conn) error {
			if err := look(ctx, c); err != nil { // again: the holder before may have made it
				return err
			}
			return c.All(ctx, stmts...)
		})
	})
}

// missing is the SQL that makes what the database lacks: tables, then the
// columns of tables an earlier version made, then indexes. What exists is
// left out, since IF NOT EXISTS is not free: on Postgres, CREATE INDEX locks
// its table against writes first and looks after.
func (s *Store) missing(ctx context.Context, c *dbconn.Conn) ([]string, error) {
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
		{"calls", "unknown_outcome", "ALTER TABLE " + s.table("calls") + " ADD COLUMN unknown_outcome BIGINT NOT NULL DEFAULT 0"},
		{"calls", "unsure", "ALTER TABLE " + s.table("calls") + " ADD COLUMN unsure BIGINT NOT NULL DEFAULT 0"},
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
func (s *Store) has(ctx context.Context, c *dbconn.Conn, query string, args ...any) (bool, error) {
	var one int
	err := c.Row(ctx, query, args...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
