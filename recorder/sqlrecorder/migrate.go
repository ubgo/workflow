package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Migrate creates the store's tables, and adds the columns a table made by
// an earlier version lacks (Upgrades). It is explicit: New never touches
// the database. Replicas may all call it as they start: it holds a lock of
// the database (migratelock.go), so they take turns, and it uses one
// connection.
func (s *Store) Migrate(ctx context.Context) error {
	if err := s.alone(ctx, func(c *sql.Conn) error { return s.migrateOn(ctx, c) }); err != nil {
		return fmt.Errorf("sqlrecorder: migrate: %w", err)
	}
	return nil
}

func (s *Store) migrateOn(ctx context.Context, c *sql.Conn) error {
	for _, stmt := range s.Schema() {
		if _, err := c.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	for _, u := range s.upgrades() {
		has, err := s.hasColumn(ctx, c, u.table, u.column)
		if err != nil {
			return err
		}
		if has {
			continue
		}
		if _, err := c.ExecContext(ctx, u.stmt); err != nil {
			return fmt.Errorf("add %s.%s: %w", s.table(u.table), u.column, err)
		}
	}
	return nil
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

// hasColumn reports whether a table has a column.
func (s *Store) hasColumn(ctx context.Context, c *sql.Conn, table, column string) (bool, error) {
	var one int
	err := c.QueryRowContext(ctx, s.d.bind(s.d.column), s.table(table), column).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
