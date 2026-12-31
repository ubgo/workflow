package sqlstore

import (
	"database/sql"
	"database/sql/driver"
	"log/slog"
	"testing"

	"github.com/ubgo/sqlb"
)

// noServer is a database that nobody asks anything.
type noServer struct{ driver.Connector }

// TestLogsUnlessTold: a row the store cannot read is in the app's own log, also when
// nobody thought of WithLogger.
func TestLogsUnlessTold(t *testing.T) {
	db := sql.OpenDB(noServer{})
	defer db.Close()
	s, err := Open(db, sqlb.PostgresDialect{})
	if err != nil {
		t.Fatal(err)
	}
	if s.log != slog.Default() {
		t.Error("without WithLogger the store does not use slog.Default")
	}
	if s, err = Open(db, sqlb.PostgresDialect{}, WithLogger(nil)); err != nil || s.log.Enabled(t.Context(), slog.LevelError) {
		t.Errorf("WithLogger(nil) does not discard: %v", err)
	}
}

// TestANilOptionIsPassedOver: an app may give the nil it has for an option it does not use.
func TestANilOptionIsPassedOver(t *testing.T) {
	db := sql.OpenDB(noServer{})
	defer db.Close()
	if s, err := Open(db, sqlb.PostgresDialect{}, nil, WithLogger(nil)); err != nil || s.log == slog.Default() {
		t.Errorf("the option after a nil one is not in use: %v", err)
	}
}
