package outbox

import (
	"bytes"
	"database/sql"
	"log"
	"log/slog"
	"strings"
	"testing"

	"github.com/ubgo/sqlb"
)

// TestLogsUnlessTold: a start that keeps failing is in the app's own log, also when
// nobody thought of WithLogger.
func TestLogsUnlessTold(t *testing.T) {
	db := sql.OpenDB(&leaseDriver{})
	defer db.Close()
	o, err := New(db, sqlb.PostgresDialect{})
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	old := log.Writer() // where slog.Default writes
	log.SetOutput(&b)
	defer log.SetOutput(old)
	if o.log.Error("a line"); !strings.Contains(b.String(), "a line") {
		t.Error("without WithLogger the outbox does not use slog.Default")
	}
	if o, err = New(db, sqlb.PostgresDialect{}, WithLogger(nil)); err != nil || o.log.Enabled(t.Context(), slog.LevelError) {
		t.Errorf("WithLogger(nil) does not discard: %v", err)
	}
}
