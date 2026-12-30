package memory

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestDropTables drops the tables the suites left on Postgres, and fails when
// they left none: then nothing ran on it.
func TestDropTables(t *testing.T) {
	dir, dsn := os.Getenv(EnvDir), os.Getenv(enginetest.EnvPostgres)
	if dir == "" || dsn == "" {
		t.Skip("run by task test:onsql, on Postgres")
	}
	files, err := filepath.Glob(filepath.Join(dir, "runs*", prefixFile))
	if err != nil || len(files) == 0 {
		t.Fatalf("no store was opened on Postgres (%v)", err)
	}
	for _, f := range files {
		p, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		enginetest.DropPrefix(t, dsn, string(p))
	}
	t.Logf("%d stores", len(files))
}
