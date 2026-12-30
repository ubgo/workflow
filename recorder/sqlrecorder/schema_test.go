package sqlrecorder

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// schemaGeneration counts the released forms of the tables. Raise it when a
// change makes them differ from the last tag's, and add the step to upgrades.
const schemaGeneration = 1

// TestSchemaFiles: testdata/schema has the tables of this package as SQL, the
// archive table included, a file per database. `task migrations:compare` reads
// them to see whether the tables changed since the last tag, so a change shows
// in the same commit. Write them again with WFTEST_UPDATE_SCHEMA=1.
func TestSchemaFiles(t *testing.T) {
	for _, d := range []Dialect{SQLite, Postgres, MySQL} {
		s, err := New(new(sql.DB), d, WithArchiveTable())
		if err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("-- sqlrecorder on %s, generation %d\n\n%s;\n", d.Name(), schemaGeneration, strings.Join(s.Schema(), ";\n\n"))
		file := filepath.Join("testdata", "schema", d.Name()+".sql")
		if os.Getenv("WFTEST_UPDATE_SCHEMA") == "1" {
			if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, []byte(want), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		got, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Errorf("%s is not what Schema gives; run this test with WFTEST_UPDATE_SCHEMA=1 and read the diff", file)
		}
	}
}
