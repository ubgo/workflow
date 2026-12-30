package outbox

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
)

// TestSchemaFiles: testdata/schema has the tables of this package as SQL, a
// file per database. `task migrations:compare` reads them to see whether the
// tables changed since the last tag, so a change of a declaration shows in the
// same commit. Write them again with WFTEST_UPDATE_SCHEMA=1, and raise
// Generation when the last tag has other tables.
func TestSchemaFiles(t *testing.T) {
	for _, d := range []sqlb.Dialect{sqlb.PostgresDialect{}, sqlb.SQLiteDialect{}} {
		engine := sqlb.DialectName(d)
		o, err := build(nil, d, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := o.Contribution()
		script, err := migrate.Install(c)
		if err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("-- %s on %s, generation %d\n\n%s;\n", c.Owner, engine, c.Generation, strings.Join(script.SQL(), ";\n\n"))
		file := filepath.Join("testdata", "schema", engine+".sql")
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
			t.Errorf("%s is not what the declarations give; run this test with WFTEST_UPDATE_SCHEMA=1 and read the diff", file)
		}
	}
}
