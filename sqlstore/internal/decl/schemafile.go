package decl

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ubgo/sqlb/contrib/migrate"
)

// CheckSchemaFile compares the tables of c with testdata/schema/<engine>.sql of the package
// whose test calls it, so a changed declaration shows in the diff and to the task
// migrations:compare. WFTEST_UPDATE_SCHEMA=1 writes the file first; when the last release
// has other tables, raise the package's Generation too.
func CheckSchemaFile(engine string, c migrate.Contribution) error {
	script, err := migrate.Install(c)
	if err != nil {
		return err
	}
	want := fmt.Sprintf("-- %s on %s, generation %d\n\n%s;\n", c.Owner, engine, c.Generation, strings.Join(script.SQL(), ";\n\n"))
	file := filepath.Join("testdata", "schema", engine+".sql")
	if os.Getenv("WFTEST_UPDATE_SCHEMA") == "1" {
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(file, []byte(want), 0o644); err != nil {
			return err
		}
	}
	got, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	if string(got) != want {
		return fmt.Errorf("%s is not what the declarations give; run this test with WFTEST_UPDATE_SCHEMA=1 and read the diff", file)
	}
	return nil
}
