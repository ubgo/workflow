package decl

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// LongestPrefix is a table prefix as long as dbx.CheckName takes one, for CheckNames.
var LongestPrefix = strings.Repeat("a", 30) + "_"

// namePattern finds a name of a table, an index or a constraint where it is made.
var namePattern = regexp.MustCompile(`(TABLE|INDEX|CONSTRAINT)(?: IF NOT EXISTS)? "([^"]+)"`)

// CheckNames is the test that Postgres keeps each name that c makes, whole, and that no two
// are one. Give it the tables under LongestPrefix.
func CheckNames(c migrate.Contribution) error {
	script, err := migrate.Install(c)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, q := range script.SQL() {
		for _, m := range namePattern.FindAllStringSubmatch(q, -1) {
			name := m[2]
			if len(name) > dbx.MaxName {
				return fmt.Errorf("the name %s has %d bytes, and Postgres keeps %d", name, len(name), dbx.MaxName)
			}
			if seen[name] {
				return fmt.Errorf("two things are called %s", name)
			}
			seen[name] = true
		}
	}
	if want := 2 * len(c.Tables); len(seen) < want && len(c.Tables) > 1 {
		return fmt.Errorf("%d names found in %d tables: the pattern no longer fits the SQL", len(seen), len(c.Tables))
	}
	return nil
}
