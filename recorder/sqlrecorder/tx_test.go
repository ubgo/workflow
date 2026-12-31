package sqlrecorder

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Only transact takes a connection, and only Conn sends a statement. The
// compiler holds the store to it: dbconn hands out neither the pool nor a
// connection of database/sql. This looks at what the compiler cannot see: the
// code inside dbconn, New, which is given the pool, and the text of the
// statements, since a transaction begins and ends in dbconn alone.
func TestOneChokePoint(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) < 10 {
		t.Fatal(files, err)
	}
	inner, err := filepath.Glob("internal/dbconn/*.go")
	if err != nil || len(inner) < 4 {
		t.Fatal(inner, err)
	}
	files = append(files, inner...)
	for what, c := range map[string]struct {
		re *regexp.Regexp
		in []string // the files that may, once each
	}{
		"the pool":                   {regexp.MustCompile(`\.db\b|\bdb\.[A-Z]`), []string{"internal/dbconn/tx.go"}},
		"a statement":                {regexp.MustCompile(`\.(Exec|Query|QueryRow|Prepare|Begin|Raw)(Context|Tx)?\(`), []string{"internal/dbconn/conn.go", "internal/dbconn/conn.go", "internal/dbconn/conn.go", "internal/dbconn/conn.go", "internal/dbconn/tx.go"}},
		"the start of a transaction": {regexp.MustCompile(`"(BEGIN|START TRANSACTION)\b`), []string{"internal/dbconn/session.go", "internal/dbconn/session.go", "internal/dbconn/session.go", "internal/dbconn/session.go"}},
		"its end":                    {regexp.MustCompile(`"(COMMIT|ROLLBACK)\b`), []string{"internal/dbconn/conn.go", "internal/dbconn/conn.go", "internal/dbconn/session.go"}},
		"a call of transact":         {regexp.MustCompile(`\.transact\(`), []string{"internal/dbconn/tx.go", "internal/dbconn/tx.go", "internal/dbconn/tx.go", "internal/dbconn/tx.go"}},
	} {
		var got []string
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			src, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			for range c.re.FindAll(src, -1) {
				got = append(got, f)
			}
		}
		if strings.Join(got, " ") != strings.Join(c.in, " ") {
			t.Errorf("%s: in %v, want %v: go through Pool.Write or Pool.Read", what, got, c.in)
		}
	}
}
