package sqlrecorder

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Only transact takes a connection, and only conn sends a statement: no other
// code of the package names the pool or a connection of database/sql.
func TestOneChokePoint(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) < 10 {
		t.Fatal(files, err)
	}
	for what, c := range map[string]struct {
		re *regexp.Regexp
		in []string // the files that may, once each
	}{
		"the pool":                   {regexp.MustCompile(`\.db\b|\bdb\.[A-Z]`), []string{"tx.go"}},
		"a statement":                {regexp.MustCompile(`\.(Exec|Query|QueryRow|Prepare|Begin|Raw)(Context|Tx)?\(`), []string{"conn.go", "conn.go", "conn.go", "conn.go", "tx.go"}},
		"the start of a transaction": {regexp.MustCompile(`"(BEGIN|START TRANSACTION)\b`), []string{"session.go", "session.go", "session.go", "session.go"}},
		"its end":                    {regexp.MustCompile(`"(COMMIT|ROLLBACK)\b`), []string{"conn.go", "conn.go", "session.go"}},
		"a call of transact":         {regexp.MustCompile(`\bs\.transact\(`), []string{"migrate.go", "migrate.go", "tx.go", "tx.go"}},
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
			t.Errorf("%s: in %v, want %v: go through write or read", what, got, c.in)
		}
	}
}

// A pause ends when its ctx does.
func TestPauseEndsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if pause(ctx, time.Hour) || pause(ctx, 0) {
		t.Fatal("the pause went on after its ctx ended")
	}
	if !pause(context.Background(), time.Microsecond) {
		t.Fatal("a pause that ran out reported an ended ctx")
	}
}

// What outlives a ctx ends one write timeout after it, and not before the
// ctx did; with no timeout it does not end.
func TestOutlive(t *testing.T) {
	const timeout = 100 * time.Millisecond
	ctx, end := context.WithCancel(context.Background())
	out, cancel := (&Store{timeout: timeout}).outlive(ctx)
	defer cancel()
	never, cancel := (&Store{}).outlive(ctx)
	defer cancel()
	if !pause(out, 3*timeout) {
		t.Fatal("it ended while its ctx lived")
	}
	end()
	if start := time.Now(); pause(out, 50*timeout) || time.Since(start) < timeout {
		t.Fatalf("it ended after %s, want %s", time.Since(start), timeout)
	}
	if cause := context.Cause(out); !errors.Is(cause, errSlow) || !errors.Is(cause, context.Canceled) {
		t.Fatal(cause)
	}
	if never.Err() != nil {
		t.Fatal("with no write timeout it ended")
	}
}
