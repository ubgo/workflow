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

	"github.com/ubgo/workflow"
)

// Only transact changes the database or holds a connection: no other code
// begins a transaction, takes a connection, or writes through the pool, and
// only write and Migrate call it.
func TestOneChokePoint(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) < 10 {
		t.Fatal(files, err)
	}
	for what, c := range map[string]struct {
		re *regexp.Regexp
		in []string // the files that may, once each
	}{
		"the pool, for more than a read": {regexp.MustCompile(`\bdb\.(Begin|Conn|Exec|Prepare|Raw)|\bsql\.Tx\b`), []string{"tx.go"}},
		"another name for the pool":      {regexp.MustCompile(`[:=]\s*s\.db\s*[\n,)]`), nil},
		"the start of a transaction":     {regexp.MustCompile(`"(BEGIN|START TRANSACTION)\b`), []string{"session.go", "session.go", "session.go", "session.go"}},
		"its end":                        {regexp.MustCompile(`"(COMMIT|ROLLBACK)\b`), []string{"session.go", "tx.go"}},
		"a call of transact":             {regexp.MustCompile(`\bs\.transact\(`), []string{"migrate.go", "tx.go", "tx.go"}},
		"a lock through the pool":        {regexp.MustCompile(`\bs\.db\..*forUpdate`), nil},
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
			t.Errorf("%s: in %v, want %v: go through write", what, got, c.in)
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

// Batches go on while each differs from the one before, whatever the prune
// did, and stop at one that comes again.
func TestBatches(t *testing.T) {
	found := [][]string{{"a", "b"}, {"b", "c"}, {"c"}, {"c"}, {"never"}}
	n := 0
	next := func() ([]workflow.RunID, error) {
		var ids []workflow.RunID
		for _, id := range found[n] {
			ids = append(ids, workflow.RunID(id))
		}
		n++
		return ids, nil
	}
	pruned := 0
	if err := batches(next, func([]workflow.RunID) error { pruned++; return nil }); err != nil || pruned != 3 || n != 4 {
		t.Fatalf("%d pruned of %d (%v)", pruned, n, err)
	}
	n = 0
	if err := batches(next, func([]workflow.RunID) error { return errHeld }); !errors.Is(err, errHeld) {
		t.Fatal(err)
	}
}
