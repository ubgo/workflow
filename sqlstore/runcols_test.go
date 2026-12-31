package sqlstore

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// written is a run's row as runRow writes it, by column.
type written map[string]any

// writtenRow is the row of a run whose columns all have a value of their own, but
// for the flags: only flag, of the flags of runCols, is set.
func writtenRow(t *testing.T, flag string) (written, *rowMeta) {
	t.Helper()
	st := &journal.RunState{}
	st.Run, st.Flow, st.Key, st.Status, st.Pin, st.LetGo = "r1", "f1", "k1", journal.RunRunning, 1, flag == "let_go"
	m := &rowMeta{runCols: runCols{
		keepKey: flag == "keep_key", library: flag == "library", paused: flag == "paused", named: flag == "named", letGo: flag == "let_go",
		queue: "q1", blocked: "b1", woken: "w1", holder: "h1", source: "s1", madeBy: "m1",
		priority: 101, recheck: 102, outside: 103, leaseUntil: 104, deadAt: 105, holds: 106, tick: 107,
	}}
	m.pin = st.Pin
	blob, err := json.Marshal(core{State: *st})
	if err != nil {
		t.Fatal(err)
	}
	row := runRow(st, m, rowTimes{wake: int64(108), claim: int64(109), dead: m.deadAt}, blob)
	out := written{}
	for i, name := range row.names {
		out[name] = row.vals[i]
	}
	return out, m
}

// scan gives the values of the columns to dest, as a driver would.
func (w written) scan(cols string) scanFunc {
	return func(dest ...any) error {
		names := strings.Split(cols, ",")
		if len(names) != len(dest) {
			return fmt.Errorf("%d columns for %d places", len(names), len(dest))
		}
		for i, name := range names {
			val, ok := w[strings.TrimPrefix(strings.TrimSpace(name), "r.")]
			if !ok {
				return fmt.Errorf("no column %q is written", name)
			}
			if err := assign(dest[i], val); err != nil {
				return fmt.Errorf("column %q: %w", name, err)
			}
		}
		return nil
	}
}

type scanFunc func(dest ...any) error

func (f scanFunc) Scan(dest ...any) error { return f(dest...) }

// assign puts val into a place of the kinds that the reads of a run's row use.
func assign(dest, val any) error {
	switch d := dest.(type) {
	case *[]byte:
		*d = val.([]byte)
		return nil
	case *string:
		var v sql.NullString
		err := v.Scan(val)
		*d = v.String
		return err
	case *int64:
		var v sql.NullInt64
		err := v.Scan(val)
		*d = v.Int64
		return err
	case sql.Scanner:
		return d.Scan(val)
	}
	return fmt.Errorf("a place of type %T", dest)
}

// Each read of a run's row names its columns and its places in two lists. A place
// that stands beside another column is found here: each column has its own value.
func TestEachColumnOfARunReachesItsField(t *testing.T) {
	for _, flag := range []string{"", "keep_key", "library", "paused", "named", "let_go"} {
		row, m := writtenRow(t, flag)

		_, got, err := scanLocked(row.scan(lockCols).Scan)
		if err != nil {
			t.Fatalf("lockCols: %v", err)
		}
		if got.runCols != m.runCols || got.claimAt != 109 || got.ended {
			t.Errorf("flag %q: a locked read gives %+v, claim_at %d, ended %v; want %+v, 109, false", flag, got.runCols, got.claimAt, got.ended, m.runCols)
		}

		cols, full, ok := strings.Cut((&Store{}).rowCols(), "(SELECT")
		if !ok || strings.Contains(full, ", ") {
			t.Fatalf("the full key is not the last of rowCols: %s", full)
		}
		row["full"] = "the key"
		r, err := scanRow(row.scan(cols + "full"))
		if err != nil {
			t.Fatalf("rowCols: %v", err)
		}
		if r.ID != "r1" || r.Flow != "f1" || r.Key != "k1" || r.Status != journal.RunRunning || r.Queue != "q1" || r.Priority != 101 ||
			r.Node != "h1" || r.Source != "s1" || !r.LeaseEnd.Equal(time.Unix(0, 104)) || !r.Tick.Equal(time.Unix(0, 107)) ||
			r.KeepKey != (flag == "keep_key") || r.LibraryKey != (flag == "library") {
			t.Errorf("flag %q: a read gives %+v", flag, r)
		}
	}
	// A run held down for a dead one above it reads back as that.
	row, _ := writtenRow(t, "")
	row["dead_at"] = int64(math.MaxInt64)
	if _, got, err := scanLocked(row.scan(lockCols).Scan); err != nil || got.deadAt != heldDown {
		t.Errorf("held down: %v, %v", got, err)
	}
}
