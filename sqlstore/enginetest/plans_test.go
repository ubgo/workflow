package enginetest_test

import (
	"database/sql"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestNoStatementWalksAllRuns (SQLite): no statement that the conformance suite makes the
// store send reads every run, or every record of them, to find a few, by its plan and not by its time. Without
// statistics SQLite chooses between two indexes by little things, such as how wide the table
// is and how long a list: one more column made each look for the children of a run walk all
// runs. So each statement is planned with lists of several lengths, on the table as it is and
// on wider ones, before the first statistics and with those of many runs.
func TestNoStatementWalksAllRuns(t *testing.T) {
	e := enginetest.SQLite()
	sent := sentStatements(t, e)
	if len(sent) < 60 { // 87 when this was written
		t.Fatalf("the suite sent %d kinds of statements on runs: too few to say anything", len(sent))
	}
	t.Logf("%d kinds of statements", len(sent))
	for _, c := range []struct {
		name string
		add  int  // columns
		rows bool // and statistics of them
	}{{"as it is", 0, false}, {"one column more", 1, false}, {"20 columns more", 20, false}, {"many runs", 0, true}} {
		t.Run(c.name, func(t *testing.T) {
			r := newPruneRig(t, e)
			runs, db := e.Table(r.loc, "runs"), r.s.DB()
			db.SetMaxOpenConns(1)
			for i := range c.add {
				if _, err := db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN more%d INTEGER", runs, i)); err != nil {
					t.Fatal(err)
				}
			}
			if c.rows {
				cloneRun(t, r.s, runs, string(r.done("", false)), 20_000)
				for _, q := range []string{ // most runs have a key, and half of them are children
					"UPDATE " + runs + " SET key_ref = 'k' || rowid, parent = CASE WHEN rowid % 2 = 0 THEN 'p' || (rowid / 10) END WHERE id LIKE 'c%'",
					"ANALYZE",
				} {
					if _, err := db.Exec(q); err != nil {
						t.Fatal(err)
					}
				}
				db.SetMaxIdleConns(0) // a connection to SQLite reads the statistics when it opens
				db.SetMaxIdleConns(1)
			}
			for _, q := range sent {
				for _, n := range []int{1, 2, 4, 50, 256} {
					long := withLists(q, n)
					if line := walksAll(t, db, []string{runs, e.Table(r.loc, "records")}, long); line != "" {
						t.Errorf("with lists of %d: %q in the plan of\n%s", n, line, q)
						break
					}
					if long == q && n > 1 {
						break // it has no list
					}
				}
			}
		})
	}
}

// stillWalks are parts of the statements that do read all runs, each with the reason.
var stillWalks = map[string]string{
	"SELECT b.id, c.rev, c.data": "openBelow, for a prune of old generations: SQLite turns its joins round",
}

// sentStatements are the statements on the runs table that the conformance suite makes the
// store send, each once, with lists of one.
func sentStatements(t *testing.T, e enginetest.Engine) []string {
	t.Helper()
	var mu sync.Mutex
	sent := map[string]bool{}
	f := func(table string) *faults {
		return &faults{every: func(q string) {
			if !strings.Contains(q, table) || strings.HasPrefix(q, "INSERT") || !strings.Contains(q, "WHERE") {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			sent[withLists(q, 1)] = true
		}}
	}
	t.Run("the suite", func(t *testing.T) {
		slots := caseSlots{room: make(chan struct{}, 10), stores: map[string]int{}}
		backendtest.Suite(t, backendtest.Harness{Parallel: true, New: func(t *testing.T, c clock.Clock) backend.Backend {
			slots.take(t)
			loc := e.Loc(t)
			healthy := e.Open(t, loc)
			s := openFaulty(t, e, healthy, loc+"?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)", loc, f(e.Table(loc, "runs")), sqlstore.WithClock(c))
			s.DB().SetMaxOpenConns(4)
			return s.Backend()
		}})
	})
	return slices.Sorted(maps.Keys(sent))
}

var aList = regexp.MustCompile(`\(\?(, ?\?)*\)`)

// withLists is q with n values in each of its lists.
func withLists(q string, n int) string {
	return aList.ReplaceAllString(q, "("+strings.TrimSuffix(strings.Repeat("?, ", n), ", ")+")")
}

// walksAll is the line in the plan of q that reads all of one of the tables: one that goes
// through it or an index of it from end to end, or that looks into an index for what nearly
// every run has (pruned and paused are 0) and for nothing else. "" when there is none.
func walksAll(t *testing.T, db *sql.DB, tables []string, q string) string {
	t.Helper()
	for part := range stillWalks {
		if strings.Contains(q, part) {
			return ""
		}
	}
	names := map[string]bool{}
	for _, table := range tables {
		names[table] = true
		for _, m := range regexp.MustCompile(regexp.QuoteMeta(table)+`"? (\w+)`).FindAllStringSubmatch(q, -1) {
			names[m[1]] = true
		}
	}
	firsts := len(firstEntry.FindAllString(q, -1))
	rows, err := db.Query("EXPLAIN QUERY PLAN "+q, make([]any, strings.Count(q, "?"))...)
	if err != nil {
		t.Fatalf("%v: the plan of\n%s", err, q)
	}
	defer rows.Close()
	bad := ""
	for rows.Next() {
		var id, parent, unused int
		var line string
		if err := rows.Scan(&id, &parent, &unused, &line); err != nil {
			t.Fatal(err)
		}
		word := strings.Fields(line)
		if len(word) < 2 || !names[word[1]] {
			continue
		}
		if word[0] == "SCAN" && strings.Contains(line, " INDEX ") && firsts > 0 {
			firsts--
			continue
		}
		if bad == "" && (word[0] == "SCAN" || findsNothing.MatchString(line)) {
			bad = line
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return bad
}

// firstEntry is where a walk from one value of an index to the next begins: the plan calls
// the read of the first entry a scan.
var firstEntry = regexp.MustCompile(`\(SELECT ([\w, ]+) FROM \S+( WHERE \w+ IS NOT NULL)?\s+ORDER BY [\w, ]+ LIMIT 1\)`)

var findsNothing = regexp.MustCompile(`\((pruned|paused)=\?( AND (pruned|paused)=\?)*\)$`)
