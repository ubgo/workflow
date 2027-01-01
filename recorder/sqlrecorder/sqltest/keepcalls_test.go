package sqltest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// hooked is a store on the rig's tables whose statements go through hook, and
// whose sessions on Postgres carry the rig's prefix as their name (waiting).
func (r rig) hooked(t *testing.T, hook func(query string, do func() error) error) *sqlrecorder.Store {
	t.Helper()
	dsn := r.dsn
	if r.dialect.Name() == "postgres" {
		dsn += "&application_name=" + r.prefix
	}
	db := sql.OpenDB(&hookConnector{r.db.Driver(), dsn, hook})
	t.Cleanup(func() { db.Close() })
	return r.store(t, db)
}

// callsOf is the keys of a run's calls in the archive and in the store.
func (r rig) callsOf(t *testing.T, id workflow.RunID) (archived, stored []string) {
	t.Helper()
	got, err := r.Archived(context.Background(), id)
	if err != nil && !errors.Is(err, workflow.ErrNotFound) {
		t.Fatal(err)
	}
	for _, c := range got.Calls {
		archived = append(archived, c.Key)
	}
	rows, err := r.db.Query("SELECT ckey FROM " + r.prefix + "calls WHERE run_id = '" + string(id) + "'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			t.Fatal(err)
		}
		stored = append(stored, k)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return archived, stored
}

// A call whose write found no row of its run, and stands still before its
// insert while the run's row lands, already past its age, and a prune comes
// to its first delete, is never deleted unread: it is in the archive or still
// in the store.
func TestPruneKeepsACallItDidNotRead(t *testing.T) {
	insert, remove := regexp.MustCompile(`insert into \w+calls`), regexp.MustCompile(`delete `)
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		arrived, land, deleting, wrote := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		var once, first sync.Once
		put := r.hooked(t, func(q string, do func() error) error {
			if insert.MatchString(q) {
				once.Do(func() { close(arrived); <-land })
			}
			return do()
		})
		calls := make(chan error, 1)
		go func() {
			err := put.PutCalls(ctx, "a", []recorder.Call{{Instance: "i", Attempt: 1, Key: "late#0", Status: journal.StatusDone, At: pruneAt}})
			close(wrote)
			calls <- err
		}()
		<-arrived
		if err := r.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: at, Ended: at}}); err != nil {
			t.Fatal(err)
		}
		prune := r.hooked(t, func(q string, do func() error) error {
			if remove.MatchString(q) {
				first.Do(func() {
					close(deleting)
					// the write lands, or waits for a lock of the prune's
					if err := r.waitsOr(1, isClosed(wrote)); err != nil {
						t.Error(err)
					}
				})
			}
			return do()
		})
		pruned := make(chan error, 1)
		go func() { _, err := prune.Prune(ctx, pruneAt, dropAfterHour); pruned <- err }()
		stands := r.waitsOr(1, isClosed(deleting)) // it is there, or waits for the write
		close(land)
		if err := errors.Join(<-calls, <-pruned, stands); err != nil {
			t.Fatal(err)
		}
		archived, stored := r.callsOf(t, "a")
		if !slices.Contains(archived, "late#0") && !slices.Contains(stored, "late#0") {
			t.Fatalf("the call is gone: archived %q, stored %q", archived, stored)
		}
	}, servers...)
}

// A call whose write found no row, and lands after its run was trimmed, makes
// the run due for trimming again: it is not kept past its age.
func TestALateCallIsTrimmedToo(t *testing.T) {
	insert := regexp.MustCompile(`insert into \w+calls`)
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		arrived, land := make(chan struct{}), make(chan struct{})
		var once sync.Once
		put := r.hooked(t, func(q string, do func() error) error {
			if insert.MatchString(q) {
				once.Do(func() { close(arrived); <-land })
			}
			return do()
		})
		calls := make(chan error, 1)
		go func() {
			calls <- put.PutCalls(ctx, "a", []recorder.Call{{Instance: "i", Attempt: 1, Key: "late#0", Status: journal.StatusDone, At: at}})
		}()
		<-arrived
		if err := r.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: at, Ended: at}}); err != nil {
			t.Fatal(err)
		}
		prune := r.hooked(t, func(_ string, do func() error) error { return do() })
		pruned, ended := make(chan error, 1), make(chan struct{})
		go func() {
			_, err := prune.Prune(ctx, pruneAt, trimAfterHour)
			pruned <- err
			close(ended)
		}()
		stands := r.waitsOr(1, isClosed(ended)) // it is through, or waits for the write
		close(land)
		if err := errors.Join(<-calls, <-pruned, stands); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Prune(ctx, pruneAt, trimAfterHour); err != nil {
			t.Fatal(err)
		}
		if _, stored := r.callsOf(t, "a"); len(stored) != 0 {
			t.Fatalf("%q is kept past its age", stored)
		}
	}, servers...)
}

// slipConnector opens connections that run slip, on their own, right before
// each statement that matches before.
type slipConnector struct {
	drv    driver.Driver
	dsn    string
	before *regexp.Regexp
	slip   string
}

func (c *slipConnector) Driver() driver.Driver { return c.drv }

func (c *slipConnector) Connect(context.Context) (driver.Conn, error) {
	in, err := c.drv.Open(c.dsn)
	return &slipConn{in, c}, err
}

type slipConn struct {
	driver.Conn
	c *slipConnector
}

func (c *slipConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	in := c.Conn.(driver.ExecerContext)
	if c.c.before.MatchString(strings.ToLower(q)) {
		if _, err := in.ExecContext(ctx, c.c.slip, nil); err != nil {
			return nil, err
		}
	}
	return in.ExecContext(ctx, q, args)
}

func (c *slipConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
}

// Whatever locks the writes and a prune hold, a prune deletes only the calls
// it read: here a call appears behind its back, in its own transaction, right
// before the first delete. The run is kept, named, and pruned the next time.
func TestPruneDeletesOnlyWhatItRead(t *testing.T) {
	remove := regexp.MustCompile(`delete .*calls`)
	for name, c := range map[string]struct {
		setup func(t *testing.T, r rig)
		ret   recorder.Retention
	}{
		"drop":   {func(t *testing.T, r rig) { r.ended(t, "a", at); r.call(t, "a", "a#0", at) }, dropAfterHour},
		"trim":   {func(t *testing.T, r rig) { r.ended(t, "a", at); r.call(t, "a", "a#0", at) }, trimAfterHour},
		"orphan": {func(t *testing.T, r rig) { r.call(t, "a", "a#0", at) }, dropAfterHour},
	} {
		t.Run(name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, r rig) {
				ctx := context.Background()
				c.setup(t, r)
				db := sql.OpenDB(&slipConnector{r.db.Driver(), r.dsn, remove, r.addCall("a", "late#0", fmt.Sprint(pruneAt.UnixNano()))})
				defer db.Close()
				s := r.store(t, db, sqlrecorder.WithRetries(0))
				res, err := s.Prune(ctx, pruneAt, c.ret)
				if err == nil || !strings.Contains(err.Error(), "run a: ") && !strings.Contains(err.Error(), "orphan a: ") {
					t.Fatalf("the error %v does not name the run", err)
				}
				if res.Deleted+res.Trimmed+res.Orphans != 0 {
					t.Fatalf("result %+v", res)
				}
				if archived, stored := r.callsOf(t, "a"); !slices.Contains(stored, "a#0") || len(archived) != 0 {
					t.Fatalf("archived %q, stored %q", archived, stored)
				}
				if _, err := r.Prune(ctx, pruneAt, c.ret); err != nil {
					t.Fatalf("the next prune: %v", err)
				}
			}, everyone...)
		})
	}
}

// Writes of calls and runs and prunes, at random over few runs: at the end
// every call whose write answered nil is in the store or in the archive, or
// was of an age the retention names. It goes on for 3 seconds, and on a slow
// machine until enough happened to tell, for a minute at most. RECORDER_RACE
// makes it longer ("10m").
func TestEveryCallIsAccountedFor(t *testing.T) {
	lasts := 3 * time.Second
	if v := os.Getenv("RECORDER_RACE"); v != "" {
		var err error
		if lasts, err = time.ParseDuration(v); err != nil {
			t.Fatal(err)
		}
	}
	ret := recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}, PerFlow: map[string]recorder.Rule{"trim": {Calls: time.Hour, Runs: 1000 * time.Hour}}}
	flows := []string{"drop", "keep", "trim"}
	atOnce(t, func(t *testing.T, r rig) {
		const runs = 6 // two of each flow at a time
		type key struct {
			run workflow.RunID
			key string
		}
		var mu sync.Mutex
		wrote := map[key]bool{}
		dropped, trimmedRuns := 0, 0
		enough := func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(wrote) >= 50 && (r.dialect.Name() == "sqlite" || dropped > 0 && trimmedRuns > 0)
		}
		start := time.Now()
		goesOn := func() bool {
			took := time.Since(start)
			return took < lasts || took < time.Minute && !enough()
		}
		var wg sync.WaitGroup
		spawn := func(f func()) {
			wg.Add(1)
			go func() { defer wg.Done(); f() }()
		}
		failed := make(chan error, 100)
		var gaveUp atomic.Int64
		tell := func(err error) {
			if errors.Is(err, context.DeadlineExceeded) { // SQLite has no queue, and one writer of many may never get its turn
				gaveUp.Add(1)
				return
			}
			select {
			case failed <- err:
			default:
			}
		}
		// the runs in play move on, so a run is born, ends and is pruned
		// over and over
		pick := func() (workflow.RunID, string) {
			n := int(time.Since(start)/(150*time.Millisecond))*runs + rand.IntN(runs*2)
			return workflow.RunID(fmt.Sprintf("r%d", n)), flows[n%len(flows)]
		}
		for w := range 6 {
			spawn(func() {
				for i := 0; goesOn(); i++ {
					id, _ := pick()
					var cs []recorder.Call
					for n := range 1 + rand.IntN(3) {
						cs = append(cs, recorder.Call{Instance: "i", Attempt: 1, Key: fmt.Sprintf("w%d-%d-%d#0", w, i, n), Status: journal.StatusDone, At: pruneAt})
					}
					if err := r.PutCalls(context.Background(), id, cs); err != nil {
						tell(fmt.Errorf("put calls: %w", err))
						continue
					}
					mu.Lock()
					for _, c := range cs {
						wrote[key{id, c.Key}] = true
					}
					mu.Unlock()
				}
			})
		}
		for range 2 {
			spawn(func() {
				for goesOn() {
					id, flow := pick()
					ended := at
					if flow == "keep" {
						ended = pruneAt
					}
					if err := r.PutRun(context.Background(), recorder.RunWrite{Run: recorder.Run{ID: id, Flow: flow, Status: workflow.StatusDone, At: pruneAt, Ended: ended}}); err != nil {
						tell(fmt.Errorf("put run: %w", err))
					}
				}
			})
		}
		for range 2 {
			spawn(func() {
				for goesOn() {
					res, err := r.Prune(context.Background(), pruneAt, ret)
					if err != nil {
						tell(fmt.Errorf("prune: %w", err)) // it may keep a run, never lose one
					}
					mu.Lock()
					dropped += res.Deleted
					trimmedRuns += res.Trimmed
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		close(failed)
		for err := range failed {
			t.Errorf("%v", err)
		}
		is := map[key]bool{}
		note := func(run workflow.RunID, k string) { is[key{run, k}] = true }
		rows, err := r.db.Query("SELECT run_id, ckey FROM " + r.prefix + "calls")
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id, k string
			if err := rows.Scan(&id, &k); err != nil {
				t.Fatal(err)
			}
			note(workflow.RunID(id), k)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
		inStore, archived, trimmed, lost := len(is), map[workflow.RunID]bool{}, 0, 0
		for k := range wrote {
			if !archived[k.run] {
				archived[k.run] = true
				got, err := r.Archived(context.Background(), k.run)
				if err != nil && !errors.Is(err, workflow.ErrNotFound) {
					t.Fatal(err)
				}
				for _, c := range got.Calls {
					note(k.run, c.Key)
				}
			}
			var n int
			_, _ = fmt.Sscanf(string(k.run), "r%d", &n)
			switch {
			case is[k]:
			case flows[n%len(flows)] == "trim": // the run ended long before: past its Calls age
				trimmed++
			default:
				if lost++; lost < 10 {
					t.Errorf("call %s of run %s (%s) is nowhere", k.key, k.run, flows[n%len(flows)])
				}
			}
		}
		t.Logf("%d calls written: %d in the store, %d archived, %d trimmed by age, %d lost; %d runs dropped, %d trimmed; %d writes or prunes gave up", len(wrote), inStore, len(is)-inStore, trimmed, lost,
			dropped, trimmedRuns, gaveUp.Load())
		if !enough() {
			t.Error("too little happened to tell anything")
		}
	}, everyone...)
}

// A run with more calls than one transaction of a trim drops is trimmed
// whole, and marked only then.
func TestTrimOfABigRun(t *testing.T) {
	atOnce(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		r.ended(t, "a", at)
		for n := range 13 { // doubled each time: 8192 calls, more than a part
			key := fmt.Sprintf("ckey || '-%d'", n)
			if r.dialect.Name() == "mysql" {
				key = fmt.Sprintf("CONCAT(ckey, '-%d')", n)
			}
			q := strings.Replace(r.addCall("a", "K", fmt.Sprint(at.UnixNano())), "'K'", key, 1)
			r.exec(t, strings.TrimSuffix(q, " AND ckey = 'a#0'"))
		}
		start := time.Now()
		res, err := r.Prune(ctx, pruneAt, trimAfterHour)
		if err != nil || res.Trimmed != 1 {
			t.Fatalf("result %+v (%v)", res, err)
		}
		t.Logf("8192 calls in %s", time.Since(start).Round(time.Millisecond))
		if got, err := r.Run(ctx, "a"); err != nil || len(got.Calls) != 0 || !got.Trimmed {
			t.Fatalf("%d calls left, trimmed %v (%v)", len(got.Calls), got.Trimmed, err)
		}
	}, everyone...)
}

// The tables hold any text whatever the character set of the MySQL database
// they are made in.
func TestAnyDatabaseCharacterSet(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		name := r.prefix + "latin"
		r.exec(t, "CREATE DATABASE "+name+" CHARACTER SET latin1")
		t.Cleanup(func() { r.exec(t, "DROP DATABASE "+name) })
		db, err := sql.Open(r.engine.driver, strings.Replace(r.dsn, "/workflow", "/"+name, 1))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		s := r.store(t, db)
		if err := s.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		const text = "sipariş-日本-🙂"
		if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Flow: "f", Key: text, Labels: map[string]string{text: text}, Status: workflow.StatusDone, At: at}}); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Run(ctx, "a"); err != nil || got.Key != text || got.Labels[text] != text {
			t.Fatalf("read back %q %q (%v)", got.Key, got.Labels, err)
		}
	}, "mysql")
}
