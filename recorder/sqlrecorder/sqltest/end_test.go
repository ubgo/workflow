package sqltest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A batch the archive took is deleted though the prune's ctx ended, and no
// other batch is handed over.
func TestArchivedBatchIsDeletedAfterTheEnd(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		for i := range 5 {
			r.ended(t, workflow.RunID(fmt.Sprintf("r%d", i)), at)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ret := recorder.Retention{Rule: dropAfterHour.Rule, Batch: 3, Archive: func(context.Context, []recorder.Run) error { cancel(); return nil }}
		if res, err := r.Prune(ctx, pruneAt, ret); !errors.Is(err, context.Canceled) || res.Archived != 3 || res.Deleted != 3 {
			t.Fatalf("%+v %v", res, err)
		}
	}, everyone...)
}

// It goes on for one write timeout at most, however many runs of the batch
// are held; the next prune hands over what is left.
func TestArchivedBatchHasOneWriteTimeoutAfterTheEnd(t *testing.T) {
	t.Parallel()
	atOnce(t, func(t *testing.T, r rig) {
		for i := range 6 {
			r.ended(t, workflow.RunID(fmt.Sprintf("r%d", i)), at)
		}
		tx, err := r.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.Exec("SELECT * FROM " + r.prefix + "runs WHERE id <> 'r0' FOR UPDATE"); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		handed := 0
		ret := recorder.Retention{Rule: dropAfterHour.Rule, Archive: func(_ context.Context, runs []recorder.Run) error {
			handed = len(runs)
			return nil
		}}
		// the end comes in the middle of a run's write: the database ends a
		// wait after one second, MySQL within two, and a write ends after three
		const bound = 3 * time.Second
		db, steps := r.watched(t)
		s := r.store(t, db, sqlrecorder.WithWriteTimeout(bound))
		var res recorder.PruneResult
		done := make(chan error, 1)
		go func() {
			var err error
			res, err = s.Prune(ctx, pruneAt, ret)
			done <- err
		}()
		come(t, steps, gaveUpWait, done) // the batch is handed over, and the prune waits for the first run that is held
		end := time.Now()
		cancel()
		err = <-done
		if took := time.Since(end); !errors.Is(err, context.Canceled) || res.Deleted != 1 || handed != 6 || took < bound || took > bound+slack {
			t.Fatalf("%s after the end: %+v, %d handed over, %v", took, res, handed, err)
		}
		_ = tx.Rollback()
		if res, err = s.Prune(context.Background(), pruneAt, ret); err != nil || res.Deleted != 5 || handed != 5 {
			t.Fatalf("the next prune: %+v, %d handed over, %v", res, handed, err)
		}
	})
}

// With the default write timeout, the row a write holds is free 10 seconds
// after the server last heard from it, at a statement or while it sends. That
// the server is told 10 seconds is looked at in what it is sent, at a statement; the clock
// only shows that it acts on it, with room for a busy machine.
func TestSilentLineAtTheDefaultTimeout(t *testing.T) {
	t.Parallel()
	told := map[string]*regexp.Regexp{
		"postgres": regexp.MustCompile(`idle_in_transaction_session_timeout = 10000;.*'tcp_user_timeout', '10000'`),
		"mysql":    regexp.MustCompile(`session wait_timeout = 10, session net_read_timeout = 10, session net_write_timeout = 10$`),
	}
	const most = 30 * time.Second
	for name, f := range map[string]fault{"at a statement": {word: change, silent: true}, "while the server sends": {flood: 1 << 20, silent: true}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			atOnce(t, func(t *testing.T, r rig) {
				f, ret := f, dropAfterHour
				f.after = told[r.dialect.Name()]
				if f.flood > 0 { // the calls go over the line for Archive alone, and are locked when they are read again
					f.after, ret.Archive = regexp.MustCompile(`runs where id = \S+ for update`), archiveNothing
				}
				r.body = make([]byte, 24<<20)
				endedRun(t, r)
				s, heal := r.probe(t, way{line: func(operation) *fault { return &f },
					limit: sqlrecorder.DefaultWriteTimeout}, operation{})
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan error, 1)
				go func() { _, err := s.Prune(ctx, pruneAt, ret); done <- err }()
				defer func() { cancel(); <-done }()
				select {
				case <-r.line.broke:
				case <-time.After(most):
					t.Fatal("the line did not go silent: the server was not told 10 seconds, or the prune did not come so far")
				}
				heard := *r.line.heard.Load()
				wait, stop := context.WithDeadline(context.Background(), heard.Add(most))
				defer stop()
				tx, err := r.db.BeginTx(wait, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback() }()
				if _, err := tx.ExecContext(wait, r.lockRun("a")); err != nil {
					t.Fatalf("the row is not free %s after the server last heard from the prune: %v", time.Since(heard), err)
				}
				if took := time.Since(heard); took < 9*time.Second {
					t.Fatalf("the row was free after %s", took)
				} else {
					t.Logf("free after %s", took)
				}
				heal()
			})
		})
	}
}

// A big write that needs longer than the 10 seconds of a silent line to be sent
// is not cut: the server waits for it as long as a write may take. Before, it was
// sent again from its start, and cut again, until the write timeout was over.
func TestABigWriteOnASlowLineGetsIn(t *testing.T) {
	t.Parallel()
	const past = 11 // seconds, more than the server gives a small write
	waits := map[string]string{
		"postgres": "SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = '%s' AND state = 'idle in transaction' " +
			"AND clock_timestamp() - state_change > interval '%d s'",
		"mysql": "SELECT COUNT(*) FROM performance_schema.session_connect_attrs a JOIN performance_schema.threads h ON h.processlist_id = a.processlist_id " +
			"WHERE a.attr_name = 'probe' AND a.attr_value = '%s' AND h.processlist_time > %d",
	}
	atOnce(t, func(t *testing.T, r rig) {
		s, heal := r.probe(t, way{line: func(operation) *fault { return &fault{stall: true} },
			limit: sqlrecorder.DefaultWriteTimeout, opts: []sqlrecorder.Option{sqlrecorder.WithRetries(0)}}, operation{})
		calls := twoCalls(at)
		calls[0].Output = make([]byte, 4<<20)
		done := make(chan error, 1)
		go func() { done <- s.PutCalls(context.Background(), "a", calls) }()
		select {
		case <-r.line.broke:
		case err := <-done:
			t.Fatalf("the line never stalled: %v", err)
		}
		waiting := fmt.Sprintf(waits[r.dialect.Name()], r.prefix, past)
		if !eventually(25*time.Second, func() bool {
			select {
			case err := <-done:
				t.Fatalf("the write ended while the line stalled: %v", err)
			default:
			}
			var n int
			if err := r.db.QueryRow(waiting).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n > 0
		}) {
			t.Fatalf("no session of the write waited for more than %d seconds", past)
		}
		heal()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}, servers...)
}

// commitConnector opens connections that hand the ctx of each COMMIT to at,
// right before it is sent.
type commitConnector struct {
	driver.Connector
	at func(ctx context.Context)
}

func (c commitConnector) Connect(ctx context.Context) (driver.Conn, error) {
	in, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return commitConn{in.(*hookConn), c.at}, nil
}

type commitConn struct {
	*hookConn
	at func(ctx context.Context)
}

func (c commitConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if query == "COMMIT" {
		c.at(ctx)
	}
	return c.hookConn.ExecContext(ctx, query, args)
}

// A PutCalls has one write timeout for all of its calls, however many
// transactions they take: each works towards the same moment, and when that
// comes in the second, the third does not begin.
func TestPutCallsHasOneWriteTimeout(t *testing.T) {
	atOnce(t, func(t *testing.T, r rig) {
		calls := make([]recorder.Call, 1500) // three transactions
		for i := range calls {
			calls[i] = recorder.Call{Instance: "i", Attempt: 1, Key: fmt.Sprintf("k%04d#0", i), At: at}
		}
		var ends []time.Time // of the ctx of each commit
		slow := 0            // the commit that stands still until its ctx ended
		db := sql.OpenDB(commitConnector{&hookConnector{r.db.Driver(), r.dsn, func(_ string, do func() error) error { return do() }}, func(ctx context.Context) {
			end, _ := ctx.Deadline()
			if ends = append(ends, end); len(ends) == slow {
				<-ctx.Done()
			}
		}})
		defer db.Close()
		s := r.store(t, db, sqlrecorder.WithWriteTimeout(time.Minute))
		if err := s.PutCalls(context.Background(), "a", calls); err != nil {
			t.Fatal(err)
		}
		if len(ends) != 3 || ends[0].IsZero() || !ends[1].Equal(ends[0]) || !ends[2].Equal(ends[0]) {
			t.Fatalf("the transactions had to end by %v, want three times the same", ends)
		}
		slow = 2
		for limit := bound; ; limit *= 2 {
			ends = nil
			s = r.store(t, db, sqlrecorder.WithWriteTimeout(limit))
			err := s.PutCalls(context.Background(), "b", calls)
			if errors.Is(err, context.DeadlineExceeded) && len(ends) < slow && limit < time.Minute {
				t.Logf("too busy to come to the second commit within %s: again, with more time", limit)
				continue
			}
			if !errors.Is(err, context.DeadlineExceeded) || len(ends) != slow {
				t.Fatalf("the timeout came in the second of three transactions: %d came to their commit, %v", len(ends), err)
			}
			break
		}
		if err := r.has("calls", "run_id", "b", 500); err != nil {
			t.Fatal(err)
		}
	})
}
