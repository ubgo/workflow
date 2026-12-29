package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A batch the archive took is deleted though the prune's ctx ended, and no
// other batch is handed over.
// (P4)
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
// (P1, P4)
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
			time.AfterFunc(time.Second, cancel)
			return nil
		}}
		s := r.store(t, r.db, sqlrecorder.WithWriteTimeout(bound))
		start := time.Now()
		res, err := s.Prune(ctx, pruneAt, ret)
		if took := time.Since(start); !errors.Is(err, context.Canceled) || res.Deleted != 1 || handed != 6 || took < bound || took > time.Second+bound+slack {
			t.Fatalf("after %s: %+v, %d handed over, %v", took, res, handed, err)
		}
		_ = tx.Rollback()
		if res, err = s.Prune(context.Background(), pruneAt, ret); err != nil || res.Deleted != 5 || handed != 5 {
			t.Fatalf("the next prune: %+v, %d handed over, %v", res, handed, err)
		}
	})
}

// With the default write timeout, the row a write holds is free 10 seconds
// after its line went silent, at a statement or while the server sends.
// (P5)
func TestSilentLineAtTheDefaultTimeout(t *testing.T) {
	t.Parallel()
	for name, f := range map[string]fault{"at a statement": {word: change, silent: true}, "while the server sends": {flood: 1 << 20, silent: true}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			atOnce(t, func(t *testing.T, r rig) {
				r.body = make([]byte, 24<<20)
				endedRun(t, r)
				s, heal := r.probe(t, way{line: func(operation) *fault { return &f },
					limit: sqlrecorder.DefaultWriteTimeout}, operation{})
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan error, 1)
				go func() { _, err := s.Prune(ctx, pruneAt, dropAfterHour); done <- err }()
				defer func() { cancel(); <-done }()
				time.Sleep(time.Second)
				start := time.Now()
				tx, err := r.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback() }()
				if _, err := tx.Exec(r.lockRun("a")); err != nil {
					t.Fatal(err)
				}
				took := time.Since(start)
				if t.Logf("free after %s", took); took < time.Second || took > 11*time.Second || !heal() {
					t.Fatalf("the row was free after %s", took+time.Second)
				}
			})
		})
	}
}

// A PutCalls has one write timeout for all of its calls, however many
// transactions they take.
// (P2)
func TestPutCallsHasOneWriteTimeout(t *testing.T) {
	atOnce(t, func(t *testing.T, r rig) {
		calls := make([]recorder.Call, 1500) // three transactions
		for i := range calls {
			calls[i] = recorder.Call{Instance: "i", Attempt: 1, Key: fmt.Sprintf("k%04d#0", i), At: at}
		}
		db := sql.OpenDB(&hookConnector{r.db.Driver(), r.dsn, func(query string, do func() error) error {
			if query == "commit" {
				time.Sleep(bound * 3 / 5)
			}
			return do()
		}})
		defer db.Close()
		s := r.store(t, db, sqlrecorder.WithWriteTimeout(10*bound))
		if err := s.PutCalls(context.Background(), "a", calls); err != nil {
			t.Fatal(err)
		}
		s = r.store(t, db, sqlrecorder.WithWriteTimeout(bound))
		if err := s.PutCalls(context.Background(), "b", calls); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("three transactions over the timeout together: %v", err)
		}
	})
}
