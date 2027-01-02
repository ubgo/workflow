package journal_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// twiceTable is a table that throws its first try away and runs the function
// again on the runs as another writer left them, as a serializable
// transaction does.
type twiceTable struct{ first, second *memTable }

func (w twiceTable) Update(ctx context.Context, fn func(journal.Tx) error) error {
	if err := w.first.Update(ctx, fn); err != nil {
		return err
	}
	return w.second.Update(ctx, fn)
}

// failTable is a table whose commit fails after the function returned.
type failTable struct{ *memTable }

var errCommit = errors.New("commit failed")

func (f failTable) Update(ctx context.Context, fn func(journal.Tx) error) error {
	return errors.Join(f.memTable.Update(ctx, fn), errCommit)
}

// Cancel answers for the write that was committed: a first try that ended a
// queued run says nothing when the second finds it running or ended, and a
// write whose commit failed ended nothing.
func TestCancelAnswersForItsCommittedWrite(t *testing.T) {
	run := func(s journal.RunStatus) *memTable {
		return &memTable{runs: map[journal.RunID]*journal.RunState{"r_1": {
			StateIdentity: journal.StateIdentity{Run: "r_1", Flow: "f"},
			StateStanding: journal.StateStanding{Status: s},
		}}}
	}
	cases := map[string]struct {
		table journal.Table
		ended bool
		err   error
	}{
		"queued":              {run(journal.RunQueued), true, nil},
		"running":             {run(journal.RunRunning), false, nil},
		"then found running":  {twiceTable{run(journal.RunQueued), run(journal.RunRunning)}, false, nil},
		"then found ended":    {twiceTable{run(journal.RunQueued), run(journal.RunCancelled)}, false, journal.ErrRunEnded},
		"then queued again":   {twiceTable{run(journal.RunRunning), run(journal.RunQueued)}, true, nil},
		"the commit failed":   {failTable{run(journal.RunQueued)}, false, errCommit},
		"already done, again": {run(journal.RunDone), false, journal.ErrRunEnded},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			cs, err := journal.NewStore(c.table, journal.StoreOptions{}).Cancel(context.Background(), "r_1", time.Unix(100, 0), false)
			got, ended := journal.ChangeOf(cs, "r_1")
			if ended && (got.Was != journal.RunQueued || got.Status != journal.RunCancelled) || len(cs) > 1 {
				t.Fatalf("answered %+v", cs)
			}
			if ended != c.ended || !errors.Is(err, c.err) {
				t.Fatalf("ended %v, %v; want %v, %v", ended, err, c.ended, c.err)
			}
		})
	}
}
