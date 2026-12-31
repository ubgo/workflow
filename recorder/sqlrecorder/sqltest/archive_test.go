package sqltest

import (
	"context"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
)

// A late notice after a prune makes a bare row again; when that one is
// pruned too, the full archived copy stays, and takes the late call.
// (P7)
func TestLateRowKeepsTheArchivedCopy(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		ctx := context.Background()
		full := recorder.Run{ID: "a", Flow: "f", Key: "k", Labels: map[string]string{"n": "1"}, Generation: 2, Attempt: 3,
			Status: workflow.StatusDone, At: at, Copied: at, Ended: at, Synced: "row", Output: []byte("42"), OutputSize: 2}
		if err := s.PutRun(ctx, recorder.RunWrite{Kind: recorder.FromCopy, Run: full}); err != nil {
			t.Fatal(err)
		}
		s.call(t, "a", "a#0", at)
		for round := range 2 {
			if res, err := s.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 1 {
				t.Fatalf("prune %d: %+v %v", round, res, err)
			}
			r, err := s.Archived(ctx, "a")
			if err != nil || r.Synced != "row" || r.Generation != 2 || string(r.Output) != "42" || r.Labels["n"] != "1" || len(r.Calls) != 1+round {
				t.Fatalf("archived after prune %d: %+v %v", round, r, err)
			}
			late := at.Add(1)
			if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: late, Ended: late}}); err != nil {
				t.Fatal(err)
			}
			s.call(t, "a", "late#0", late)
		}
	})
}

// A call written while the Archive function runs is not deleted unread: the
// run is handed over again with it, by the next prune.
// (P7)
func TestArchiveFunctionSeesEveryCall(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		ctx := context.Background()
		s.ended(t, "a", at)
		s.ended(t, "b", at)
		got := map[workflow.RunID]int{}
		ret, first := dropAfterHour, true
		ret.Archive = func(_ context.Context, runs []recorder.Run) error {
			for _, r := range runs {
				got[r.ID] = len(r.Calls)
				r.Calls[0].Key = "changed" // what it is handed is its own
			}
			if first {
				first = false
				return s.PutCalls(ctx, "a", []recorder.Call{{Instance: "i", Attempt: 1, Key: "late#0", Status: journal.StatusDone, At: at}})
			}
			return nil
		}
		for range 2 {
			if res, err := s.Prune(ctx, pruneAt, ret); err != nil || res.Deleted != 1 {
				t.Fatalf("prune %+v %v", res, err)
			}
		}
		if got["a"] != 2 || got["b"] != 1 {
			t.Fatalf("the archive was handed %v calls", got)
		}
	})
}

// A dropped run takes its labels along, so its id can be written again.
func TestDropTakesTheLabels(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		ctx := context.Background()
		w := recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: at, Ended: at, Labels: map[string]string{"n": "1"}}
		if err := s.PutRun(ctx, recorder.RunWrite{Run: w}); err != nil {
			t.Fatal(err)
		}
		if res, err := s.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 1 {
			t.Fatalf("prune %+v %v", res, err)
		}
		var n int
		if err := s.db.QueryRow("SELECT COUNT(*) FROM " + s.prefix + "labels").Scan(&n); err != nil || n != 0 {
			t.Fatalf("%d labels left (%v)", n, err)
		}
		if err := s.PutRun(ctx, recorder.RunWrite{Run: w}); err != nil {
			t.Fatal(err)
		}
	})
}
