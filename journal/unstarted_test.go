package journal_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// A child that no run stands for ends for its parent as any child does: in a
// Call's slot, or counted in its group, which closes once; a repeat changes
// nothing. Only a start that was refused is a definite no.
func TestEndUnstarted(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	for name, u := range map[string]journal.Unstarted{
		"refused": {Flow: "kid", Key: "k1", Err: &journal.SavedError{Msg: "blocked"}},
		"pruned":  journal.Pruned("kid", "k1", "r_9", journal.RunDone),
	} {
		for _, size := range []int{0, 2} {
			t.Run(name+map[int]string{0: "/call", 2: "/group"}[size], func(t *testing.T) {
				st := journal.NewStore(&memTable{runs: map[journal.RunID]*journal.RunState{}}, journal.StoreOptions{})
				b, err := st.Begin(ctx, journal.BeginRequest{Run: "p", Flow: "par", Version: 1, Now: now})
				if err != nil {
					t.Fatal(err)
				}
				kind := journal.KindCall
				if size > 0 {
					kind = journal.KindSpawn
				}
				if err := st.Put(ctx, "p", b.Lease, journal.Record{Key: "c#0", ID: "c", Kind: kind, Status: journal.StatusRunning, Attempt: 1}); err != nil {
					t.Fatal(err)
				}
				if _, err := st.Settle(ctx, b.Lease, journal.Settlement{Run: "p", Status: journal.RunWaiting, Now: now}); err != nil {
					t.Fatal(err)
				}
				at := journal.Address{Instance: b.Instance, Attempt: 1, Key: "c#0"}
				end := func(i int, key string) []journal.Change {
					u := u
					u.Key = key
					cs, err := st.EndUnstarted(ctx, u, &journal.Parent{Run: "p", Address: at.String(), Identity: key, Index: i, Size: size}, now)
					if err != nil {
						t.Fatal(err)
					}
					return cs
				}
				cs := end(0, "k1")
				if again := end(0, "k1"); len(again) != 0 {
					t.Errorf("a repeat changed %+v", again)
				}
				if size == 2 {
					if len(cs) != 0 {
						t.Errorf("the group closed on its first of two ends: %+v", cs)
					}
					cs = end(1, "k2")
				}
				if c, ok := journal.Of(cs, "p"); !ok || c.Status != journal.RunQueued {
					t.Fatalf("the parent was not woken: %+v", cs)
				}
				snap, err := st.Snapshot(ctx, "p")
				if err != nil || len(snap.Records) != 2 {
					t.Fatalf("%d records, %v; want the call and one end", len(snap.Records), err)
				}
				out := snap.Records[1].Output
				var e journal.ChildEnd
				if size > 0 {
					var g journal.GroupEnd
					if err := json.Unmarshal(out, &g); err != nil || g.Failed != 2 {
						t.Fatalf("the group's end: %s, %v", out, err)
					}
					e = g.Children[0]
				} else if err := json.Unmarshal(out, &e); err != nil {
					t.Fatal(err)
				}
				if e.Status != journal.RunFailed || e.Err != u.Err.Msg || e.Code != u.Err.Code || e.Ref.ID != u.Run || e.Definite != (u.Run == "") {
					t.Errorf("the end: %+v", e)
				}
				if strings.Contains(string(out), "unstarted:") {
					t.Errorf("the end names a run that never was: %s", out)
				}
			})
		}
	}
}
