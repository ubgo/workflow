package enginetest_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestFirstAdmissionsOfAKey: runs claimed by several processes ask for a
// slot of a key no run has used yet, all at the same moment. Each makes the
// key's row if it finds none; the losers of that race must lock the
// winner's row, never fail on its primary key (seen by the benchmark: the
// engine gave each loser back for 30 s).
func TestFirstAdmissionsOfAKey(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const procs, keys = 8, 20
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		var bes []*sqlstore.Backend
		for range procs {
			bes = append(bes, e.Open(t, loc).Backend())
		}
		req := backend.ClaimRequest{Node: "n", Max: 1, Lease: time.Minute, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
			Flows: map[string]backend.ServedFlow{"first": {Versions: []backend.ServedVersion{{Version: 1}}}}}
		for k := range keys {
			for range procs {
				nr := backend.NewRun{ID: journal.NewRunID(), Flow: "first", Instance: journal.NewInstanceID(), Input: []byte(`{}`),
					InputFP: "sha256:first", Codec: "json", KeyHash: "sha256", Version: 1}
				if _, err := bes[0].Create(ctx, nr); err != nil {
					t.Fatal(err)
				}
			}
			claimed := make([]backend.Claimed, procs)
			for i, b := range bes {
				cs, _, err := b.Claim(ctx, req)
				if err != nil || len(cs) != 1 {
					t.Fatalf("claim %d: %d runs, %v", i, len(cs), err)
				}
				claimed[i] = cs[0]
			}
			key := journal.LimitKey{Key: "new:" + strconv.Itoa(k), Max: procs}
			start := make(chan struct{})
			errs := make(chan error, procs)
			var wg sync.WaitGroup
			for i, b := range bes {
				wg.Go(func() {
					<-start
					ok, _, err := b.Admit(ctx, backend.Admission{Run: claimed[i].Row.ID, Lease: claimed[i].Lease, Keys: []journal.LimitKey{key}})
					if err == nil && !ok {
						err = errAdmitRefused
					}
					errs <- err
				})
			}
			close(start)
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatalf("key %d: a first admission failed: %v", k, err)
				}
			}
			for i, b := range bes {
				if _, err := b.Settle(ctx, claimed[i].Lease, journal.Settlement{Run: claimed[i].Row.ID, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
					t.Fatal(err)
				}
			}
		}
	})
}

var errAdmitRefused = refusedError("refused under a key with room for every run")

type refusedError string

func (e refusedError) Error() string { return string(e) }
