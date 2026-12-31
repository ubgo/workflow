package sqltest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A prune archives a run made by bigRun in bigParts transactions, the last of
// which switches it to the archive, and deletes its calls in one more.
const (
	bigParts   = 4
	bigCommits = bigParts + 1
)

// bigRun writes an ended run whose calls take several parts, and gives it as
// the history has it.
func bigRun(t *testing.T, r rig, id workflow.RunID) recorder.Run {
	t.Helper()
	ctx := context.Background()
	if err := r.PutRun(ctx, recorder.RunWrite{Kind: recorder.FromCopy, Run: recorder.Run{ID: id, Flow: "f", Key: "k", Labels: labels, Generation: 1, Attempt: 1,
		Status: workflow.StatusDone, At: at, Ended: at, Copied: at, Synced: "row", Output: []byte("\x00\xff out"), OutputSize: 6, Input: []byte("{}"), InputSize: 2}}); err != nil {
		t.Fatal(err)
	}
	var calls []recorder.Call
	for i, size := range []int{700 << 10, 700 << 10, 3 << 20, 10, 700 << 10} { // the third is larger than a part
		out := make([]byte, size)
		for j := range out {
			out[j] = byte(i + j)
		}
		calls = append(calls, recorder.Call{Instance: "i", Attempt: 1, Key: fmt.Sprintf("c#%d", i), Kind: journal.KindDo, Status: journal.StatusDone, Tries: 1,
			Output: out, OutputSize: size, Err: &recorder.Error{Msg: "m", Code: "c"}, Started: at, Ended: at, Seq: int64(9 - i), At: at})
	}
	if err := r.PutCalls(ctx, id, calls); err != nil {
		t.Fatal(err)
	}
	return r.whole(t, id)
}

// whole is a run as the history has it.
func (r rig) whole(t *testing.T, id workflow.RunID) recorder.Run {
	t.Helper()
	got, err := r.Run(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// oneSide checks that a reader finds the run whole in the history, or whole
// in the archive when archived is set, and nothing of it on the other side.
func (r rig) oneSide(t *testing.T, want recorder.Run, archived bool) {
	t.Helper()
	ctx := context.Background()
	live, noLive := r.Run(ctx, want.ID)
	old, noOld := r.Archived(ctx, want.ID)
	got, there, gone := live, noLive, noOld
	if archived {
		got, there, gone = old, noOld, noLive
	}
	if there != nil || !errors.Is(gone, workflow.ErrNotFound) {
		t.Fatalf("archived %v: in the history %v, in the archive %v", archived, noLive, noOld)
	}
	if !reflect.DeepEqual(got, want) {
		got.Calls, want.Calls = nil, nil
		t.Fatalf("archived %v: it is not as it was: %+v, want %+v, or their calls differ", archived, got, want)
	}
}

// allMoved checks that nothing of a run is left outside the archive, which
// has so many of its calls.
func (r rig) allMoved(t *testing.T, id workflow.RunID, calls int) {
	t.Helper()
	if err := firstErr(r.has("runs", "id", string(id), 0), r.has("calls", "run_id", string(id), 0), r.has("labels", "run_id", string(id), 0),
		r.has("archive", "id", string(id), 1), r.has("archive_calls", "run_id", string(id), calls), r.has("archive_left", "run_id", string(id), 0)); err != nil {
		t.Fatal(err)
	}
}

var errKilled = errors.New("the process is gone")

// pruneKilled is a prune whose process dies after so many commits; 0: never.
// It gives the number of its commits.
func (r rig) pruneKilled(t *testing.T, after int64) (commits int64) {
	t.Helper()
	var n atomic.Int64
	s := r.hooked(t, func(q string, do func() error) error {
		if after > 0 && n.Load() >= after {
			return errKilled
		}
		err := do()
		if q == "commit" && err == nil {
			n.Add(1)
		}
		return err
	})
	if _, err := s.Prune(context.Background(), pruneAt, dropAfterHour); (err != nil) != (after > 0) && n.Load() != bigCommits {
		t.Fatalf("a prune killed after %d commits: %v", after, err)
	}
	return n.Load()
}

// A prune that dies between two parts of a big run leaves the run whole in the
// history, and after the last part whole in the archive. The next one goes on
// from there.
func TestAKilledPruneLeavesTheRunOnOneSide(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		for after := int64(1); after <= bigCommits; after++ {
			want := bigRun(t, r, workflow.RunID(fmt.Sprintf("r%d", after)))
			if n := r.pruneKilled(t, after); n != after {
				t.Fatalf("it committed %d times, want %d", n, after)
			}
			r.oneSide(t, want, after >= bigParts)
			if n := r.pruneKilled(t, 0); n != bigCommits-after {
				t.Fatalf("killed after %d commits: the next prune needed %d, want %d: it goes on", after, n, bigCommits-after)
			}
			r.oneSide(t, want, true)
			r.allMoved(t, want.ID, len(want.Calls))
		}
	}, journals...)
}

// What is written after a prune died, or while it works, voids the parts that
// were copied: the archive gets the run as it is at last.
func TestAWriteVoidsTheCopiedParts(t *testing.T) {
	late := at.Add(time.Second)
	for name, write := range map[string]func(ctx context.Context, r rig) error{
		"a call copied already": func(ctx context.Context, r rig) error {
			return r.PutCalls(ctx, "a", []recorder.Call{{Instance: "i", Attempt: 1, Key: "c#0", Status: journal.StatusDone, Tries: 2,
				Output: []byte("new"), OutputSize: 3, At: late}})
		},
		"a new call": func(ctx context.Context, r rig) error {
			return r.PutCalls(ctx, "a", []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: late}})
		},
		"the run": func(ctx context.Context, r rig) error {
			return r.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Status: workflow.StatusCancelled, At: late, Ended: late}})
		},
	} {
		for _, working := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, the prune at work %v", name, working), func(t *testing.T) {
				eachRig(t, func(t *testing.T, r rig) {
					ctx := context.Background()
					was := bigRun(t, r, "a")
					if working {
						n := 0
						s := r.hooked(t, func(q string, do func() error) error {
							err := do()
							if q == "commit" && err == nil {
								if n++; n == 2 {
									return write(ctx, r)
								}
							}
							return err
						})
						if res, err := s.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 0 {
							t.Fatalf("the prune the write came to: %+v, %v", res, err)
						}
					} else {
						r.pruneKilled(t, 2)
						if err := write(ctx, r); err != nil {
							t.Fatal(err)
						}
					}
					want := r.whole(t, "a")
					if reflect.DeepEqual(want, was) {
						t.Fatal("the write changed nothing")
					}
					r.oneSide(t, want, false)
					if res, err := r.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 1 {
						t.Fatalf("the next prune: %+v, %v", res, err)
					}
					r.oneSide(t, want, true)
					r.allMoved(t, "a", len(want.Calls))
				}, journals...)
			})
		}
	}
}

// Whatever locks the writes and a prune hold, a big run is not taken out of
// the history while a call of it is not in the copy: here one appears behind
// the prune's back, before those copied already. The next prune starts again.
func TestACallBehindTheCopiedPartsIsKept(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		bigRun(t, r, "a")
		n := 0
		s := r.hooked(t, func(q string, do func() error) error {
			err := do()
			if q == "commit" && err == nil {
				if n++; n == bigParts-1 {
					// a copy of the first call, under a key that comes before it
					q := r.addCall("a", "a#0", fmt.Sprint(at.UnixNano()))
					i := strings.LastIndex(q, "'a#0'")
					res, err := r.db.Exec(q[:i] + "'c#0'" + q[i+len("'a#0'"):])
					if err != nil {
						return err
					}
					if added, err := res.RowsAffected(); err != nil || added != 1 {
						return fmt.Errorf("%d calls put behind the prune's back, want 1 (%v)", added, err)
					}
				}
			}
			return err
		})
		if res, err := s.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 0 {
			t.Fatalf("the prune the call came to: %+v, %v", res, err)
		}
		want := r.whole(t, "a")
		if len(want.Calls) != 6 {
			t.Fatalf("the run has %d calls, want 6", len(want.Calls))
		}
		r.oneSide(t, want, false)
		if res, err := r.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 1 {
			t.Fatalf("the next prune: %+v, %v", res, err)
		}
		r.oneSide(t, want, true)
		r.allMoved(t, "a", len(want.Calls))
	}, journals...)
}

// The calls of a part are copied in one statement, also when each is of an
// attempt of its own: a trip for each would take longer than the write timeout.
func TestCallsOfManyAttemptsAreCopiedAtOnce(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		r.ended(t, "a", at)
		var calls []recorder.Call
		for i := range 400 {
			calls = append(calls, recorder.Call{Instance: "i", Attempt: i + 1, Key: "c#0", Status: journal.StatusDone, At: at})
		}
		if err := r.PutCalls(ctx, "a", calls); err != nil {
			t.Fatal(err)
		}
		want, copies := r.whole(t, "a"), 0
		s := r.hooked(t, func(q string, do func() error) error {
			if strings.HasPrefix(q, "insert into "+r.prefix+"archive_calls ") {
				copies++
			}
			return do()
		})
		if res, err := s.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 1 || copies != 1 {
			t.Fatalf("%+v, %v, and %d statements copied its calls, want 1", res, err, copies)
		}
		r.oneSide(t, want, true)
		r.allMoved(t, "a", len(want.Calls))
	}, journals...)
}

// Two prunes at one big run archive it once, whole.
func TestTwoPrunesMoveARunOnce(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		want := bigRun(t, r, "a")
		type end struct {
			res recorder.PruneResult
			err error
		}
		ends := make(chan end, 2)
		for range 2 {
			go func() {
				res, err := r.Prune(context.Background(), pruneAt, dropAfterHour)
				ends <- end{res, err}
			}()
		}
		one, two := <-ends, <-ends
		if err := errors.Join(one.err, two.err); err != nil || one.res.Deleted+two.res.Deleted != 1 {
			t.Fatalf("%+v and %+v, %v", one.res, two.res, err)
		}
		r.oneSide(t, want, true)
		r.allMoved(t, "a", len(want.Calls))
	}, journals...)
}

// A run whose row came back before its archived calls were deleted keeps them,
// and the archive loses nothing when it takes the run again.
func TestARunThatCameBackIsMerged(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		want := bigRun(t, r, "a")
		r.pruneKilled(t, bigParts)
		late := at.Add(time.Second)
		if err := r.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: late, Ended: late}}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Prune(ctx, pruneAt, recorder.Retention{}); err != nil {
			t.Fatal(err)
		}
		if err := firstErr(r.has("calls", "run_id", "a", len(want.Calls)), r.has("archive_left", "run_id", "a", 0)); err != nil {
			t.Fatal(err)
		}
		if res, err := r.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 1 {
			t.Fatalf("%+v, %v", res, err)
		}
		r.oneSide(t, want, true)
		r.allMoved(t, "a", 2*len(want.Calls)) // two copies, which a reader sees as one
	}, journals...)
}

// A retention's Archive is handed a big run whole, and the table gets it too.
func TestABigRunGoesToBothArchives(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		want := bigRun(t, r, "a")
		ret := dropAfterHour
		ret.Archive = func(_ context.Context, runs []recorder.Run) error {
			if len(runs) != 1 || !reflect.DeepEqual(runs[0], want) {
				t.Error("it was not handed the run as it is")
			}
			return nil
		}
		if res, err := r.Prune(context.Background(), pruneAt, ret); err != nil || res.Archived != 1 || res.Deleted != 1 {
			t.Fatalf("%+v, %v", res, err)
		}
		r.oneSide(t, want, true)
		r.allMoved(t, "a", len(want.Calls))
	}, journals...)
}

// A run with more calls than a part holds, of instances that a database sorts
// in another order than their bytes, is archived call by call.
func TestARunOfManyCallsIsArchived(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		r.ended(t, "a", at)
		var calls []recorder.Call
		for i := range 5600 {
			calls = append(calls, recorder.Call{Instance: []string{"b", "B", "a", "é", "_"}[i%5], Attempt: 1 + i%3, Key: fmt.Sprintf("K%d#0", i), Status: journal.StatusDone,
				Seq: int64(i + 1), At: at})
		}
		if err := r.PutCalls(ctx, "a", calls); err != nil {
			t.Fatal(err)
		}
		want := r.whole(t, "a")
		if n := r.pruneKilled(t, 1); n != 1 {
			t.Fatalf("%d commits", n)
		}
		r.oneSide(t, want, false)
		if _, err := r.Prune(ctx, pruneAt, dropAfterHour); err != nil {
			t.Fatal(err)
		}
		r.oneSide(t, want, true)
		r.allMoved(t, "a", len(want.Calls))
	}, journals...)
}

// A call that just fits in one packet of the server is archived too: its body
// is copied inside the database.
func TestACallAsBigAsAPacketIsArchived(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		r.ended(t, "a", at)
		r.exec(t, "UPDATE "+r.prefix+"calls SET output = REPEAT('x', 50000000) WHERE run_id = 'a'")
		s := r.store(t, r.db, sqlrecorder.WithRetries(0))
		if res, err := s.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 1 {
			t.Fatalf("%+v, %v", res, err)
		}
		got, err := s.Archived(ctx, "a")
		if err != nil || len(got.Calls) != 1 || len(got.Calls[0].Output) != 50000000 {
			t.Fatalf("%d calls, %v", len(got.Calls), err)
		}
	}, "mysql")
}

// A row of the archive that has its calls, output and input in its JSON, as an
// earlier build wrote it, is read, and keeps them when the run is archived again.
func TestAnEarlierArchiveRowIsRead(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		want := recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: at, Copied: at, Ended: at, Synced: "row", Output: []byte("42"), OutputSize: 2,
			Input: []byte("7"), InputSize: 1, Calls: []recorder.Call{{Run: "a", Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone,
				Output: []byte("x"), At: at}}}
		body, err := json.Marshal(want)
		if err != nil || strings.ContainsAny(string(body), `'\`) {
			t.Fatal(string(body), err)
		}
		r.exec(t, "INSERT INTO "+r.prefix+"archive (id, flow, ended, body) VALUES ('a', 'f', "+str(at.UnixNano())+", '"+string(body)+"')")
		r.oneSide(t, want, true)
		r.ended(t, "a", at.Add(time.Second)) // a late notice, with a call
		late := r.whole(t, "a").Calls
		if res, err := r.Prune(ctx, pruneAt, dropAfterHour); err != nil || res.Deleted != 1 {
			t.Fatalf("%+v, %v", res, err)
		}
		got, err := r.Archived(ctx, "a")
		if err != nil || string(got.Output) != "42" || string(got.Input) != "7" || got.Synced != "row" {
			t.Fatalf("%+v, %v", got, err)
		}
		keys := map[string]bool{}
		for _, c := range append(want.Calls, late...) {
			keys[c.Key] = true
		}
		if len(got.Calls) != len(keys) {
			t.Fatalf("%d calls, want %v", len(got.Calls), keys)
		}
	}, journals...)
}
