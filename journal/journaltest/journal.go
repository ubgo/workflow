package journaltest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// JournalSuite proves what a store promises whatever runs on it: fenced
// writes that are all or none, records that keep their order, signals that
// are never lost or doubled, and one start input per run.
func JournalSuite(t *testing.T, h Harness) {
	for _, c := range journalCases {
		t.Run(c.name, func(t *testing.T) {
			c.run(storeCase{h.newSuite(t, c.name), context.Background(), map[string]journal.Lease{}})
		})
	}
}

var journalCases = slices.Concat(
	[]journalCase{
		{"a run keeps its instance, input and version", runKeepsItsInstance},
		{"a stale lease saves and settles nothing", staleLeaseIsRefused},
		{"racing holders: every write is the last one's", racingHoldersWriteInTurn},
		{"Put keeps order, inputs and every record or none", putKeepsOrderAndInputs},
		{"every field of a record comes back", everyRecordFieldComesBack},
		{"signals: kept once per delivery id, in order, and they wake the run", signalsAreKeptOnceAndWakeTheRun},
		{"a Settle with a status nobody defined changes nothing", settleWithAnUnknownStatusChangesNothing},
		{"a running child asked to stop whose pass gives it back is cancelled", childGivenBackAfterACancelIsCancelled},
		{"an operator's lease", operatorHasALease},
		{"an end for a call that a reset moved is history, never a kept signal", endForAMovedCallIsHistory},
		{"a job declined while its cancel was asked for sends a new key when its parent starts it again", jobDeclinedDuringACancelHasANewKey},
	},
	resetAgainstTakeCases(),
	[]journalCase{
		{"a child reset alone takes its end back from the group", childResetAloneTakesItsEndBack},
	},
	changedChildCases(),
	undoneCases(),
	[]journalCase{
		{"a failed child resumed before its end is taken sends its new end", resumedChildSendsItsNewEnd},
		{"a child that starts again keeps what it was, not what its own children made it", childStartedAgainKeepsItsOldStatus},
		{"the time a run stood changed counts once, and only for the Calls open then", timeStoodChangedCountsOnce},
		{"a time that was over before the run stood changed stays over", timeOverBeforeChangedStaysOver},
		{"labels, the writer and the progress are kept", labelsAndProgressAreKept},
		{"the errors of a job's tries are kept, and its dead workers counted", jobErrorsAreKept},
		{"passes with a write too big for its time are counted until one settles", slowWritesAreCounted},
		{"a done run stays done although a cancel was asked", doneRunStaysDone},
		{"a cancel asked before the worker died still ends the run", cancelOutlivesTheWorker},
		{"a new generation cancels its children, never a detached one", newGenerationCancelsItsChildren},
		{"a reset starts the whole-run timeout again", resetStartsTheTimeoutAgain},
		{"a run given back for later is not due before, and says what it lacks until a host settles it", runGivenBackIsDueLater},
		{"an operator never takes a run a worker holds", operatorNeverTakesAHeldRun},
		{"an operator with a body of another version changes nothing", operatorOfAnotherVersionChangesNothing},
		{"a child started again has a new attempt, version and timeout, and its signals back", childStartedAgainHasItsSignalsBack},
		{"a child started again without the signals it took", childStartedAgainWithoutItsSignals},
		{"a done child that is kept is not started again, and its end is sent once more", keptChildSendsItsEndAgain},
		{"a child asked to stop runs again when its parent starts it again", cancelledChildRunsAgain},
		{"signals of every generation come back in the order they were sent", signalsOfEveryGenerationComeBack},
		{"a grandchild that changed stops the whole line, and its reset frees it", changedGrandchildStopsTheLine},
		{"a group that counts only has no outputs", countingGroupHasNoOutputs},
		{"a child starts again once per call of its parent, in the place that call gives it", childStartsOncePerCall},
	},
)

func runKeepsItsInstance(s storeCase) {
	b := s.start("r", nil)
	s.equal("a new run", fmt.Sprint(b.Count, b.Attempt, b.Generation, b.Pin, b.Version), "0 1 1 1 1")
	s.equal("instances", b.Instance == b.FirstInstance && len(b.Instance) == 34, true)
	s.settle("r", b, journal.Settlement{Status: journal.RunWaiting})
	s.reopen()
	again := s.start("r", nil)
	s.equal("instance", again.Instance, b.Instance)
	s.settle("r", again, journal.Settlement{Status: journal.RunWaiting})

	other := s.request("r", nil)
	other.Input, other.InputFP = []byte(`"other"`), "sha256:other"
	if _, err := s.store.Begin(s.ctx, other); !errors.Is(err, journal.ErrKeyConflict) {
		s.Fatalf("another input: %v", err)
	}
	dry := s.request("r", nil)
	dry.Dry = true
	if _, err := s.store.Begin(s.ctx, dry); !errors.Is(err, journal.ErrMisuse) {
		s.Fatalf("a dry run of a real one: %v", err)
	}
	v2 := s.request("r", nil)
	v2.Version = 2
	if _, err := s.store.Begin(s.ctx, v2); !errors.Is(err, journal.ErrPinned) {
		s.Fatalf("another version: %v", err)
	}
	v2.UpgradeFrom = 1
	up := s.begin(v2)
	s.equal("an upgrade never moves the pin", up.Pin, 1)
}

func staleLeaseIsRefused(s storeCase) {
	old := s.start("r", nil)
	s.reopen()
	b := s.start("r", nil)
	if err := s.store.Put(s.ctx, "r", old.Lease, doRecord("a#0", journal.StatusDone)); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("a stale put: %v", err)
	}
	if _, err := s.store.Settle(s.ctx, old.Lease, journal.Settlement{Run: "r", Status: journal.RunDone}); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("a stale settle: %v", err)
	}
	if _, err := s.store.Reset(s.ctx, "r", old.Lease, journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("a stale reset: %v", err)
	}
	if err := s.store.Put(s.ctx, "r", journal.Lease{}, doRecord("a#0", journal.StatusDone)); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("a put with no lease: %v", err)
	}
	s.equal("records", len(s.view("r").Records), 0)
	s.settle("r", b, journal.Settlement{Status: journal.RunDone})
	if err := s.store.Put(s.ctx, "r", b.Lease, doRecord("a#0", journal.StatusDone)); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("a put after the settle: %v", err)
	}
}

func racingHoldersWriteInTurn(s storeCase) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	saved := map[string]int{} // record: which holder saved it, the first is 0
	for i := range 8 {
		b := s.start("r", nil)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 20 {
				key := fmt.Sprintf("w%dx%d#0", i, j)
				if err := s.store.Put(s.ctx, "r", b.Lease, doRecord(key, journal.StatusDone)); err == nil {
					mu.Lock()
					saved[key] = i
					mu.Unlock()
				} else if !errors.Is(err, journal.ErrLeaseLost) {
					s.Errorf("put: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	recs := s.view("r").Records // in the order they were saved
	s.equal("what was acknowledged is what is saved", len(recs), len(saved))
	last := 0
	for _, r := range recs {
		holder, ok := saved[r.Key]
		if !ok || holder < last {
			s.Fatalf("%s of holder %d is saved after a write of holder %d, who took the run over (acknowledged: %v)", r.Key, holder, last, ok)
		}
		last = holder
	}
}

func putKeepsOrderAndInputs(s storeCase) {
	b := s.start("r", nil)
	s.put("r", b, doRecord("a#0", journal.StatusRunning), doRecord("b#0", journal.StatusRunning))
	again := doRecord("a#0", journal.StatusDone)
	again.Input = nil
	s.put("r", b, again)
	s.reopen()
	snap, err := s.store.Snapshot(s.ctx, "r")
	if err != nil {
		s.Fatal(err)
	}
	s.equal("order", snap.Records[0].Key+" "+snap.Records[1].Key, "a#0 b#0")
	s.equal("replaced in place", snap.Records[0].Status, journal.StatusDone)
	s.equal("a snapshot has no inputs", snap.Records[0].Input == nil, true)
	in, err := s.store.Input(s.ctx, "r", "a#0")
	s.equal("the input stays", fmt.Sprint(string(in), err), `"a#0"<nil>`)
	if _, err := s.store.Input(s.ctx, "r", "zzz#0"); !errors.Is(err, journal.ErrNotFound) {
		s.Fatalf("no such record: %v", err)
	}
	if _, err := s.store.Snapshot(s.ctx, "nobody"); !errors.Is(err, journal.ErrNotFound) {
		s.Fatalf("no such run: %v", err)
	}
	// one record of the two takes a signal that is not there: neither is saved
	b = s.start("r2", nil)
	taker := doRecord("w#0", journal.StatusDone)
	taker.Kind, taker.Took = journal.KindWait, journal.SignalKey("ok", 0)
	if err := s.store.Put(s.ctx, "r2", b.Lease, doRecord("a#0", journal.StatusDone), taker); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("a put that takes a signal nobody sent: %v", err)
	}
	s.equal("records of a refused put", len(s.view("r2").Records), 0)
}

func everyRecordFieldComesBack(s storeCase) {
	b := s.start("r", nil)
	at := epoch.Add(time.Hour)
	full := journal.Record{
		Key:         "f#0",
		ID:          "f",
		Kind:        journal.KindCall,
		Action:      "child detach",
		Status:      journal.StatusFailed,
		Attempt:     1,
		Request:     "i/f~h0#0~call/c",
		Child:       "i/f~h0#0~d1~call/c",
		Definite:    true,
		ReadOnly:    true,
		Keyed:       true,
		NoEffect:    true,
		Detached:    true,
		Left:        journal.LeftPart,
		Compensates: "a#0",
		Reclaims:    2,
		Codec:       "json",
		InputFP:     "sha256:00",
		Canon:       []byte(`{"a":1}`),
		Output:      []byte("7"),
		Err:         &journal.SavedError{Msg: "m", Code: "a+b", Type: []byte("{}"), End: &journal.ChildEnd{Index: 1, Status: journal.RunFailed}, Try: 1, At: at},
		Tries:       3,
		TryErrs:     []journal.SavedError{{Msg: "x", Try: 1, At: at}},
		Snoozes:     4,
		WakeAt:      at,
		Reached:     at,
		Took:        "~in/x#0",
		DeliveryID:  "d",
		Writer:      "w",
		Offered:     true,
		At:          at,
		Started:     at,
		Ended:       at,
	}
	if _, err := s.store.Deliver(s.ctx, "r", journal.Record{ID: "x", At: epoch}); err != nil {
		s.Fatal(err)
	}
	s.put("r", b, full)
	s.reopen()
	got := s.record("r", "f#0")
	full.Seq = got.Seq
	if got.Started.IsZero() {
		s.Error("a compensating call was saved with no start")
	}
	if got.Ended.IsZero() {
		s.Error("a compensating call that is over was saved with no end")
	}
	if full.Started, full.Kept = got.Started, got.Kept; !got.Kept.IsZero() { // a store with a clock of its own stamps a compensating call
		full.Ended = got.Ended
	}
	s.equal("record", mustJSON(s.T, got), mustJSON(s.T, full))
}

func signalsAreKeptOnceAndWakeTheRun(s storeCase) {
	b := s.start("r", nil)
	s.settle("r", b, journal.Settlement{Status: journal.RunWaiting})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.send("r", "go", `1`, "same"); err != nil {
				s.Errorf("send: %v", err)
			}
		}()
	}
	wg.Wait()
	s.equal("eight deliveries of one id", len(s.view("r").Records), 1)
	s.equal("the run is due", s.view("r").Status, journal.RunQueued)
	b = s.start("r", nil)
	s.mustSend("r", "go", `2`)
	s.settle("r", b, journal.Settlement{Status: journal.RunWaiting})
	s.equal("a signal during a pass makes the run due again", s.view("r").Status, journal.RunQueued)
	for i, r := range s.view("r").Records {
		s.equal("key", r.Key, fmt.Sprintf("~in/go#%d", i))
	}
}

func settleWithAnUnknownStatusChangesNothing(s storeCase) {
	b := s.start("r", nil)
	before := s.dump("r")
	if _, err := s.store.Settle(s.ctx, b.Lease, journal.Settlement{
		Run:      "r",
		Status:   "bogus",
		Progress: []byte(`"half"`),
		Now:      epoch,
	}); !errors.Is(err, journal.ErrMisuse) {
		s.Fatalf("it was taken: %v", err)
	}
	s.equal("changed nothing", s.dump("r") == before, true)
	if err := s.store.Put(s.ctx, "r", b.Lease, doRecord("a#0", journal.StatusRunning)); err != nil {
		s.Fatalf("it took the lease away: %v", err)
	}
}

func operatorHasALease(s storeCase) {
	op := s.request("r", nil)
	op.Operator = true
	if _, err := s.store.Begin(s.ctx, op); !errors.Is(err, journal.ErrNotFound) {
		s.Fatalf("an operator on no run: %v", err)
	}
	b := s.start("r", nil)
	s.put("r", b, doRecord("a#0", journal.StatusDone))
	s.settle("r", b, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
	o := s.begin(op)
	s.equal("the status stays", s.view("r").Status, journal.RunFailed)
	if _, err := s.store.Settle(s.ctx, o.Lease, journal.Settlement{Run: "r", Status: journal.RunDone}); !errors.Is(err, journal.ErrMisuse) {
		s.Fatalf("an operator settled a run done: %v", err)
	}
	if _, err := s.store.Reset(s.ctx, "r", o.Lease, journal.ResetRequest{From: "a#0"}); err != nil {
		s.Fatal(err)
	}
	if _, err := s.store.Reset(s.ctx, "r", o.Lease, journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("a reset ends its lease: %v", err)
	}
	v := s.view("r")
	s.equal("queued, attempt 2", fmt.Sprintf("%s %d", v.Status, v.Attempt), "queued 2")
	s.cancel("r")
	if err := s.reset("r", journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, journal.ErrRunEnded) {
		s.Fatalf("a reset of a cancelled run: %v", err)
	}
}

func timeStoodChangedCountsOnce(s storeCase) {
	stop := s.start("r", nil)
	s.put("r", stop, doRecord("a#0", journal.StatusDone))
	s.settle("r", stop, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "a#0 differs", Code: "changed"}})
	s.clock.Advance(72 * time.Hour)
	s.mustReset("r", journal.ResetRequest{From: "a#0"})
	next := s.request("r", nil)
	b := s.begin(next)
	wake := next.Now.Add(10 * time.Hour)
	s.put("r", b, journal.Record{
		Key:     "c#0",
		ID:      "c",
		Kind:    journal.KindCall,
		Action:  "f",
		Status:  journal.StatusWaiting,
		Attempt: b.Attempt,
		WakeAt:  wake,
	})
	s.settle("r", b, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}, Now: epoch})
	next.Resume = true
	s.begin(next)
	s.equal("the later Call's deadline", s.view("r").Records[0].WakeAt.Equal(wake), true)
}

// timeOverBeforeChangedStaysOver: a Call ran out of time and asked for the cancel of its
// child, and the pass died before it saved that. The child's end came after the deadline,
// and it does so still when the run stood changed and goes on. What had time left gets the
// time it stood.
func timeOverBeforeChangedStaysOver(s storeCase) {
	b := s.start("r", nil)
	over := s.clock.Now().Add(time.Hour)
	open := over.Add(2 * time.Hour)
	waiting := func(key string, kind journal.Kind, wake time.Time) journal.Record {
		return journal.Record{Key: key, Kind: kind, Action: "f", Status: journal.StatusWaiting, WakeAt: wake, OnChildren: kind == journal.KindWait}
	}
	s.put("r", b, waiting("c#0", journal.KindCall, over), waiting("w#0", journal.KindWait, over), waiting("d#0", journal.KindCall, open))
	s.clock.Advance(2 * time.Hour)
	s.settle("r", b, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "a#0 differs", Code: "changed"}})
	s.clock.Advance(72 * time.Hour)
	next := s.request("r", nil)
	next.Resume = true
	s.begin(next)
	for key, want := range map[string]time.Time{"c#0": over, "w#0": over, "d#0": open.Add(72 * time.Hour)} {
		recs := s.view("r").Records
		i := slices.IndexFunc(recs, func(r journal.Record) bool { return r.Key == key })
		if got := recs[i].WakeAt; !got.Equal(want) {
			s.Errorf("the deadline of %s is %v, want %v", key, got, want)
		}
	}
}

func labelsAndProgressAreKept(s storeCase) {
	b := s.start("r", nil)
	s.settle("r", b, journal.Settlement{Status: journal.RunWaiting, Progress: []byte(`5`), ProgressCodec: "x"})
	s.settle("r", s.start("r", nil), journal.Settlement{Status: journal.RunWaiting}) // a pass that said nothing new
	s.reopen()
	v := s.view("r")
	s.equal("kept", fmt.Sprint(v.Labels["team"], v.Writer, string(v.Progress), v.ProgressCodec), "aw15x")
}

func slowWritesAreCounted(s storeCase) {
	slow := func() {
		s.settle("r", s.start("r", nil), journal.Settlement{Abandon: true, TooSlow: true})
	}
	slow()
	slow()
	s.reopen()
	b := s.start("r", nil)
	s.equal("two were too slow", b.SlowWrites, 2)
	s.settle("r", b, journal.Settlement{Abandon: true})
	b = s.start("r", nil)
	s.equal("a give-back for another reason leaves the count", b.SlowWrites, 2)
	s.settle("r", b, journal.Settlement{Status: journal.RunQueued})
	s.equal("one that settled ends it", s.start("r", nil).SlowWrites, 0)
}

func jobErrorsAreKept(s storeCase) {
	b := s.start("r", nil)
	s.settle("r", b, journal.Settlement{Status: journal.RunQueued, BodyTries: 1, BodyErr: &journal.SavedError{Msg: "first"}})
	s.settle("r", s.start("r", nil), journal.Settlement{Status: journal.RunQueued, BodyTries: 2, BodyErr: &journal.SavedError{Msg: "second"}})
	v := s.view("r")
	s.equal("errors", len(v.BodyErrs), 2)
	s.equal("in order", v.BodyErrs[0].Msg+" "+v.BodyErrs[1].Msg, "first second")
	s.equal("nobody died", s.start("r", nil).BodyReclaims, 0)
	s.reopen()
	b = s.start("r", nil)
	s.equal("one died", b.BodyReclaims, 1)
	s.equal("cut off, after an error", fmt.Sprint(b.BodyCut, " ", b.BodyErr.Msg), "true second")
	s.settle("r", b, journal.Settlement{Status: journal.RunFailed, BodyTries: 2, BodyErr: &journal.SavedError{Msg: "third"}})
	s.mustReset("r", journal.ResetRequest{From: journal.FromBody})
	b = s.start("r", nil)
	s.equal("a new attempt has no last try", !b.BodyCut && b.BodyErr == nil, true)
	s.settle("r", b, journal.Settlement{Abandon: true, BodyUnsure: true})
	s.mustReset("r", journal.ResetRequest{From: journal.FromBody})
	s.equal("nor one that was cut off", s.start("r", nil).BodyCut, false)
}

func resetStartsTheTimeoutAgain(s storeCase) {
	p := s.start("p", nil)
	s.call("p", p, "c#0")
	s.settle("p", p, failedRun)
	s.clock.Advance(48 * time.Hour)
	s.mustReset("p", journal.ResetRequest{From: "c#0"})
	s.equal("counts from now", s.view("p").TimeoutFrom.Equal(s.clock.Now()), true)
}

func runGivenBackIsDueLater(s storeCase) {
	p := s.start("p", nil)
	s.settle("p", p, journal.Settlement{Abandon: true, DueAt: s.clock.Now().Add(time.Hour), NeedsKey: []string{"codec:x"}})
	s.equal("lacks", s.view("p").NeedsKey, []string{"codec:x"})
	s.mustSend("p", "sig", `1`)
	s.equal("no lease", s.start("p", nil).Lease == (journal.Lease{}), true)
	s.clock.Advance(time.Hour)
	s.settle("p", s.start("p", nil), journal.Settlement{Status: journal.RunWaiting})
	s.equal("lacks nothing", len(s.view("p").NeedsKey), 0)
}

func operatorNeverTakesAHeldRun(s storeCase) {
	b := s.start("p", nil)
	_, err := s.store.Begin(s.ctx, journal.BeginRequest{Run: "p", Operator: true, Now: s.clock.Now()})
	s.equal("refused", errors.Is(err, journal.ErrLeaseLost), true)
	s.settle("p", b, journal.Settlement{Status: journal.RunDone}) // whose lease still counts
}

func operatorOfAnotherVersionChangesNothing(s storeCase) {
	b := s.start("p", nil)
	s.call("p", b, "c#0")
	s.settle("p", b, failedRun)
	before := s.dump("p")
	op := s.request("p", nil)
	op.Operator, op.Version = true, 2
	if _, err := s.store.Begin(s.ctx, op); !errors.Is(err, journal.ErrPinned) {
		s.Fatalf("version 2: %v", err)
	}
	s.equal("the run", s.dump("p"), before)
	op.UpgradeFrom = 1
	s.settle("p", s.begin(op), journal.Settlement{Abandon: true})
}
