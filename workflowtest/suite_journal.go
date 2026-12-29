package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// JournalSuite proves what a store promises whatever runs on it: fenced
// writes that are all or none, records that keep their order, signals that
// are never lost or doubled, and one start input per run.
func JournalSuite(t *testing.T, h Harness) {
	ctx := context.Background()
	req := func(run string) journal.BeginRequest {
		return journal.BeginRequest{Run: journal.RunID(run), Flow: "f", Version: 1, Input: []byte(`"in"`), InputFP: "sha256:in", KeyHash: "sha256", Now: epoch}
	}
	begin := func(s *suite, r journal.BeginRequest) journal.Begun {
		s.Helper()
		b, err := s.store.Begin(ctx, r)
		if err != nil {
			s.Fatalf("begin: %v", err)
		}
		return b
	}
	rec := func(key string, st journal.Status) journal.Record {
		return journal.Record{Key: key, ID: key[:len(key)-2], Kind: journal.KindDo, Status: st, Attempt: 1, Input: []byte(`"` + key + `"`), Request: "i/" + key}
	}
	settle := func(s *suite, b journal.Begun, set journal.Settlement) {
		s.Helper()
		set.Now = epoch
		if _, err := s.store.Settle(ctx, b.Lease, set); err != nil {
			s.Fatalf("settle: %v", err)
		}
	}

	h.run(t, "a run keeps its instance, input and version", func(s *suite) {
		b := begin(s, req("r"))
		s.equal("a new run", fmt.Sprint(b.Count, b.Attempt, b.Generation, b.Pin, b.Version), "0 1 1 1 1")
		s.equal("instances", b.Instance == b.FirstInstance && len(b.Instance) == 34, true)
		settle(s, b, journal.Settlement{Run: "r", Status: journal.RunWaiting})
		s.reopen()
		again := begin(s, req("r"))
		s.equal("instance", again.Instance, b.Instance)
		settle(s, again, journal.Settlement{Run: "r", Status: journal.RunWaiting})

		other := req("r")
		other.Input, other.InputFP = []byte(`"other"`), "sha256:other"
		if _, err := s.store.Begin(ctx, other); !errors.Is(err, journal.ErrKeyConflict) {
			s.Fatalf("another input: %v", err)
		}
		dry := req("r")
		dry.Dry = true
		if _, err := s.store.Begin(ctx, dry); !errors.Is(err, journal.ErrMisuse) {
			s.Fatalf("a dry run of a real one: %v", err)
		}
		v2 := req("r")
		v2.Version = 2
		if _, err := s.store.Begin(ctx, v2); !errors.Is(err, journal.ErrPinned) {
			s.Fatalf("another version: %v", err)
		}
		v2.UpgradeFrom = 1
		up := begin(s, v2)
		s.equal("an upgrade never moves the pin", up.Pin, 1)
	})

	h.run(t, "a stale lease saves and settles nothing", func(s *suite) {
		old := begin(s, req("r"))
		s.reopen()
		b := begin(s, req("r"))
		if err := s.store.Put(ctx, "r", old.Lease, rec("a#0", journal.StatusDone)); !errors.Is(err, journal.ErrLeaseLost) {
			s.Fatalf("a stale put: %v", err)
		}
		if _, err := s.store.Settle(ctx, old.Lease, journal.Settlement{Run: "r", Status: journal.RunDone}); !errors.Is(err, journal.ErrLeaseLost) {
			s.Fatalf("a stale settle: %v", err)
		}
		if _, err := s.store.Reset(ctx, "r", old.Lease, journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, journal.ErrLeaseLost) {
			s.Fatalf("a stale reset: %v", err)
		}
		if err := s.store.Put(ctx, "r", journal.Lease{}, rec("a#0", journal.StatusDone)); !errors.Is(err, journal.ErrLeaseLost) {
			s.Fatalf("a put with no lease: %v", err)
		}
		s.equal("records", len(s.view("r").Records), 0)
		settle(s, b, journal.Settlement{Run: "r", Status: journal.RunDone})
		if err := s.store.Put(ctx, "r", b.Lease, rec("a#0", journal.StatusDone)); !errors.Is(err, journal.ErrLeaseLost) {
			s.Fatalf("a put after the settle: %v", err)
		}
	})

	h.run(t, "racing holders: every write is the last one's", func(s *suite) {
		var wg sync.WaitGroup
		var mu sync.Mutex
		saved := map[string]string{} // record: the token that saved it
		for i := range 8 {
			b := begin(s, req("r"))
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := range 20 {
					key := fmt.Sprintf("w%dx%d#0", i, j)
					if err := s.store.Put(ctx, "r", b.Lease, rec(key, journal.StatusDone)); err == nil {
						mu.Lock()
						saved[key] = b.Lease.Token
						mu.Unlock()
					} else if !errors.Is(err, journal.ErrLeaseLost) {
						t.Errorf("put: %v", err)
					}
				}
			}()
		}
		wg.Wait()
		s.equal("what was acknowledged is what is saved", len(s.view("r").Records), len(saved))
	})

	h.run(t, "Put keeps order, inputs and every record or none", func(s *suite) {
		b := begin(s, req("r"))
		if err := s.store.Put(ctx, "r", b.Lease, rec("a#0", journal.StatusRunning), rec("b#0", journal.StatusRunning)); err != nil {
			s.Fatal(err)
		}
		again := rec("a#0", journal.StatusDone)
		again.Input = nil
		if err := s.store.Put(ctx, "r", b.Lease, again); err != nil {
			s.Fatal(err)
		}
		s.reopen()
		snap, err := s.store.Snapshot(ctx, "r")
		if err != nil {
			s.Fatal(err)
		}
		s.equal("order", snap.Records[0].Key+" "+snap.Records[1].Key, "a#0 b#0")
		s.equal("replaced in place", snap.Records[0].Status, journal.StatusDone)
		s.equal("a snapshot has no inputs", snap.Records[0].Input == nil, true)
		in, err := s.store.Input(ctx, "r", "a#0")
		s.equal("the input stays", fmt.Sprint(string(in), err), `"a#0"<nil>`)
		if _, err := s.store.Input(ctx, "r", "zzz#0"); !errors.Is(err, journal.ErrNotFound) {
			s.Fatalf("no such record: %v", err)
		}
		if _, err := s.store.Snapshot(ctx, "nobody"); !errors.Is(err, journal.ErrNotFound) {
			s.Fatalf("no such run: %v", err)
		}
	})

	h.run(t, "every field of a record comes back", func(s *suite) {
		b := begin(s, req("r"))
		at := epoch.Add(time.Hour)
		full := journal.Record{Key: "f#0", ID: "f", Kind: journal.KindCall, Action: "child detach", Status: journal.StatusFailed, Attempt: 1, Request: "i/f~h0#0~call/c", Child: "i/f~h0#0~d1~call/c",
			Definite: true, ReadOnly: true, Keyed: true, NoEffect: true, Detached: true, Compensates: "a#0", Beat: []byte("beat"), Reclaims: 2, Codec: "json", InputFP: "sha256:00", Canon: []byte(`{"a":1}`),
			Output: []byte("7"), Err: &journal.SavedError{Msg: "m", Code: "a+b", Type: []byte("{}"), End: &journal.ChildEnd{Index: 1, Status: journal.RunFailed}, Try: 1, At: at}, Tries: 3,
			TryErrs: []journal.SavedError{{Msg: "x", Try: 1, At: at}}, Snoozes: 4, WakeAt: at, Reached: at, Took: "~in/x#0", DeliveryID: "d", Writer: "w", Offered: true, At: at, Started: at, Ended: at}
		if _, err := s.store.Deliver(ctx, "r", journal.Record{ID: "x", At: epoch}); err != nil {
			s.Fatal(err)
		}
		if err := s.store.Put(ctx, "r", b.Lease, full); err != nil {
			s.Fatal(err)
		}
		s.reopen()
		got := s.record("r", "f#0")
		full.Seq = got.Seq
		if got.Started.IsZero() {
			s.Error("a compensating call was saved with no start")
		}
		full.Started = got.Started // a store with a clock of its own stamps a compensating call
		s.equal("record", mustJSON(s.T, got), mustJSON(s.T, full))
	})

	h.run(t, "signals: kept once per delivery id, in order, and they wake the run", func(s *suite) {
		b := begin(s, req("r"))
		settle(s, b, journal.Settlement{Run: "r", Status: journal.RunWaiting})
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := s.send("r", "go", `1`, "same"); err != nil {
					t.Errorf("send: %v", err)
				}
			}()
		}
		wg.Wait()
		s.equal("eight deliveries of one id", len(s.view("r").Records), 1)
		s.equal("the run is due", s.view("r").Status, journal.RunQueued)
		b = begin(s, req("r"))
		s.mustSend("r", "go", `2`)
		settle(s, b, journal.Settlement{Run: "r", Status: journal.RunWaiting})
		s.equal("a signal during a pass makes the run due again", s.view("r").Status, journal.RunQueued)
		for i, r := range s.view("r").Records {
			s.equal("key", r.Key, fmt.Sprintf("~in/go#%d", i))
		}
	})

	h.run(t, "a Settle with a status nobody defined changes nothing", func(s *suite) {
		b := begin(s, req("r"))
		before := s.dump("r")
		if _, err := s.store.Settle(ctx, b.Lease, journal.Settlement{Run: "r", Status: "bogus", Progress: []byte(`"half"`), Now: epoch}); !errors.Is(err, journal.ErrMisuse) {
			s.Fatalf("it was taken: %v", err)
		}
		s.equal("changed nothing", s.dump("r") == before, true)
		if err := s.store.Put(ctx, "r", b.Lease, rec("a#0", journal.StatusRunning)); err != nil {
			s.Fatalf("it took the lease away: %v", err)
		}
	})

	h.run(t, "a running child asked to stop whose pass gives it back is cancelled", func(s *suite) {
		p := begin(s, req("p"))
		if err := s.store.Put(ctx, "p", p.Lease, journal.Record{Key: "c#0", ID: "c", Kind: journal.KindCall, Status: journal.StatusWaiting, Attempt: 1}); err != nil {
			s.Fatal(err)
		}
		kid := req("k")
		kid.Parent = &journal.Parent{Run: "p", Address: journal.Address{Instance: p.Instance, Attempt: 1, Key: "c#0"}.String(), Identity: "i/c"}
		kid.ParentLease, kid.LeaseOver = p.Lease, true
		k := begin(s, kid)
		settle(s, p, journal.Settlement{Run: "p", Status: journal.RunWaiting})
		s.mustReset("p", journal.ResetRequest{From: "c#0"})
		s.equal("still held", s.view("k").Status, journal.RunRunning)
		settle(s, k, journal.Settlement{Run: "k", Abandon: true}) // its key service was down
		s.equal("the child", s.view("k").Status, journal.RunCancelled)
	})

	h.run(t, "an operator's lease", func(s *suite) {
		op := req("r")
		op.Operator = true
		if _, err := s.store.Begin(ctx, op); !errors.Is(err, journal.ErrNotFound) {
			s.Fatalf("an operator on no run: %v", err)
		}
		b := begin(s, req("r"))
		if err := s.store.Put(ctx, "r", b.Lease, rec("a#0", journal.StatusDone)); err != nil {
			s.Fatal(err)
		}
		settle(s, b, journal.Settlement{Run: "r", Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
		o := begin(s, op)
		s.equal("the status stays", s.view("r").Status, journal.RunFailed)
		if _, err := s.store.Settle(ctx, o.Lease, journal.Settlement{Run: "r", Status: journal.RunDone}); !errors.Is(err, journal.ErrMisuse) {
			s.Fatalf("an operator settled a run done: %v", err)
		}
		if _, err := s.store.Reset(ctx, "r", o.Lease, journal.ResetRequest{From: "a#0"}); err != nil {
			s.Fatal(err)
		}
		if _, err := s.store.Reset(ctx, "r", o.Lease, journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, journal.ErrLeaseLost) {
			s.Fatalf("a reset ends its lease: %v", err)
		}
		v := s.view("r")
		s.equal("queued, attempt 2", fmt.Sprintf("%s %d", v.Status, v.Attempt), "queued 2")
		s.cancel("r")
		if err := s.reset("r", journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, journal.ErrRunEnded) {
			s.Fatalf("a reset of a cancelled run: %v", err)
		}
	})

	h.run(t, "an end for a call that a reset moved is history, never a kept signal", func(s *suite) {
		p := begin(s, req("p"))
		if err := s.store.Put(ctx, "p", p.Lease, journal.Record{Key: "c#0", ID: "c", Kind: journal.KindCall, Action: "f", Status: journal.StatusWaiting, Attempt: 1}); err != nil {
			s.Fatal(err)
		}
		at := journal.Address{Instance: p.Instance, Attempt: 1, Key: "c#0"}
		kid := req("k")
		kid.Parent = &journal.Parent{Run: "p", Address: at.String(), Identity: "i/c"}
		kid.ParentLease, kid.LeaseOver = p.Lease, true
		b := begin(s, kid)
		settle(s, p, journal.Settlement{Run: "p", Status: journal.RunWaiting})
		s.mustReset("p", journal.ResetRequest{From: "c#0"}) // the child still runs: it gets a cancel request
		settle(s, b, journal.Settlement{Run: "k", Status: journal.RunFailed})
		s.equal("the child", s.view("k").Status, journal.RunCancelled)
		v := s.view("p")
		s.equal("kept", len(v.Records), 0)
		last := v.Past[len(v.Past)-1]
		s.equal("in the attempt that asked", fmt.Sprintf("%d %s", last.Attempt, last.Records[0].ID), "1 "+at.EndSignal())
	})

	h.run(t, "a job declined while its cancel was asked for sends a new key when its parent starts it again", func(s *suite) {
		call := func(p journal.Begun) journal.BeginRequest {
			if err := s.store.Put(ctx, "p", p.Lease, journal.Record{Key: "c#0", ID: "c", Kind: journal.KindCall, Action: "f", Status: journal.StatusWaiting, Attempt: p.Attempt}); err != nil {
				s.Fatal(err)
			}
			kid := req("k")
			kid.Parent = &journal.Parent{Run: "p", Address: journal.Address{Instance: p.Instance, Attempt: p.Attempt, Key: "c#0"}.String(), Identity: "i/c"}
			kid.ParentLease, kid.LeaseOver = p.Lease, true
			return kid
		}
		p := begin(s, req("p"))
		kid := begin(s, call(p))
		settle(s, p, journal.Settlement{Run: "p", Status: journal.RunWaiting})
		s.mustReset("p", journal.ResetRequest{From: "c#0"}) // the child runs on, asked to stop
		settle(s, kid, journal.Settlement{Run: "k", Status: journal.RunFailed, BodyTries: 1, BodyDefinite: true, Err: &journal.SavedError{Msg: "declined"}})
		again := begin(s, call(begin(s, req("p"))))
		s.equal("the body's declines", again.Declines[journal.BodyKey(again.Instance)], 1)
	})

	// family is a parent parked on a Spawn of two, and its running children.
	family := func(s *suite) (at journal.Address, a, b journal.Begun) {
		p := begin(s, req("p"))
		at = journal.Address{Instance: p.Instance, Attempt: 1, Key: "c#0"}
		if err := s.store.Put(ctx, "p", p.Lease, journal.Record{Key: "c#0", ID: "c", Kind: journal.KindSpawn, Action: "f", Status: journal.StatusDone, Definite: true, Attempt: 1},
			journal.Record{Key: "w#0", ID: "w", Kind: journal.KindWait, Action: at.GroupSignal(), Status: journal.StatusWaiting, Attempt: 1}); err != nil {
			s.Fatal(err)
		}
		kids := make([]journal.Begun, 2)
		for i := range kids {
			r := req(fmt.Sprintf("k%d", i))
			r.Parent = &journal.Parent{Run: "p", Address: at.String(), Identity: fmt.Sprintf("i/c%d", i), Index: i, Size: 2}
			r.ParentLease, r.LeaseOver = p.Lease, true
			kids[i] = begin(s, r)
			if err := s.store.Put(ctx, r.Run, kids[i].Lease, rec("a#0", journal.StatusDone)); err != nil {
				s.Fatal(err)
			}
		}
		settle(s, p, journal.Settlement{Run: "p", Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "w#0", Signal: at.GroupSignal()}}})
		return at, kids[0], kids[1]
	}

	for _, kind := range []string{"a Call", "an Ended", "a Done"} {
		for _, first := range []string{"the reset", "the take"} {
			h.run(t, "a child reset alone against its parent taking "+kind+": "+first+" is first", func(s *suite) {
				p := begin(s, req("p"))
				at := journal.Address{Instance: p.Instance, Attempt: 1, Key: "c#0"}
				start := journal.Record{Key: "c#0", ID: "c", Kind: journal.KindSpawn, Action: "f", Status: journal.StatusDone, Attempt: 1}
				taker := journal.Record{Key: "w#0", ID: "w", Kind: journal.KindWait, Status: journal.StatusDone, Attempt: 1}
				kid := req("k")
				kid.Parent = &journal.Parent{Run: "p", Address: at.String(), Identity: "i/c", Size: 1, Each: kind == "an Ended"}
				kid.ParentLease, kid.LeaseOver = p.Lease, true
				signal := map[string]string{"a Call": at.EndSignal(), "an Ended": at.EndedSignal(), "a Done": at.GroupSignal()}[kind]
				if kind == "a Call" {
					start.Kind, start.Status, kid.Parent.Size = journal.KindCall, journal.StatusWaiting, 0
					taker = start
					taker.Status = journal.StatusFailed
				}
				if kind == "an Ended" {
					kid.Parent.Size = 2 // the group is still open
				}
				if err := s.store.Put(ctx, "p", p.Lease, start); err != nil {
					s.Fatal(err)
				}
				settle(s, begin(s, kid), journal.Settlement{Run: "k", Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
				for _, r := range s.view("p").Untaken() { // what the parent's pass read
					if r.ID == signal {
						taker.Took = r.Key
					}
				}
				if taker.Took == "" {
					s.Fatal("the end did not reach the parent")
				}
				take := func() error { return s.store.Put(ctx, "p", p.Lease, taker) }
				reset := func() error { return s.reset("k", journal.ResetRequest{From: journal.FromBody}) }
				if first == "the take" || kind == "a Done" { // a group's Done closes it at once, taken or not
					if first == "the reset" {
						if err := reset(); !errors.Is(err, journal.ErrMisuse) {
							s.Fatalf("the reset, once the group closed: %v", err)
						}
					}
					if err := take(); err != nil {
						s.Fatalf("the take: %v", err)
					}
					if err := reset(); !errors.Is(err, journal.ErrMisuse) {
						s.Fatalf("the reset after the take: %v", err)
					}
					return
				}
				if err := reset(); err != nil {
					s.Fatal(err)
				}
				before := s.dump("p")
				if err := take(); !errors.Is(err, journal.ErrLeaseLost) {
					s.Fatalf("the take of an end that was withdrawn: %v", err)
				}
				s.equal("the parent", s.dump("p"), before)
			})
		}
	}

	h.run(t, "a child reset alone takes its end back from the group", func(s *suite) {
		_, a, b := family(s)
		settle(s, a, journal.Settlement{Run: "k0", Status: journal.RunFailed})
		s.mustReset("k0", journal.ResetRequest{From: "a#0"})
		settle(s, b, journal.Settlement{Run: "k1", Status: journal.RunDone})
		s.equal("one child runs again, so there is no Done", len(s.view("p").Untaken()), 0)
		s.equal("the parent waits on", s.view("p").Status, journal.RunWaiting)
		settle(s, begin(s, req("k0")), journal.Settlement{Run: "k0", Status: journal.RunDone})
		s.equal("Done", len(s.view("p").Untaken()), 1)
		s.equal("the parent is due", s.view("p").Status, journal.RunQueued)
	})

	for _, how := range []string{"resumed", "reset alone", "cancelled"} {
		h.run(t, "a parked parent stops with its changed child and is due when it is "+how, func(s *suite) {
			_, a, _ := family(s)
			settle(s, a, journal.Settlement{Run: "k0", Status: journal.RunChanged, Err: &journal.SavedError{Msg: "a#0 differs", Code: "changed"}})
			v := s.view("p")
			s.equal("the parent", v.Status, journal.RunChanged)
			s.equal("names the child", v.Err != nil && strings.Contains(v.Err.Msg, "k0") && strings.Contains(v.Err.Msg, "a#0 differs"), true)
			switch how {
			case "resumed":
				r := req("k0")
				r.Resume = true
				begin(s, r)
			case "reset alone":
				s.mustReset("k0", journal.ResetRequest{From: "a#0"})
			case "cancelled":
				s.cancel("k0")
			}
			s.equal("the parent", s.view("p").Status, journal.RunQueued)
		})
	}

	h.run(t, "a failed child resumed before its end is taken sends its new end", func(s *suite) {
		_, a, b := family(s)
		settle(s, a, journal.Settlement{Run: "k0", Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
		r := req("k0")
		r.Resume = true
		again := begin(s, r)
		settle(s, b, journal.Settlement{Run: "k1", Status: journal.RunDone})
		s.equal("no Done while it runs", len(s.view("p").Untaken()), 0)
		settle(s, again, journal.Settlement{Run: "k0", Status: journal.RunDone})
		kept := s.view("p").Untaken()
		s.equal("one Done", len(kept), 1)
		s.equal("with its new end", strings.Contains(string(kept[0].Output), `"failed"`), false)
	})

	h.run(t, "a child that starts again keeps what it was, not what its own children made it", func(s *suite) {
		call := func(b journal.Begun, run, key string) string {
			if err := s.store.Put(ctx, journal.RunID(run), b.Lease, journal.Record{Key: key, ID: key[:1], Kind: journal.KindCall, Action: "f", Status: journal.StatusWaiting, Attempt: 1}); err != nil {
				s.Fatal(err)
			}
			return journal.Address{Instance: b.Instance, Attempt: 1, Key: key}.String()
		}
		p := begin(s, req("p"))
		kid := req("k")
		kid.Parent = &journal.Parent{Run: "p", Address: call(p, "p", "c#0"), Identity: "i/c"}
		kid.ParentLease, kid.LeaseOver = p.Lease, true
		k := begin(s, kid)
		grand := req("g")
		grand.Parent = &journal.Parent{Run: "k", Address: call(k, "k", "e#0"), Identity: "i/e"}
		grand.ParentLease, grand.LeaseOver = k.Lease, true
		settle(s, begin(s, grand), journal.Settlement{Run: "g", Status: journal.RunWaiting})
		settle(s, k, journal.Settlement{Run: "k", Status: journal.RunWaiting})
		again := req("k")
		again.Parent = &journal.Parent{Run: "p", Address: call(p, "p", "d#0"), Identity: "i/c"}
		again.ParentLease, again.LeaseOver = p.Lease, true
		begin(s, again)
		s.equal("the grandchild", s.view("g").Status, journal.RunCancelled)
		s.equal("the attempt before", s.view("k").Attempts[0].Status, journal.RunWaiting)
	})

	h.run(t, "the time a run stood changed counts once, and only for the Calls open then", func(s *suite) {
		stop := begin(s, req("r"))
		if err := s.store.Put(ctx, "r", stop.Lease, rec("a#0", journal.StatusDone)); err != nil {
			s.Fatal(err)
		}
		settle(s, stop, journal.Settlement{Run: "r", Status: journal.RunChanged, Err: &journal.SavedError{Msg: "a#0 differs", Code: "changed"}})
		s.clock.Advance(72 * time.Hour)
		s.mustReset("r", journal.ResetRequest{From: "a#0"})
		next := req("r")
		next.Now = s.clock.Now()
		b := begin(s, next)
		wake := next.Now.Add(10 * time.Hour)
		if err := s.store.Put(ctx, "r", b.Lease, journal.Record{Key: "c#0", ID: "c", Kind: journal.KindCall, Action: "f", Status: journal.StatusWaiting, Attempt: b.Attempt, WakeAt: wake}); err != nil {
			s.Fatal(err)
		}
		settle(s, b, journal.Settlement{Run: "r", Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
		next.Resume = true
		begin(s, next)
		s.equal("the later Call's deadline", s.view("r").Records[0].WakeAt.Equal(wake), true)
	})

	storeRules(t, h)

	h.run(t, "a child starts again once per call of its parent, in the place that call gives it", func(s *suite) {
		p := begin(s, req("p"))
		spawn := journal.Record{Key: "c#0", ID: "c", Kind: journal.KindCall, Action: "f", Status: journal.StatusRunning, Attempt: 1}
		if err := s.store.Put(ctx, "p", p.Lease, spawn); err != nil {
			s.Fatal(err)
		}
		at := journal.Address{Instance: p.Instance, Attempt: 1, Key: "c#0"}
		kid := req("k")
		kid.Parent = &journal.Parent{Run: "p", Address: at.String(), Identity: "i/c"}
		kid.ParentLease, kid.LeaseOver = p.Lease, true
		b := begin(s, kid)
		settle(s, b, journal.Settlement{Run: "k", Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
		s.equal("the end is at the parent", len(s.view("p").Untaken()), 1)
		same, err := s.store.Begin(ctx, kid)
		if err != nil || same.Lease.Token != "" {
			s.Fatalf("the same call again: %+v, %v", same, err)
		}
		s.equal("the same call again starts nothing", s.view("k").Attempt, 1)

		s.equal("nor sends its end twice", len(s.view("p").Untaken()), 1)

		// the parent's next attempt makes a list of what was one call
		settle(s, p, journal.Settlement{Run: "p", Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}, Anchor: "c#0"})
		s.mustReset("p", journal.ResetRequest{From: "c#0"})
		if _, err := s.store.Begin(ctx, kid); !errors.Is(err, journal.ErrLeaseLost) {
			s.Fatalf("for the call of an attempt that a reset ended: %v", err)
		}
		p = begin(s, req("p"))
		again := req("k")
		again.Version = 2
		again.Parent = &journal.Parent{Run: "p", Address: at.String(), Identity: "i/c"}
		again.ParentLease, again.LeaseOver = p.Lease, true
		before := s.dump("k")
		again.Parent.Address = journal.Address{Instance: p.Instance, Attempt: 1, Key: "d#0"}.String()
		if _, err := s.store.Begin(ctx, again); !errors.Is(err, journal.ErrLeaseLost) {
			s.Fatalf("for a call the parent no longer holds: %v", err)
		}
		s.equal("a refused start changes nothing", s.dump("k") == before, true)
		spawn.Kind, spawn.Attempt = journal.KindSpawn, 2
		if err := s.store.Put(ctx, "p", p.Lease, spawn); err != nil {
			s.Fatal(err)
		}
		*again.Parent = journal.Parent{Run: "p", Address: journal.Address{Instance: p.Instance, Attempt: 2, Key: "c#0"}.String(), Identity: "i/c", Index: 2, Size: 3, Each: true, Counts: true, Detached: true}
		begin(s, again)
		k := s.view("k")
		s.equal("the child's place", *k.Parent, *again.Parent)
		s.equal("attempt, and the version the call names", fmt.Sprint(k.Attempt, k.Pin, k.Version), "2 2 2")
	})
}

func unJSON(t *testing.T, b []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatal(err)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
