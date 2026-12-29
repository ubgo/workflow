package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// host is a case that speaks to the store as a host does, with no flow.
type host struct {
	*suite
	ctx   context.Context
	calls map[string]journal.Lease // by the address of a call: the lease of the pass that made it
}

func (s host) request(run string, parent *journal.Parent) journal.BeginRequest {
	var pass journal.Lease // a child's start is a write of its parent's pass
	if parent != nil {
		pass = s.calls[parent.Address]
	}
	return journal.BeginRequest{ParentLease: pass, LeaseOver: true, Run: journal.RunID(run), Flow: "f", Version: 1, Input: []byte(`"x"`), InputFP: "fp", Codec: journal.JSONCodec, KeyHash: "sha256", Writer: "w1", Labels: map[string]string{"team": "a"}, Parent: parent, Now: s.clock.Now()}
}

func (s host) begin(r journal.BeginRequest) journal.Begun {
	s.Helper()
	b, err := s.store.Begin(s.ctx, r)
	if err != nil {
		s.Fatalf("begin %s: %v", r.Run, err)
	}
	return b
}

func (s host) start(run string, parent *journal.Parent) journal.Begun {
	s.Helper()
	return s.begin(s.request(run, parent))
}

func (s host) settle(run string, b journal.Begun, set journal.Settlement) {
	s.Helper()
	set.Run, set.Now = journal.RunID(run), s.clock.Now()
	if _, err := s.store.Settle(s.ctx, b.Lease, set); err != nil {
		s.Fatalf("settle %s: %v", run, err)
	}
}

func (s host) put(run string, b journal.Begun, recs ...journal.Record) {
	s.Helper()
	for i := range recs {
		recs[i].ID, recs[i].Attempt = recs[i].Key[:len(recs[i].Key)-2], b.Attempt
	}
	if err := s.store.Put(s.ctx, journal.RunID(run), b.Lease, recs...); err != nil {
		s.Fatalf("put into %s: %v", run, err)
	}
}

// call makes a waiting Call in a run, and returns the parent of its child.
func (s host) call(run string, b journal.Begun, key string) *journal.Parent {
	s.Helper()
	s.put(run, b, journal.Record{Key: key, Kind: journal.KindCall, Action: "f", Status: journal.StatusWaiting})
	at := journal.Address{Instance: b.Instance, Attempt: b.Attempt, Key: key}.String()
	s.calls[at] = b.Lease
	return &journal.Parent{Run: journal.RunID(run), Address: at, Identity: "i/" + key}
}

// waitsOn parks a run on its Call.
func (s host) waitsOn(run string, b journal.Begun, key string) {
	s.Helper()
	s.settle(run, b, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindCall, Key: key}}})
}

// storeRules are the promises no flow would notice a store breaking.
func storeRules(t *testing.T, h Harness) {
	run := func(name string, fn func(s host)) {
		h.run(t, name, func(s *suite) { fn(host{s, context.Background(), map[string]journal.Lease{}}) })
	}
	failed := journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}}

	run("labels, the writer and the progress are kept", func(s host) {
		b := s.start("r", nil)
		s.settle("r", b, journal.Settlement{Status: journal.RunWaiting, Progress: []byte(`5`)})
		s.settle("r", s.start("r", nil), journal.Settlement{Status: journal.RunWaiting}) // a pass that said nothing new
		s.reopen()
		v := s.view("r")
		s.equal("kept", fmt.Sprint(v.Labels["team"], v.Writer, string(v.Progress)), "aw15")
	})

	run("the errors of a job's tries are kept, and its dead workers counted", func(s host) {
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
	})

	run("a done run stays done although a cancel was asked", func(s host) {
		p := s.start("p", nil)
		k := s.start("k", s.call("p", p, "c#0"))
		s.waitsOn("p", p, "c#0")
		s.mustReset("p", journal.ResetRequest{From: "c#0"})
		s.settle("k", k, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
		s.equal("the child", s.view("k").Status, journal.RunDone)
	})

	run("a cancel asked before the worker died still ends the run", func(s host) {
		p := s.start("p", nil)
		s.start("k", s.call("p", p, "c#0"))
		s.waitsOn("p", p, "c#0")
		s.mustReset("p", journal.ResetRequest{From: "c#0"})
		s.reopen()
		s.equal("the child", s.start("k", nil).Status, journal.RunCancelled)
	})

	run("a new generation cancels its children, never a detached one", func(s host) {
		p := s.start("p", nil)
		detached := s.call("p", p, "e#0")
		detached.Detached = true
		s.settle("k", s.start("k", s.call("p", p, "c#0")), journal.Settlement{Status: journal.RunWaiting})
		s.settle("d", s.start("d", detached), journal.Settlement{Status: journal.RunWaiting})
		s.settle("p", p, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`"y"`), Codec: journal.JSONCodec, Instance: "i2", Target: 1}})
		s.equal("the child", s.view("k").Status, journal.RunCancelled)
		s.equal("the detached child", s.view("d").Status, journal.RunWaiting)
	})

	run("a reset starts the whole-run timeout again", func(s host) {
		p := s.start("p", nil)
		s.call("p", p, "c#0")
		s.settle("p", p, failed)
		s.clock.Advance(48 * time.Hour)
		s.mustReset("p", journal.ResetRequest{From: "c#0"})
		s.equal("counts from now", s.view("p").TimeoutFrom.Equal(s.clock.Now()), true)
	})

	run("a run given back for later is not due before, and says what it lacks until a host settles it", func(s host) {
		p := s.start("p", nil)
		s.settle("p", p, journal.Settlement{Abandon: true, DueAt: s.clock.Now().Add(time.Hour), NeedsKey: []string{"codec:x"}})
		s.equal("lacks", s.view("p").NeedsKey, []string{"codec:x"})
		s.mustSend("p", "sig", `1`)
		s.equal("no lease", s.start("p", nil).Lease == (journal.Lease{}), true)
		s.clock.Advance(time.Hour)
		s.settle("p", s.start("p", nil), journal.Settlement{Status: journal.RunWaiting})
		s.equal("lacks nothing", len(s.view("p").NeedsKey), 0)
	})

	run("an operator never takes a run a worker holds", func(s host) {
		b := s.start("p", nil)
		_, err := s.store.Begin(s.ctx, journal.BeginRequest{Run: "p", Operator: true, Now: s.clock.Now()})
		s.equal("refused", errors.Is(err, journal.ErrLeaseLost), true)
		s.settle("p", b, journal.Settlement{Status: journal.RunDone}) // whose lease still counts
	})

	run("an operator with a body of another version changes nothing", func(s host) {
		b := s.start("p", nil)
		s.call("p", b, "c#0")
		s.settle("p", b, failed)
		before := s.dump("p")
		op := s.request("p", nil)
		op.Operator, op.Version = true, 2
		if _, err := s.store.Begin(s.ctx, op); !errors.Is(err, journal.ErrPinned) {
			s.Fatalf("version 2: %v", err)
		}
		s.equal("the run", s.dump("p"), before)
		op.UpgradeFrom = 1
		s.settle("p", s.begin(op), journal.Settlement{Abandon: true})
	})

	run("what undid an effect stays marked on it when the effect is saved again", func(s host) {
		b := s.start("r", nil)
		effect := journal.Record{Key: "a#0", Kind: journal.KindDo, Status: journal.StatusDone, Definite: true, Request: "i/a"}
		s.put("r", b, effect, journal.Record{Key: "u#0", Kind: journal.KindDo, Status: journal.StatusDone, Definite: true, Request: "i/u", Compensates: "a#0"})
		s.settle("r", b, failed)
		s.mustReset("r", journal.ResetRequest{From: "u#0"})
		s.put("r", s.start("r", nil), effect)
		s.reopen()
		marks := s.record("r", "a#0").Compensation
		s.equal("marks", len(marks), 1)
		s.equal("by", fmt.Sprint(marks[0].By, marks[0].Outcome), fmt.Sprint("u#0", journal.UndoneDone))
	})

	// again is a child with a history, whose parent starts it again as change says.
	again := func(s host, change func(*journal.BeginRequest)) journal.Begun {
		p := s.start("p", nil)
		b := s.start("k", s.call("p", p, "c#0"))
		s.put("k", b, journal.Record{Key: "w#0", Kind: journal.KindWait, Action: "sig", Status: journal.StatusWaiting})
		for i := range 2 {
			s.mustSend("k", "sig", fmt.Sprint(i))
		}
		s.put("k", b, journal.Record{Key: "w#0", Kind: journal.KindWait, Action: "sig", Status: journal.StatusDone, Took: journal.SignalKey("sig", 0)})
		s.settle("k", b, journal.Settlement{Status: journal.RunDone, Output: []byte(`7`)})
		s.settle("p", p, failed)
		s.mustReset("p", journal.ResetRequest{From: "c#0"})
		s.clock.Advance(time.Hour)
		p = s.start("p", nil)
		r := s.request("k", s.call("p", p, "c#0"))
		r.Version = 2
		change(&r)
		return s.begin(r)
	}
	signals := func(s host) string {
		var out []string
		for _, r := range s.view("k").Untaken() {
			out = append(out, fmt.Sprint(string(r.Output), r.Offered))
		}
		return strings.Join(out, " ")
	}

	run("a child started again has a new attempt, version and timeout, and its signals back", func(s host) {
		b := again(s, func(*journal.BeginRequest) {})
		s.equal("attempt and pin", fmt.Sprint(b.Attempt, b.Pin, b.Version), "2 2 2")
		s.equal("counts from now", b.TimeoutFrom.Equal(s.clock.Now()), true)
		s.equal("signals, the taken one offered", signals(s), "0true 1false")
	})

	run("a child started again without the signals it took", func(s host) {
		again(s, func(r *journal.BeginRequest) { r.DropSignals = true })
		s.equal("signals", signals(s), "1false")
	})

	run("a done child that is kept is not started again, and its end is sent once more", func(s host) {
		b := again(s, func(r *journal.BeginRequest) { r.KeepDone = true })
		s.equal("the child", fmt.Sprintf("%s %d", b.Status, b.Attempt), "done 1")
		ends := s.view("p").Untaken()
		s.equal("ends at the parent", len(ends), 1)
		s.equal("with its result", strings.Contains(string(ends[0].Output), `"Status":"done"`), true)
	})

	run("a child asked to stop runs again when its parent starts it again", func(s host) {
		p := s.start("p", nil)
		s.start("k", s.call("p", p, "c#0"))
		s.waitsOn("p", p, "c#0")
		s.mustReset("p", journal.ResetRequest{From: "c#0"}) // it still runs, asked to stop
		s.reopen()
		k := s.start("k", s.call("p", s.start("p", nil), "c#0"))
		s.settle("k", k, journal.Settlement{Status: journal.RunWaiting})
		s.equal("the child", s.view("k").Status, journal.RunWaiting)
	})

	run("signals of every generation come back in the order they were sent", func(s host) {
		p := s.start("p", nil)
		at := s.call("p", p, "c#0")
		b := s.start("k", at)
		for i := range 3 {
			s.mustSend("k", "sig", fmt.Sprint(i))
		}
		took := func(b journal.Begun, i int) {
			s.put("k", b, journal.Record{Key: "w#0", Kind: journal.KindWait, Action: "sig", Status: journal.StatusDone, Took: journal.SignalKey("sig", i)})
		}
		took(b, 1)
		s.settle("k", b, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`"y"`), Codec: journal.JSONCodec, Instance: "i2", Target: 1}})
		b = s.start("k", at)
		s.equal("generation", b.Generation, 2)
		took(b, 0)
		s.settle("k", b, failed)
		s.settle("p", p, failed)
		s.mustReset("p", journal.ResetRequest{From: "c#0"})
		b = s.start("k", s.call("p", s.start("p", nil), "c#0"))
		s.equal("generation", b.Generation, 1)
		s.equal("signals", signals(s), "0true 1true 2false")
	})

	run("a grandchild that changed stops the whole line, and its reset frees it", func(s host) {
		p := s.start("p", nil)
		k := s.start("k", s.call("p", p, "c#0"))
		g := s.start("g", s.call("k", k, "e#0"))
		s.put("g", g, journal.Record{Key: "a#0", Kind: journal.KindDo, Status: journal.StatusDone})
		s.waitsOn("k", k, "e#0")
		s.waitsOn("p", p, "c#0")
		s.settle("g", g, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "a#0 differs", Code: "changed"}})
		s.equal("stopped", fmt.Sprint(s.view("k").Status, s.view("p").Status), "changedchanged")
		s.mustReset("g", journal.ResetRequest{From: "a#0"})
		s.equal("due", fmt.Sprint(s.view("k").Status, s.view("p").Status), "queuedqueued")
	})

	run("a group that counts only has no outputs", func(s host) {
		p := s.start("p", nil)
		at := s.call("p", p, "c#0")
		s.put("p", p, journal.Record{Key: "c#0", Kind: journal.KindSpawn, Action: "f", Status: journal.StatusDone, Definite: true})
		at.Size, at.Counts = 1, true
		s.settle("k", s.start("k", at), journal.Settlement{Status: journal.RunDone, Output: []byte(`"secret"`)})
		got := s.view("p").Untaken()
		s.equal("one Done", len(got), 1)
		var end journal.GroupEnd
		unJSON(s.T, got[0].Output, &end)
		s.equal("counted, without the output", fmt.Sprint(end.Succeeded, len(end.Children[0].Out)), "1 0")
	})
}
