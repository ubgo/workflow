package backendtest

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var aliasCases = []testCase{
	{"memory/arguments-are-copied", aliasArguments},
	{"memory/answers-are-copies", aliasAnswers},
	{"memory/changes-are-copies", aliasChanges},
}

// scribble writes over everything v points at: the bytes, elements and map
// values a caller may still hold after a call. The fields of v itself stay.
func scribble(v reflect.Value, inside bool) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			scribble(v.Elem(), true)
		}
	case reflect.Slice:
		for i := range v.Len() {
			scribble(v.Index(i), true)
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			was := reflect.New(v.Type().Elem()).Elem() // a value in a map cannot be set, a copy that points at the same can
			was.Set(v.MapIndex(k))
			scribble(was, true)
			v.SetMapIndex(k, reflect.Zero(v.Type().Elem()))
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Field(i); f.CanSet() {
				scribble(f, inside)
			}
		}
	case reflect.String:
		if inside && v.CanSet() {
			v.SetString("scribbled")
		}
	case reflect.Uint8:
		if inside && v.CanSet() {
			v.SetUint('X')
		}
	}
}

// everything is all the backend answers about a run, as text no write to
// shared memory can change.
func (f *fixture) everything(id workflow.RunID) string {
	f.t.Helper()
	b, err := json.Marshal(f.answers(id))
	f.noErr("marshal", err)
	return string(b)
}

// wantKept writes over values that went into a call or came out of one, and fails
// the case when that changes an answer about the run. what names the values.
func (f *fixture) wantKept(id workflow.RunID, what string, values ...any) {
	f.t.Helper()
	was := f.everything(id)
	for _, v := range values {
		scribble(reflect.ValueOf(v).Elem(), false)
	}
	if is := f.everything(id); is != was {
		f.t.Fatalf("writing to %s changed the store:\n%s\nwas\n%s", what, is, was)
	}
}

// aliasLimit is the limit key a run of the cases below names in its admission.
const aliasLimit = "al/tenant"

// startLimit is the one its start names.
const startLimit = "~al"

// answers are the reads of a run, its flow's versions, the schedules and what is
// known of the two limits.
func (f *fixture) answers(id workflow.RunID) []any {
	f.t.Helper()
	row := f.get(id)
	snap, err := f.be.Snapshot(f.ctx, id)
	f.noErr("snapshot", err)
	in, _ := f.be.Input(f.ctx, id, "a#0") // before its Put: none
	out := []any{&row, &snap, &in}
	if backend.Has(f.be, backend.CapView) {
		view, err := f.viewer().View(f.ctx, id)
		f.noErr("view", err)
		out = append(out, &view)
	}
	if backend.Has(f.be, backend.CapQuery) {
		p, err := f.querier().Query(f.ctx, backend.RunQuery{Flow: "al"})
		f.noErr("query", err)
		out = append(out, &p)
	}
	if backend.Has(f.be, backend.CapFlowVersions) {
		vs, err := f.versioner().FlowVersion(f.ctx, backend.FlowVersionOp{Flow: "al"})
		f.noErr("flow versions", err)
		out = append(out, &vs)
	}
	if backend.Has(f.be, backend.CapSchedules) {
		s := f.scheduler()
		all, err := s.ListSchedules(f.ctx)
		f.noErr("list schedules", err)
		due, err := s.FireDue(f.ctx, 10)
		f.noErr("fire due", err)
		out = append(out, &all, &due)
	}
	if backend.Has(f.be, backend.CapLimits) {
		for _, key := range []string{aliasLimit, startLimit} {
			n, most, err := f.limiter().Holding(f.ctx, key)
			f.noErr("holding", err)
			slots, _ := most.N()
			out = append(out, &[]int{n, slots})
		}
	}
	return out
}

// rich is a run that uses every field that is not a plain value.
func (f *fixture) rich() backend.NewRun {
	nr := newRun("al", "rich")
	nr.Signal = &journal.Record{ID: "first", Output: []byte(`"hello"`)}
	if backend.Has(f.be, backend.CapLabels) {
		nr.Labels = map[string]string{"tenant": "acme"}
	}
	if backend.Has(f.be, backend.CapLimits) {
		nr.Limits = []journal.LimitKey{{Key: startLimit, Max: 1}}
	}
	return nr
}

// richRecord is a record with every field that is not a plain value.
func richRecord() journal.Record {
	r := rec("a#0", journal.StatusFailed)
	r.Input, r.Canon, r.Output, r.Codec = []byte(`{"n":1}`), []byte(`{"n":1}`), []byte(`2`), journal.JSONCodec
	r.Err, r.TryErrs = &journal.SavedError{Msg: "no", Type: []byte(`{}`)}, []journal.SavedError{{Msg: "try", Type: []byte(`{}`)}}
	return r
}

// parked is a settlement with every field that is not a plain value and that
// a waiting run keeps.
func parked(now time.Time) journal.Settlement {
	return journal.Settlement{Status: journal.RunWaiting, DueAt: now, Progress: []byte(`"half"`),
		Waits: []journal.Waiting{{Kind: journal.KindSleep, Key: "nap#0", Until: now}}}
}

// aliasArguments: what a caller does to a map or a slice after a call returned
// changes nothing in the store. The backend must copy what it is given.
func aliasArguments(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := f.rich()
	id := f.create(nr)[0]
	kept := func(what string, arg any) {
		t.Helper()
		f.wantKept(id, "the caller's "+what+" after the call", arg)
	}
	kept("NewRun", &nr)
	if backend.Has(f.be, backend.CapSchedules) {
		row := namedSched("al", f.now().Add(-time.Second))
		f.noErr("put schedule", f.scheduler().PutSchedule(f.ctx, row, false))
		kept("ScheduleRow", &row)
	}
	req := f.request("n1", 10, "al")
	cs, _, err := f.be.Claim(f.ctx, req)
	if err != nil || len(cs) != 1 {
		t.Fatalf("claim: %d runs, %v; want 1", len(cs), err)
	}
	served := req.Flows["al"]
	kept("ServedFlow", &served)
	if backend.Has(f.be, backend.CapLimits) {
		in := backend.Admission{
			Run:     id,
			Lease:   cs[0].Lease,
			Keys:    []journal.LimitKey{{Key: aliasLimit, Max: 1}},
			Max:     map[string]backend.Limit{aliasLimit: backend.MaxRuns(2)},
			Outside: map[string]int{aliasLimit: 1},
		}
		if ok, _, err := f.limiter().Admit(f.ctx, in); err != nil || !ok {
			t.Fatalf("admit: %v, %v; want the run let in", ok, err)
		}
		kept("Admission", &in)
	}
	recs := []journal.Record{richRecord()}
	f.noErr("put", f.be.Put(f.ctx, id, cs[0].Lease, recs...))
	kept("Records", &recs)
	sig := journal.Record{ID: "more", Output: []byte(`"again"`)}
	f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, sig)))
	kept("signal", &sig)
	set := journal.Settlement{Run: id, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no", Type: []byte(`{}`)}, Progress: []byte(`"half"`)}
	f.noErr("settle", errOf(f.be.Settle(f.ctx, cs[0].Lease, set)))
	kept("failed Settlement", &set)
	f.noErr("resume", errOf(f.be.Resume(f.ctx, id)))
	c := f.claimOne("al", id)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, chargeRecord(c))) // a call that a reset can give a new key
	set = parked(f.now().Add(time.Hour))
	set.Run = id
	f.noErr("settle", errOf(f.be.Settle(f.ctx, c.Lease, set)))
	kept("waiting Settlement", &set)
	again := journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}}
	f.reset(id, again)
	kept("ResetRequest", &again)
	c = f.claimOne("al", id)
	set = journal.Settlement{Run: id, Status: journal.RunDone, Output: []byte(`{"n":1}`), Codec: journal.JSONCodec}
	f.noErr("settle", errOf(f.be.Settle(f.ctx, c.Lease, set)))
	kept("done Settlement", &set)
}

// aliasAnswers: what a caller does to an answer changes nothing in the store.
// The backend must copy what it returns: else a page that formats a row races
// with a write of that run.
func aliasAnswers(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(f.rich())[0]
	if backend.Has(f.be, backend.CapSchedules) {
		f.noErr("put schedule", f.scheduler().PutSchedule(f.ctx, namedSched("al", f.now().Add(-time.Second)), false))
	}
	kept := func(what string, answers ...any) {
		t.Helper()
		f.wantKept(id, "the answer of "+what, answers...)
	}
	c := f.claimOne("al", id)
	lease := c.Lease
	f.noErr("put", f.be.Put(f.ctx, id, lease, richRecord()))
	kept("Claim", &c)
	kept("the reads of a running run", f.answers(id)...)
	set := parked(f.now().Add(time.Hour))
	set.Run = id
	f.noErr("settle", errOf(f.be.Settle(f.ctx, lease, set)))
	kept("the reads of a waiting run", f.answers(id)...)
	f.reset(id, journal.ResetRequest{From: journal.FromStart})
	c = f.claimOne("al", id)
	set = journal.Settlement{Run: id, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no", Type: []byte(`{}`)}}
	f.noErr("settle", errOf(f.be.Settle(f.ctx, c.Lease, set)))
	kept("the reads of a failed run", f.answers(id)...)
	f.reset(id, journal.ResetRequest{From: journal.FromBody})
	f.done(f.claimOne("al", id))
	kept("the reads of a done run", f.answers(id)...)
}

// aliasChanges: the changes a write answers are copies as well, down to the error
// in one: else an observer that edits what it is told changes why a run failed.
// Each write here answers the end of a failed child. A Resume is not among them:
// it answers runs that are due, which have no error.
func aliasChanges(t *testing.T, h Harness) {
	for what, write := range map[string]func(f *fixture, fam family) ([]journal.Change, error){
		"Cancel": func(f *fixture, fam family) ([]journal.Change, error) { return f.be.Cancel(f.ctx, fam.child) },
		"Reset": func(f *fixture, fam family) ([]journal.Change, error) {
			return f.be.Reset(f.ctx, fam.parent, f.operatorLease(fam.parent), journal.ResetRequest{From: "pay#0"})
		},
		"Claim": func(f *fixture, fam family) ([]journal.Change, error) { // it ends the parent, whose worker is dead, and so the child
			f.claimOne("parent", fam.parent)
			f.cancel("a running run", fam.parent, false, nil)
			f.wait(f.lease + f.lease/4)
			_, cs, err := f.be.Claim(f.ctx, f.request("n2", 0, "other"))
			return cs, err
		},
	} {
		f := newFixture(t, h)
		fam := f.family(nil)
		kid := f.claimOne("child", fam.child)
		cs, err := f.be.Settle(f.ctx, kid.Lease, journal.Settlement{
			Run:    fam.child,
			Status: journal.RunFailed,
			Err:    &journal.SavedError{Msg: "no", Type: []byte(`{}`)},
		})
		f.noErr("settle", err)
		f.wantKept(fam.child, "the changes of Settle", &cs)
		cs, err = write(f, fam)
		f.noErr(what, err)
		f.wantStatus(fam.child, journal.RunCancelled)
		f.wantKept(fam.child, "the changes of "+what, &cs)
	}
}
