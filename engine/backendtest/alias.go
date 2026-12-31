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
}

// scribble writes over everything v points at: the bytes, elements and map
// values a caller may still hold after a call. What v itself holds stays.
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

// answers are the reads of a run, its flow's versions and the schedules.
func (f *fixture) answers(id workflow.RunID) []any {
	f.t.Helper()
	row := f.get(id)
	snap, err := f.be.Snapshot(f.ctx, id)
	f.noErr("snapshot", err)
	in, _ := f.be.Input(f.ctx, id, "a#0") // before its Put: none
	out := []any{&row, &snap, &in}
	if v, ok := f.be.(backend.Viewer); ok && backend.Has(f.be, backend.CapView) {
		view, err := v.View(f.ctx, id)
		f.noErr("view", err)
		out = append(out, &view)
	}
	if q, ok := f.be.(backend.Querier); ok && backend.Has(f.be, backend.CapQuery) {
		p, err := q.Query(f.ctx, backend.RunQuery{Flow: "al"})
		f.noErr("query", err)
		out = append(out, &p)
	}
	if v, ok := f.be.(backend.FlowVersioner); ok && backend.Has(f.be, backend.CapFlowVersions) {
		vs, err := v.FlowVersion(f.ctx, backend.FlowVersionOp{Flow: "al"})
		f.noErr("flow versions", err)
		out = append(out, &vs)
	}
	if s, ok := f.be.(backend.Scheduler); ok && backend.Has(f.be, backend.CapSchedules) {
		all, err := s.ListSchedules(f.ctx)
		f.noErr("list schedules", err)
		due, err := s.FireDue(f.ctx, 10)
		f.noErr("fire due", err)
		out = append(out, &all, &due)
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
		nr.Limits = []journal.LimitKey{{Key: "~al", Max: 1}}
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

// aliasArguments: what a caller does to a map or slice after a call returned
// changes nothing in the store (design 6.2: the backend stores a run's fields
// and never changes them).
func aliasArguments(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := f.rich()
	id := f.create(nr)[0]
	kept := func(what string, arg any) {
		t.Helper()
		was := f.everything(id)
		scribble(reflect.ValueOf(arg).Elem(), false)
		if is := f.everything(id); is != was {
			t.Fatalf("writing to the caller's %s after the call changed the store:\n%s\nwas\n%s", what, is, was)
		}
	}
	kept("NewRun", &nr)
	if s, ok := f.be.(backend.Scheduler); ok && backend.Has(f.be, backend.CapSchedules) {
		row := namedSched("al", f.now().Add(-time.Second))
		f.noErr("put schedule", s.PutSchedule(f.ctx, row, false))
		kept("ScheduleRow", &row)
	}
	req := f.request("n1", 10, "al")
	cs, _, err := f.be.Claim(f.ctx, req)
	if err != nil || len(cs) != 1 {
		t.Fatalf("claim: %d runs, %v; want 1", len(cs), err)
	}
	served := req.Flows["al"]
	kept("ServedFlow", &served)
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
	set = parked(f.now().Add(time.Hour))
	set.Run = id
	f.noErr("settle", errOf(f.be.Settle(f.ctx, f.claimOne("al", id).Lease, set)))
	kept("waiting Settlement", &set)
}

// aliasAnswers: what a caller does to an answer changes nothing in the store,
// so a page that formats a row never races with a write of the run.
func aliasAnswers(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(f.rich())[0]
	if s, ok := f.be.(backend.Scheduler); ok && backend.Has(f.be, backend.CapSchedules) {
		f.noErr("put schedule", s.PutSchedule(f.ctx, namedSched("al", f.now().Add(-time.Second)), false))
	}
	kept := func(what string, answers ...any) {
		t.Helper()
		was := f.everything(id)
		for _, a := range answers {
			scribble(reflect.ValueOf(a).Elem(), false)
		}
		if is := f.everything(id); is != was {
			t.Fatalf("writing to the answer of %s changed the store:\n%s\nwas\n%s", what, is, was)
		}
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
}
