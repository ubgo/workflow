package journaltest

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/ubgo/workflow/journal"
)

// storeCase is a case that speaks to the store as a host does, with no flow.
type storeCase struct {
	*suite
	ctx   context.Context
	calls map[string]journal.Lease // by the address of a call: the lease of the pass that made it
}

// journalCase is one case of JournalSuite.
type journalCase struct {
	name string
	run  func(s storeCase)
}

func (s storeCase) request(run string, parent *journal.Parent) journal.BeginRequest {
	var pass journal.Lease // a child's start is a write of its parent's pass
	if parent != nil {
		pass = s.calls[parent.Address]
	}
	return journal.BeginRequest{
		ParentLease: pass,
		LeaseOver:   true,
		Run:         journal.RunID(run),
		Flow:        "f",
		Version:     1,
		Input:       []byte(`"x"`),
		InputFP:     "fp",
		Codec:       journal.JSONCodec,
		KeyHash:     "sha256",
		Writer:      "w1",
		Labels:      map[string]string{"team": "a"},
		Parent:      parent,
		Now:         s.clock.Now(),
	}
}

func (s storeCase) begin(r journal.BeginRequest) journal.Begun {
	s.Helper()
	b, err := s.store.Begin(s.ctx, r)
	if err != nil {
		s.Fatalf("begin %s: %v", r.Run, err)
	}
	return b
}

func (s storeCase) start(run string, parent *journal.Parent) journal.Begun {
	s.Helper()
	return s.begin(s.request(run, parent))
}

func (s storeCase) settle(run string, b journal.Begun, set journal.Settlement) {
	s.Helper()
	set.Run = journal.RunID(run)
	if set.Now.IsZero() {
		set.Now = s.clock.Now()
	}
	if _, err := s.store.Settle(s.ctx, b.Lease, set); err != nil {
		s.Fatalf("settle %s: %v", run, err)
	}
}

func (s storeCase) put(run string, b journal.Begun, recs ...journal.Record) {
	s.Helper()
	for i := range recs {
		recs[i].ID, recs[i].Attempt = recs[i].Key[:len(recs[i].Key)-2], b.Attempt
	}
	if err := s.store.Put(s.ctx, journal.RunID(run), b.Lease, recs...); err != nil {
		s.Fatalf("put into %s: %v", run, err)
	}
}

// callAt is the address of a call that a pass made.
func callAt(b journal.Begun, key string) journal.Address {
	return journal.Address{Instance: b.Instance, Attempt: b.Attempt, Key: key}
}

// childOf is the start of a child by a pass of its parent, in a place that parent
// says.
func (s storeCase) childOf(pass journal.Begun, run string, parent *journal.Parent) journal.BeginRequest {
	r := s.request(run, parent)
	r.ParentLease = pass.Lease
	return r
}

// call makes a waiting Call in a run, and returns the parent of its child.
func (s storeCase) call(run string, b journal.Begun, key string) *journal.Parent {
	s.Helper()
	s.put(run, b, journal.Record{Key: key, Kind: journal.KindCall, Action: "f", Status: journal.StatusWaiting})
	at := callAt(b, key).String()
	s.calls[at] = b.Lease
	return &journal.Parent{Run: journal.RunID(run), Address: at, Identity: "i/" + key}
}

// waitsOn parks a run on its Call.
func (s storeCase) waitsOn(run string, b journal.Begun, key string) {
	s.Helper()
	s.settle(run, b, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindCall, Key: key}}})
}

// family is a parent parked on a Spawn of two, and its running children.
func (s storeCase) family() (at journal.Address, a, b journal.Begun) {
	p := s.start("p", nil)
	at = callAt(p, "c#0")
	s.put("p", p, journal.Record{
		Key:      "c#0",
		ID:       "c",
		Kind:     journal.KindSpawn,
		Action:   "f",
		Status:   journal.StatusDone,
		Definite: true,
		Attempt:  1,
	},
		journal.Record{Key: "w#0", ID: "w", Kind: journal.KindWait, Action: at.GroupSignal(), Status: journal.StatusWaiting, Attempt: 1})
	kids := make([]journal.Begun, 2)
	for i := range kids {
		r := s.childOf(p, fmt.Sprintf("k%d", i), &journal.Parent{Run: "p", Address: at.String(), Identity: fmt.Sprintf("i/c%d", i), Index: i, Size: 2})
		kids[i] = s.begin(r)
		s.put(string(r.Run), kids[i], doRecord("a#0", journal.StatusDone))
	}
	s.settle("p", p, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "w#0", Signal: at.GroupSignal()}}})
	return at, kids[0], kids[1]
}

// failedRun is how a run ends whose body returned an error.
var failedRun = journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}}

// doRecord is the record of a Do with an input.
func doRecord(key string, st journal.Status) journal.Record {
	return journal.Record{
		Key:     key,
		ID:      key[:len(key)-2],
		Kind:    journal.KindDo,
		Status:  st,
		Attempt: 1,
		Input:   []byte(`"` + key + `"`),
		Request: "i/" + key,
	}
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
