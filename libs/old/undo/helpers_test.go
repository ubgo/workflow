package undo_test

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// book records what the test actions did and undid.
type book struct {
	mu     sync.Mutex
	undone []string
}

func (b *book) add(s string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.undone = append(b.undone, s)
}

func (b *book) list() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.undone)
}

// act is a test action with an undo.
type act struct {
	name  string
	keyed bool
	fail  func(in string) error
	book  *book
	runs  *int
	// undoFail, when set, is the Undo's error.
	undoFail func() error
	// keys, when set, gets the CallKey of every Undo.
	keys *[]string
	// keyedBy, when set, says whether the action is keyed now.
	keyedBy *bool
}

func (a act) Name() string { return a.name }
func (a act) Keyed() bool {
	if a.keyedBy != nil {
		return *a.keyedBy
	}
	return a.keyed
}
func (a act) Run(_ context.Context, in string) (string, error) {
	if a.runs != nil {
		*a.runs++
	}
	if a.fail != nil {
		if err := a.fail(in); err != nil {
			return "", err
		}
	}
	return a.name + "(" + in + ")", nil
}
func (a act) CanUndo() bool { return a.book != nil }
func (a act) Undo(ctx context.Context, in, out string) error {
	if a.keys != nil {
		k, _ := workflow.CallKey(ctx)
		*a.keys = append(*a.keys, k)
	}
	if a.undoFail != nil {
		if err := a.undoFail(); err != nil {
			return err
		}
	}
	a.book.add(a.name + ":" + in + "=" + out)
	return nil
}

func actions(t *testing.T, as ...act) []undo.Action {
	t.Helper()
	var out []undo.Action
	for _, a := range as {
		u, ok := undo.Undoable[string, string](a)
		if !ok {
			t.Fatalf("%s has no undo", a.name)
		}
		out = append(out, u)
	}
	return out
}

type readOnly struct{}

func (readOnly) Name() string                                     { return "read" }
func (readOnly) ReadOnly() bool                                   { return true }
func (readOnly) Run(_ context.Context, in string) (string, error) { return in, nil }

// dryRuns finds the rehearsal's run id by its label through the Observer.
func dryRuns(t *testing.T, store testStore) []workflow.RunID {
	t.Helper()
	var ids []workflow.RunID
	fl := workflow.Define("probe", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "read", readOnly{}, in)
	})
	_, err := workflow.RunInline(context.Background(), fl, "y", workflow.Store(store), workflow.DryRun(), workflow.Observe(func(o workflow.Observed) {
		if !slices.Contains(ids, o.Run) {
			ids = append(ids, o.Run)
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

type noEffect struct{}

func (noEffect) Name() string                                     { return "wait" }
func (noEffect) NoEffect() bool                                   { return true }
func (noEffect) Run(_ context.Context, in string) (string, error) { return in, nil }

// forgetful is a journal that lost the history of one generation, as
// retention prunes it.
type forgetful struct {
	journal.InlineStore
	generation int
}

func (f forgetful) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := f.InlineStore.View(ctx, run)
	v.Past = slices.DeleteFunc(slices.Clone(v.Past), func(s journal.Stretch) bool { return s.Generation == f.generation })
	return v, err
}

// pruning is a store that left only the line of the first generation of one
// run, as retention leaves it.
type pruning struct {
	journal.InlineStore
	run  workflow.RunID
	line journal.PrunedStretch
}

func (p pruning) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := p.InlineStore.View(ctx, run)
	v.Past = slices.Clone(v.Past)
	for i, s := range v.Past {
		if run == p.run && s.Generation == 1 {
			v.Past[i].Records, v.Past[i].Children, v.Past[i].Pruned = nil, nil, &p.line
		}
	}
	return v, err
}

// waitingChild reports one child run as still waiting, as a detached child
// would be.
type waitingChild struct {
	journal.InlineStore
	child journal.RunID
}

func (s waitingChild) View(ctx context.Context, id journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, id)
	if id == s.child {
		v.Status = journal.RunWaiting
	}
	return v, err
}

// sealed is a codec the undo's store does not have.
type sealed struct{}

func (sealed) Name() string { return "sealed" }
func (sealed) Marshal(_ context.Context, _ journal.CodecInfo, v any) ([]byte, error) {
	return json.Marshal(v)
}
func (sealed) Unmarshal(_ context.Context, _ journal.CodecInfo, b []byte, v any) error {
	return json.Unmarshal(b, v)
}

// operatorReset resets a stopped run as an operator would.
func operatorReset(t *testing.T, store testStore, run journal.RunID, req journal.ResetRequest) {
	t.Helper()
	ctx := context.Background()
	b, err := store.Begin(ctx, journal.BeginRequest{Run: run, Operator: true, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	req.Now = time.Now()
	if _, err := store.Reset(ctx, run, b.Lease, req); err != nil {
		t.Fatal(err)
	}
}

// noMark is a store that loses the mark of an undo. What undo itself says of a run that
// went on behind it is tested over this one: the mark refuses most of that before.
type noMark struct{ journal.InlineStore }

func (s noMark) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Undone != nil {
		return journal.Begun{}, nil
	}
	return s.InlineStore.Begin(ctx, req)
}

// numAct reads the payloads its target saved as strings into ints.
type numAct struct{ book *book }

func (numAct) Name() string                                { return "charge" }
func (numAct) Run(context.Context, int) (int, error)       { return 0, nil }
func (numAct) CanUndo() bool                               { return true }
func (a numAct) Undo(_ context.Context, in, out int) error { a.book.add("charge"); return nil }

// movingChild adds a record to one child run once moved is set, as a reset
// or resume of that child alone would.
type movingChild struct {
	journal.InlineStore
	child journal.RunID
	moved *bool
}

func (s movingChild) View(ctx context.Context, id journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, id)
	if id == s.child && *s.moved {
		v.Records = append(v.Records, journal.Record{Key: "charge#1", Kind: journal.KindDo, Action: "charge", Status: journal.StatusDone, Seq: 99})
	}
	return v, err
}

// views is a store of runs as written down here: Plan reads nothing else.
type views struct {
	journal.InlineStore
	runs map[journal.RunID]journal.View
}

func (s views) View(_ context.Context, run journal.RunID) (journal.View, error) {
	v, ok := s.runs[run]
	if !ok {
		return v, journal.ErrNotFound
	}
	return v, nil
}

var noon = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

// did is a call of a run: how it ended is the status, "?" for a try that may
// have happened.
func did(run, id, status string, seq int64) journal.Record {
	r := journal.Record{Key: id + "#0", ID: id, Kind: journal.KindDo, Action: "charge", Request: run + "/" + id, Keyed: true, Attempt: 1, Seq: seq,
		Status: journal.StatusDone, Definite: true, Input: []byte(`"x"`), Output: []byte(`"x"`)}
	switch status {
	case "?":
		r.Status, r.Definite, r.Tries, r.KeyUse = journal.StatusFailed, false, 1, journal.KeyOpen
	case "no":
		r.Status, r.Tries = journal.StatusFailed, 1
	}
	return r
}

// giveBack is a compensation of the call named of, first made at noon.
func giveBack(run, of, status string, seq int64) journal.Record {
	r := did(run, "refund-"+of, status, seq)
	r.Action, r.Compensates, r.Started = "refund", of+"#0", noon
	return r
}

// ended is a run whose last pass ended before noon.
func ended(id string, recs ...journal.Record) journal.View {
	return journal.View{Run: journal.RunID(id), Flow: id, Status: journal.RunFailed, Instance: id, Generation: 1, Attempt: 1, Records: recs, LastPass: noon.Add(-time.Minute)}
}

// calls makes child the child of v's call id.
func calls(v *journal.View, id string, child *journal.View, seq int64) {
	r := did(string(v.Run), id, "done", seq)
	r.Kind, r.Action, r.Child = journal.KindCall, "", string(child.Run)
	v.Records = append(v.Records, r)
	v.Children = append(v.Children, journal.ChildLink{Run: child.Run, Record: r.Key, Identity: r.Request})
	child.Parent = &journal.Parent{Run: v.Run}
}

// traced is a store on which the one body that worked outside any saved call
// ended as end says, wherever it sits in the run.
type traced struct {
	journal.InlineStore
	end journal.BodyEnd
}

func (s traced) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, run)
	v.Past = slices.Clone(v.Past)
	for i, p := range v.Past {
		if p.Trace() != "" {
			v.Past[i].BodyEnd = s.end
		}
	}
	if v.BodyEnd != "" && !slices.ContainsFunc(v.Records, journal.Record.RunsOrWaits) {
		v.BodyEnd = s.end
	}
	return v, err
}

// rerun is a store on which the body of run ran once more after the plan
// read it, and ended as it had.
type rerun struct {
	journal.InlineStore
	run   workflow.RunID
	reads *int
}

func (s rerun) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, run)
	if run == s.run {
		if *s.reads++; *s.reads > 1 {
			v.BodyTries++
		}
	}
	return v, err
}

// doubted is a store whose one call says that an earlier try of it may have
// acted (Record.Unsure), with nothing else left to tell.
type doubted struct {
	journal.InlineStore
	status journal.Status
}

func (s doubted) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, run)
	v.Records = slices.Clone(v.Records)
	for i := range v.Records {
		r := &v.Records[i]
		r.Status, r.Definite, r.Unsure, r.Tries, r.TryErrs = s.status, true, true, 1, nil
	}
	return v, err
}
