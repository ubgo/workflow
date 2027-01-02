package undo_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// An undo run is never reused for other options or a target that moved on.
func TestUndoRunsAgainForOtherOptionsOrNewEffects(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", book: b}
	ship := act{name: "ship", fail: func(string) error { return workflow.Permanent(errors.New("no carrier")) }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	if res, err := undo.Run(ctx, store, "order-1", nil, undo.Skip("charge#0")); err != nil || len(res.Undone) != 0 {
		t.Fatalf("skip all: %v %v", res, err)
	}
	if res, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(res.Undone) != 1 || len(b.list()) != 1 {
		t.Fatalf("after a skip, with the action: %v %v, book %v", res, err, b.list())
	}
	// A reset runs charge again: a new effect, so a new undo run undoes it.
	operatorReset(t, store, "order-1", journal.ResetRequest{From: journal.FromStart, NextKey: []string{"charge#0"}})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail again")
	}
	if res, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(res.Undone) != 2 || len(b.list()) != 2 { // the first charge is not undone again
		t.Fatalf("after a reset: %v %v, book %v", res, err, b.list())
	}
}

// An undo run that failed resumes when Run is called again: what it undid
// stays undone, even after a signal reached the stopped target, and the
// error carries what was undone.
func TestUndoResumesAFailedUndoRun(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	down := true
	charge := act{name: "charge", book: b, undoFail: func() error {
		if down {
			return workflow.Permanent(errors.New("provider down"))
		}
		return nil
	}}
	mail := act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("carrier gone"))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail))
	if err == nil || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("first undo: %v %v", res, err)
	}
	if _, err := store.Deliver(ctx, "order-1", journal.Record{ID: "late", Output: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	down = false
	res, err = undo.Run(ctx, store, "order-1", actions(t, charge, mail))
	if err != nil || !slices.Equal(res.Undone, []string{"mail#0", "charge#0"}) {
		t.Fatalf("resumed undo: %v %v", res, err)
	}
	if got := b.list(); len(got) != 2 {
		t.Fatalf("book %v: want mail and charge undone once each", got)
	}
}

// Calling Run again with other options after an undo failed undoes only what
// is not undone yet, and the failed undo runs again under its own key.
func TestUndoNeverUndoesTwiceAcrossCalls(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	var keys []string
	down := true
	charge := act{name: "charge", book: b, keys: &keys, undoFail: func() error {
		if down {
			return errors.New("timed out")
		}
		return nil
	}}
	mail := act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("carrier gone"))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	res, err := undo.Run(short, store, "order-1", actions(t, charge, mail))
	cancel()
	if err == nil || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("first undo: %v %v", res, err)
	}
	// Other options: the mail is not undone again.
	if res, err := undo.Run(ctx, store, "order-1", actions(t, mail), undo.Skip("charge#0")); err != nil || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("with charge skipped: %v %v", res, err)
	}
	down = false
	if res, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail)); err != nil || !slices.Equal(res.Undone, []string{"mail#0", "charge#0"}) {
		t.Fatalf("resumed: %v %v", res, err)
	}
	if got := b.list(); len(got) != 2 {
		t.Fatalf("book %v: want mail and charge undone once each", got)
	}
	if len(keys) < 2 || slices.ContainsFunc(keys, func(k string) bool { return k != keys[0] }) {
		t.Fatalf("charge undo keys %v: want one key for every try", keys)
	}
}

// The id of an undo run is made from the effect alone, with the instance of its run, and
// says that the effect was undone: with other ids, what an earlier release undid would be
// undone a second time.
func TestUndoRunsKeepTheirIDs(t *testing.T) {
	long := strings.Repeat("o", 240)
	mail := did("order", "mail", "done", 2)
	mail.Action, mail.Keyed = "mail", false
	store := views{runs: map[journal.RunID]journal.View{
		"order":             ended("order", did("order", "charge", "done", 1), mail),
		journal.RunID(long): ended(long, did(long, "charge", "done", 1)),
	}}
	b := &book{}
	as := actions(t, act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b})
	for run, want := range map[workflow.RunID][]workflow.RunID{
		"order":              {"order/undo-8ba801e4f57912c6", "order/undo-a69003ed07ac5a83"},
		workflow.RunID(long): {"undo-5bd6a40cfcd0cd5b41a903b86e6685f7"},
	} {
		p, err := undo.Plan(context.Background(), store, run, as)
		if err != nil {
			t.Fatal(err)
		}
		var got []workflow.RunID
		for _, e := range p.Effects {
			got = append(got, e.Undo.ID)
		}
		if !slices.Equal(got, want) {
			t.Errorf("the undo runs of %.10s are %q, want %q", run, got, want)
		}
	}
}

// What an undo run saves is read again by the next Run, maybe of a later
// release.
func TestWhatAnUndoRunSaves(t *testing.T) {
	ctx := context.Background()
	charge := act{name: "charge", keyed: true, book: &book{}}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if err != nil || len(res.Runs) != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	v, err := store.View(ctx, res.Runs[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Flow != "workflow.undo" || len(v.Records) != 1 || v.Records[0].Key != "undo#0" || v.Records[0].Action != "undo:charge" || !strings.HasSuffix(v.Writer, "(undo.stepInput)") {
		t.Fatalf("the undo run is of %s, by %q, with the calls %+v", v.Flow, v.Writer, v.Records)
	}
	var in map[string]string
	if err := json.Unmarshal(v.Input, &in); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"action": "charge", "run": "order-1", "effect": strings.TrimPrefix(string(res.Runs[0].ID), "order-1/")}
	if !maps.Equal(in, want) {
		t.Fatalf("its input is %v, want %v", in, want)
	}
}
