package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A run key follows the rules of the option Key also when an interceptor sets it, or a
// program that calls Start of the engine itself. One that breaks them starts nothing.
func TestARunKeyIsCheckedWhoeverSetsIt(t *testing.T) {
	var key string
	sets := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		q.Key = key
		return next(ctx, q)
	}
	r := newRig(t)
	plain, set := r.eng, r.engine(engine.InterceptStart(sets))
	for name, c := range map[string]struct {
		key  string
		good bool
	}{
		"a path":                 {"order/42", true},
		"the longest":            {strings.Repeat("k", 255), true},
		"too long":               {strings.Repeat("k", 256), false},
		"a zero byte":            {"a\x00b", false},
		"not UTF-8":              {"a\xffb", false},
		"a space":                {"a b", false},
		"the key of a tick":      {"~schedule/beat/2026-01-01T00:00:00Z", false},
		"the key of a child":     {"i_1/pay~h0123456789abcdef#0", false},
		"the form of a run's id": {string(journal.NewRunID()), false},
	} {
		key = c.key
		for who, start := range map[string]func(flow string) error{
			"an interceptor": func(flow string) error {
				_, err := set.Start(r.ctx, workflow.StartRequest{Flow: flow, Version: 1, Input: []byte(`{}`)})
				return err
			},
			"the program": func(flow string) error {
				_, err := plain.Start(r.ctx, workflow.StartRequest{Flow: flow, Version: 1, Input: []byte(`{}`), Key: c.key})
				return err
			},
		} {
			flow := "sk-" + strings.ReplaceAll(who+"-"+name, " ", "-")
			err, runs := start(flow), 0
			for _, row := range r.runsOf(flow) {
				if runs++; row.Key != c.key {
					t.Errorf("%s, set by %s: the run has the key %q", name, who, row.Key)
				}
			}
			if c.good && (err != nil || runs != 1) || !c.good && (!errors.Is(err, workflow.ErrMisuse) || runs != 0) {
				t.Errorf("%s, set by %s: %v, and %d runs", name, who, err, runs)
			}
		}
	}
}

// The name and the delivery id of a signal follow the rules of a send also when an
// interceptor sets them, or a program that calls Deliver of the engine itself. One that
// breaks them starts nothing, and the run keeps nothing of it.
func TestASignalIsCheckedWhoeverSetsIt(t *testing.T) {
	var sig workflow.Delivery
	sets := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		q.Signal = &sig
		return next(ctx, q)
	}
	r := newRig(t)
	plain, set := r.eng, r.engine(engine.InterceptStart(sets))
	waits, err := plain.Start(r.ctx, workflow.StartRequest{Flow: "ss-waits", Version: 1, Input: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		signal, id string
		good       bool
	}{
		"no id":                      {"paid", "", true},
		"the id of an event":         {"paid", "evt/1", true},
		"the id of a send in a call": {"paid", "i_1/pay~a1/send/paid/0123456789abcdef#0", true},
		"no name":                    {"", "", false},
		"a zero byte in the name":    {"pa\x00id", "", false},
		"a space in the name":        {"pa id", "", false},
		"a long name":                {strings.Repeat("n", 129), "", false},
		"a zero byte in the id":      {"paid", "evt\x001", false},
		"not UTF-8 in the id":        {"paid", "evt\xff1", false},
		"a space in the id":          {"paid", "evt 1", false},
		"a long id":                  {"paid", strings.Repeat("d", 256), false},
		"a zero byte in such an id":  {"paid", "i_1/pay#0\x00", false},
	} {
		sig = workflow.Delivery{Signal: c.signal, ID: c.id, Payload: []byte(`1`)}
		flow := "ss-" + strings.ReplaceAll(name, " ", "-")
		_, err := set.Start(r.ctx, workflow.StartRequest{Flow: flow, Version: 1, Input: []byte(`{}`)})
		if runs := len(r.runsOf(flow)); c.good && (err != nil || runs != 1) || !c.good && (!errors.Is(err, workflow.ErrMisuse) || runs != 0) {
			t.Errorf("%s, set by an interceptor: %v, and %d runs", name, err, runs)
		}
		_, before := r.signals(waits)
		err = plain.Deliver(r.ctx, waits, sig)
		_, after := r.signals(waits)
		if came := len(after) - len(before); c.good && (err != nil || came != 1) || !c.good && (!errors.Is(err, workflow.ErrMisuse) || came != 0) {
			t.Errorf("%s, sent by the program: %v, and the run got %d", name, err, came)
		}
	}
}

// The flow's name follows the rules of Define also in a request that no Flow made.
func TestAFlowNameIsCheckedInAStart(t *testing.T) {
	r := newRig(t)
	for name, flow := range map[string]string{"no name": "", "a zero byte": "or\x00der", "a space": "an order", "a key's sign": "order#1", "too long": strings.Repeat("f", 129)} {
		if _, err := r.eng.Start(r.ctx, workflow.StartRequest{Flow: flow, Version: 1, Input: []byte(`{}`)}); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if p, err := r.eng.Query(r.ctx, backend.RunQuery{}); err != nil || len(p.Runs) != 0 {
		t.Errorf("%d runs were made, %v", len(p.Runs), err)
	}
	if _, err := r.eng.Start(r.ctx, workflow.StartRequest{Flow: strings.Repeat("f", 128), Version: 1, Input: []byte(`{}`)}); err != nil {
		t.Errorf("the longest name: %v", err)
	}
}
