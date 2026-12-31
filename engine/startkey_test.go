package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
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
		"an app's key":           {"order/42", true},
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
				_, err := set.Start(r.ctx, workflow.StartRequest{Flow: flow, Input: []byte(`{}`)})
				return err
			},
			"the program": func(flow string) error {
				_, err := plain.Start(r.ctx, workflow.StartRequest{Flow: flow, Input: []byte(`{}`), Key: c.key})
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
