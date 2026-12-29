package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
)

// doubtful makes three calls that end on a no, each letting the body go on:
// one whose first try lost its answer (no key: that try may have acted), one
// that says no at once, and one that only ever lost its answer.
func doubtful() workflow.Flow[order, receipt] {
	lost, no := errors.New("reply lost"), workflow.Permanent(errors.New("already refunded"))
	two := workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond})
	answers := map[string][]error{"unsure": {lost, no}, "plain": {no}, "lost": {lost, lost}}
	return workflow.Define("doubtful", func(ctx workflow.Ctx, _ order) (receipt, error) {
		for _, id := range []string{"unsure", "plain", "lost"} {
			_, _ = workflow.Run(ctx, id, func(context.Context) (string, error) {
				err := answers[id][0]
				answers[id] = answers[id][1:] // each try is made once: the call is saved
				return "", err
			}, two)
		}
		return receipt{}, nil
	})
}

// A no that does not speak for an earlier try is shown as one that may have
// happened, and never as a plain no.
func TestAnUnsureNoIsShown(t *testing.T) {
	wd := newWorld(t)
	fl := doubtful()
	eng := wd.serve(fl)
	h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		wd.idle()
		wd.clock.Advance(time.Second)
	}
	d, err := admin.New(eng).Run(wd.ctx, h.Ref().ID)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][2]bool{"unsure#0": {true, true}, "plain#0": {false, false}, "lost#0": {true, true}}
	for _, c := range d.Calls {
		w, ok := want[c.Key]
		if !ok || c.Status != "failed" || c.Unknown != w[0] || c.Unsure != w[1] {
			t.Errorf("%s is %s, unknown %v, unsure %v; want %v", c.Key, c.Status, c.Unknown, c.Unsure, w)
		}
		delete(want, c.Key)
		b, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil || (m["unknown"] == true) != w[0] {
			t.Errorf("%s on the API: %s (%v)", c.Key, b, err)
		}
	}
	if len(want) != 0 {
		t.Errorf("not shown: %v", want)
	}
}
