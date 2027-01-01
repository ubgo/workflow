package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// keyAges is what the plan of a reset says of old keys: each call it names, and the age.
func keyAges(r *rig, ref workflow.RunRef, req journal.ResetRequest) string {
	r.t.Helper()
	plan, err := r.eng.PlanReset(r.ctx, ref, req)
	if err != nil {
		r.t.Fatal(err)
	}
	var said []string
	for _, n := range plan.Notes {
		if text, _, ok := strings.Cut(n, " hours ago, and with the input it had it goes out again under the same key"); ok {
			said = append(said, strings.Replace(text, " was first sent", "", 1))
		}
	}
	return strings.Join(said, ", ")
}

func sendsKey(name string, err error) keyedFn {
	return keyedFn{name, func(context.Context, in) (out, error) { return out{}, err }}
}

// A bank forgets a key after a day. A reset sends the key again after that, and the bank takes it
// for a new request. So the plan names each payment whose key is that old, and no other call. The
// age counts from the first attempt that sent the key.
func TestAPlanNamesKeysFromDaysAgo(t *testing.T) {
	r := newFakeRig(t)
	order := workflow.Define("old-keys", func(ctx workflow.Ctx, v in) (out, error) {
		_ = ro(ctx, "look", func() error { return nil })
		_, _ = workflow.Do(ctx, "paid", sendsKey("paid", nil), v)
		_, _ = workflow.Do(ctx, "lost", sendsKey("lost", errors.New("no reply")), v)
		_, _ = workflow.Do(ctx, "refused", sendsKey("refused", workflow.Permanent(errors.New("no"))), v)
		return out{}, ro(ctx, "courier", func() error { return errC })
	})
	r.worker(r.eng, defs(order))
	h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	wants := func(req journal.ResetRequest, want string) {
		t.Helper()
		if got := keyAges(r, h.Ref(), req); got != want {
			t.Errorf("reset %+v warns of %q, want %q", req, got, want)
		}
	}
	all := journal.ResetRequest{From: journal.FromStart}
	r.advance(23 * time.Hour)
	wants(all, "")
	r.advance(26 * time.Hour)
	wants(all, "paid#0 49, lost#0 49")
	wants(journal.ResetRequest{From: "lost#0"}, "lost#0 49")
	wants(journal.ResetRequest{From: journal.FromStart, NextKey: []string{"lost#0"}}, "paid#0 49") // it gets a new key in any case
	wants(journal.ResetRequest{From: "refused#0"}, "")
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "lost#0"}); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.advance(time.Hour)
	wants(all, "paid#0 50, lost#0 50")
}

// The reply to a charge is lost, and then the bank is down for 30 hours of tries. An hour after the
// last one the key is 31 hours old.
func TestAPlanCountsTheAgeOfAKeyFromItsFirstTry(t *testing.T) {
	r := newFakeRig(t)
	policy := workflow.RetryPolicy{Attempts: 11, Initial: 3 * time.Hour, Max: 3 * time.Hour}
	order := workflow.Define("long-tried", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Do(ctx, "charge", sendsKey("charge", errors.New("no reply")), v, workflow.Retry(policy))
	})
	r.worker(r.eng, defs(order))
	h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	for range 10 {
		r.advance(3 * time.Hour)
	}
	if got := r.status(h.Ref()); got != workflow.StatusFailed {
		t.Fatalf("after 30 hours of tries the run is %s", got)
	}
	r.advance(time.Hour)
	if got := keyAges(r, h.Ref(), journal.ResetRequest{From: "charge#0"}); got != "charge#0 31" {
		t.Errorf("the plan says %q, want charge#0 31", got)
	}
}
