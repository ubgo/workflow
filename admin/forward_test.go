package admin_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/journal"
)

// giver gives back a charge: keyed or not, and it ends as err says.
type giver struct {
	name  string
	keyed bool
	err   error
}

func (g giver) Name() string                                    { return g.name }
func (g giver) Keyed() bool                                     { return g.keyed }
func (g giver) Run(_ context.Context, _ order) (receipt, error) { return receipt{}, g.err }

// A failed run that gave something back is never told to reset from the call
// that failed, which is refused: it goes only forward.
func TestAdviceAfterACompensation(t *testing.T) {
	lost, no := errors.New("reply lost"), workflow.Permanent(errors.New("no"))
	for name, c := range map[string]struct {
		gave   []giver
		op     admin.Operation
		title  string
		detail string
	}{
		"given back":                {[]giver{{"refund", true, nil}}, "", "start a new run", "refund#0 gave back card#0"},
		"nobody knows":              {[]giver{{"refund", true, lost}}, admin.OpReset, "Reset it from refund#0", "under the same key"},
		"nobody knows, and no key":  {[]giver{{"refund", false, lost}}, "", "Check whether refund#0 happened", "sends no key"},
		"another was done after it": {[]giver{{"part", true, lost}, {"rest", true, nil}}, "", "Check whether part#0 happened", "not reset from it"},
		"the last nobody knows":     {[]giver{{"part", true, nil}, {"rest", true, lost}}, admin.OpReset, "Reset it from rest#0", "under the same key"},
		"it said no":                {[]giver{{"refund", true, no}}, admin.OpReset, "Reset it from the call that failed", "Preview the reset"},
	} {
		t.Run(name, func(t *testing.T) {
			wd := newWorld(t)
			once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
			fl := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) {
				if _, err := workflow.Do(ctx, "card", payCard{}, o); err != nil {
					return receipt{}, err
				}
				paid, _ := workflow.LastCall(ctx)
				for _, g := range c.gave {
					_, _ = workflow.Do(workflow.Compensating(ctx, paid), g.name, g, o, once)
				}
				return receipt{}, workflow.Permanent(errors.New("no courier"))
			})
			eng := wd.serve(fl)
			h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			wd.idle()
			d, err := admin.New(eng).Run(wd.ctx, h.Ref().ID)
			if err != nil || d.Status != workflow.StatusFailed || len(d.Advice.Steps) != 3 {
				t.Fatalf("%s %+v %v", d.Status, d.Advice, err)
			}
			if s := d.Advice.Steps[1]; s.Op != c.op || !strings.Contains(s.Title, c.title) || !strings.Contains(s.Detail, c.detail) {
				t.Fatalf("got %+v, want %q %q", s, c.title, c.detail)
			}
			// What it says of a reset is what a reset does.
			var fe *journal.ForwardError
			err = eng.Reset(wd.ctx, h.Ref(), journal.ResetRequest{From: "card#0"})
			if errors.As(err, &fe) == (name == "it said no") {
				t.Fatalf("a reset from the charge: %v", err)
			}
			if from, ok := strings.CutPrefix(c.title, "Reset it from "); ok && strings.HasSuffix(from, "#0") {
				if err := eng.Reset(wd.ctx, h.Ref(), journal.ResetRequest{From: from}); err != nil {
					t.Fatalf("the reset it advises: %v", err)
				}
			}
		})
	}
}

// A refund worked in the first attempt, sent by code that had forgotten its link. After a reset
// the code has the link, and the bank refuses it, since the money is back. Nobody knows then
// whether the charge was given back, so the advice is the reset from the refund, and never one
// from the charge, whichever call the run failed by.
func TestAdviceAfterARefundThatWorkedWithoutItsLink(t *testing.T) {
	for name, by := range map[string]string{"the run failed by the charge": "card#0", "by the refund": "refund#0", "by a call after it": "mail#0", "by its own code": ""} {
		t.Run(name, func(t *testing.T) {
			wd, attempt := newWorld(t), 1
			once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
			lost := errors.New("reply lost")
			fl := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) {
				_, charged := workflow.Do(ctx, "card", giver{"card", true, lost}, o, once)
				back, to := giver{"refund", true, nil}, ctx
				if attempt > 1 {
					paid, _ := workflow.LastCall(ctx)
					back.err, to = workflow.Permanent(errors.New("it is back already")), workflow.Compensating(ctx, paid)
				}
				_, refused := workflow.Do(to, "refund", back, o, once)
				_, mailed := workflow.Do(ctx, "mail", giver{"mail", true, workflow.Permanent(errors.New("no such address"))}, o, once)
				if attempt == 1 {
					return receipt{}, workflow.Permanent(errors.New("no courier"))
				}
				return receipt{}, workflow.Permanent(cmp.Or(map[string]error{"card#0": charged, "refund#0": refused, "mail#0": mailed}[by], errors.New("no courier")))
			})
			eng := wd.serve(fl)
			h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			wd.idle()
			attempt = 2
			if err := eng.Reset(wd.ctx, h.Ref(), journal.ResetRequest{From: "refund#0"}); err != nil {
				t.Fatal(err)
			}
			wd.idle()
			d, err := admin.New(eng).Run(wd.ctx, h.Ref().ID)
			if err != nil || d.Status != workflow.StatusFailed || d.Attempt != 2 {
				t.Fatalf("setting: %s, attempt %d, %v", d.Status, d.Attempt, err)
			}
			at := slices.IndexFunc(d.Advice.Steps, func(s admin.Step) bool { return s.Op == admin.OpReset })
			if at < 0 || !strings.Contains(d.Advice.Steps[at].Title, "eset it from refund#0") ||
				!strings.Contains(d.Advice.Steps[at].Detail, "Nobody knows whether refund#0 gave back card#0") {
				t.Fatalf("got %+v, want a reset from refund#0 that says what nobody knows", d.Advice.Steps)
			}
			if err := eng.Reset(wd.ctx, h.Ref(), journal.ResetRequest{From: "card#0"}); !errors.As(err, new(*journal.ForwardError)) {
				t.Errorf("a reset from the charge: %v, want a refusal", err)
			}
			if err := eng.Reset(wd.ctx, h.Ref(), journal.ResetRequest{From: "refund#0"}); err != nil {
				t.Errorf("the reset it advises: %v", err)
			}
		})
	}
}

// A run that failed because a saved call did is told to reset from that call
// first: a resume gives its code the same error again. A refund
// made after that call leaves no reset; one made before it does.
func TestAdviceAfterAFailedCall(t *testing.T) {
	mail := giver{"mail", true, workflow.Permanent(errors.New("no address"))}
	for name, c := range map[string]struct {
		refund string // "", "before" or "after" the call that fails
		lost   error  // how the refund ends
		op     admin.Operation
		title  string
	}{
		"nothing given back":                   {"", nil, admin.OpReset, "Fix the cause, then reset it from mail#0, the call that failed"},
		"a refund before it":                   {"before", nil, admin.OpReset, "Fix the cause, then reset it from mail#0, the call that failed"},
		"a refund after it":                    {"after", nil, "", "Start a new run"},
		"nobody knows of the refund before it": {"before", errors.New("reply lost"), admin.OpReset, "Fix the cause, then reset it from refund#0"},
	} {
		t.Run(name, func(t *testing.T) {
			wd := newWorld(t)
			sent := 0
			fl := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) {
				if _, err := workflow.Do(ctx, "card", payCard{}, o); err != nil {
					return receipt{}, err
				}
				paid, _ := workflow.LastCall(ctx)
				refund := func(when string) {
					if c.refund == when {
						_, _ = workflow.Do(workflow.Compensating(ctx, paid), "refund", giver{"refund", true, c.lost}, o, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
					}
				}
				refund("before")
				_, err := workflow.Do(ctx, "mail", counted{mail, &sent}, o)
				refund("after")
				if err != nil {
					err = fmt.Errorf("the order: %w", err)
				}
				return receipt{}, err
			})
			eng := wd.serve(fl)
			h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			wd.idle()
			a := admin.New(eng)
			d, err := a.Run(wd.ctx, h.Ref().ID)
			if err != nil || d.Status != workflow.StatusFailed || len(d.Advice.Steps) != 3 || !strings.HasPrefix(d.Advice.Summary, "The call mail#0 failed for good") {
				t.Fatalf("%s %+v %v", d.Status, d.Advice, err)
			}
			if s := d.Advice.Steps[0]; s.Op != c.op || s.Title != c.title {
				t.Fatalf("first step %+v", s)
			}
			if s := d.Advice.Steps[1]; s.Op != admin.OpResume || !strings.Contains(s.Detail, "mail#0 returns the error it saved") {
				t.Fatalf("second step %+v", s)
			}
			// What it says is what happens: a resume sends nothing and fails
			// again, and the reset sends it again or is refused.
			if err := a.Resume(wd.ctx, d.ID); err != nil {
				t.Fatal(err)
			}
			wd.idle()
			if d, err = a.Run(wd.ctx, d.ID); err != nil || d.Status != workflow.StatusFailed || sent != 1 {
				t.Fatalf("after a resume: %s, sent %d, %v", d.Status, sent, err)
			}
			var fe *journal.ForwardError
			err = a.Reset(wd.ctx, d.ID, journal.ResetRequest{From: "mail#0"})
			if errors.As(err, &fe) != (c.op == "") || (err == nil) != (c.op != "") {
				t.Fatalf("a reset from the failed call: %v", err)
			}
			wd.idle()
			if want := map[bool]int{true: 2, false: 1}[c.op != ""]; sent != want {
				t.Fatalf("sent %d, want %d", sent, want)
			}
		})
	}
}

// counted counts what a giver sends.
type counted struct {
	giver
	n *int
}

func (c counted) Run(ctx context.Context, o order) (receipt, error) {
	*c.n++
	return c.giver.Run(ctx, o)
}

// A failed child is told that a refund above it holds it where it is, and the
// refund does; a run nothing is above is told nothing of the kind.
func TestAdviceForAChildUnderARefund(t *testing.T) {
	const says = "a resume or a reset of it is refused when a run above it gave something back"
	wd := newWorld(t)
	ship := workflow.Define("ship", func(workflow.Ctx, order) (receipt, error) {
		return receipt{}, workflow.Permanent(errors.New("no label"))
	})
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, o order) (receipt, error) {
		_, err := workflow.Do(ctx, "label", giver{"label", true, workflow.Permanent(errors.New("no label"))}, o)
		return receipt{}, err
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) {
		if _, err := workflow.Do(ctx, "card", payCard{}, o); err != nil {
			return receipt{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		for _, kid := range []workflow.Flow[order, receipt]{ship, parcel} {
			if _, err := workflow.Spawn(ctx, kid.Name(), kid, []order{o}); err != nil {
				return receipt{}, err
			}
		}
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", giver{"refund", true, nil}, o); err != nil {
			return receipt{}, err
		}
		return receipt{}, workflow.Permanent(errors.New("no courier"))
	})
	eng := wd.serve(ship, parcel, fl)
	h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	a := admin.New(eng)
	top, err := a.Run(wd.ctx, h.Ref().ID)
	if err != nil || len(top.Children) != 2 || top.Advice == nil || strings.Contains(top.Advice.Summary, says) {
		t.Fatalf("%+v %v", top, err)
	}
	for _, c := range top.Children { // one is a plain job, one saved a call
		d, err := a.Run(wd.ctx, c.Run)
		if err != nil || d.Status != workflow.StatusFailed || !strings.Contains(d.Advice.Summary, says) {
			t.Fatalf("%s %+v %v", d.Status, d.Advice, err)
		}
		var fe *journal.ForwardError
		if err := a.Resume(wd.ctx, c.Run); !d.Job && !errors.As(err, &fe) {
			t.Fatalf("a resume under the refund: %v", err)
		}
		if err := a.Reset(wd.ctx, c.Run, journal.ResetRequest{From: map[bool]string{true: "~body", false: "label#0"}[d.Job]}); !errors.As(err, &fe) {
			t.Fatalf("a reset under the refund: %v", err)
		}
	}
}

// A reset over a refund is refused with the whole list, over the API too; a
// caller who may not see the child gets no name, reason or way that tells of
// its calls, only that there is more. The preview of an allowed reset has the
// list too.
func TestARefusalListsWhatWasDone(t *testing.T) {
	wd := newWorld(t)
	pay := workflow.Define("pay", func(ctx workflow.Ctx, o order) (receipt, error) { return workflow.Do(ctx, "secretcard", payCard{}, o) })
	fl := workflow.Define("order", func(ctx workflow.Ctx, o order) (receipt, error) {
		if _, err := workflow.Do(ctx, "seat", payCard{}, o); err != nil {
			return receipt{}, err
		}
		seat, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, seat), "release", giver{"release", true, nil}, o); err != nil {
			return receipt{}, err
		}
		if _, err := workflow.Call(ctx, "pay", pay, o); err != nil {
			return receipt{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", giver{"refund", true, nil}, o); err != nil {
			return receipt{}, err
		}
		_, err := workflow.Do(ctx, "tell", giver{"tell", true, workflow.Permanent(errors.New("no mail"))}, o)
		return receipt{}, err
	})
	eng := wd.serve(pay, fl)
	h, err := fl.Start(wd.ctx, eng, order{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	a := admin.New(eng)
	path := "/runs/" + string(h.Ref().ID) + "/reset"
	mayShow := true
	hd := newHandler(t, a, admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{Name: "ops"}, nil },
		Authorize: func(_ context.Context, r admin.Request[user]) error {
			if r.Action == admin.ActionShowRun && r.Resource.Flow == "pay" && !mayShow {
				return errors.New("no")
			}
			return nil
		},
	})
	type answer struct {
		Error struct {
			Message string
			Forward *admin.Forward
		}
	}
	for _, c := range []struct{ method, path, body string }{{"POST", path, `{"from":"pay#0"}`}, {"GET", path + "-plan?from=~start", ""}} {
		mayShow = true
		var got answer
		rec := do(t, hd, c.method, c.path, c.body)
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != http.StatusBadRequest || got.Error.Forward == nil {
			t.Fatalf("%s: %d %s", c.method, rec.Code, rec.Body)
		}
		f := got.Error.Forward
		if !strings.Contains(strings.Join(f.Why, "; "), "refund#0 gave back pay#0") || len(f.Ways) == 0 || f.Hidden != 0 ||
			!slices.ContainsFunc(f.Effects, func(e admin.Effect) bool {
				return e.Name == "pay#0/secretcard#0" && e.State == journal.EffectGivenBack && e.By == "refund#0"
			}) {
			t.Fatalf("%s: %+v", c.method, f)
		}
		mayShow, got = false, answer{}
		rec = do(t, hd, c.method, c.path, c.body)
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.Error.Forward == nil || got.Error.Forward.Hidden != 1 || strings.Contains(rec.Body.String(), "secretcard") || !strings.Contains(got.Error.Message, "may not see") {
			t.Fatalf("%s, with a hidden child: %s", c.method, rec.Body)
		}
		if f := got.Error.Forward; f.Why != nil || f.Ways != nil || len(f.Effects) != 1 || f.Effects[0].Name != "seat#0" || f.Effects[0].By != "" {
			t.Fatalf("%s, with a hidden child: %+v", c.method, f)
		}
	}
	for _, may := range []bool{true, false} { // after the last compensation: allowed
		mayShow = may
		rec := do(t, hd, "GET", path+"-plan?from=tell%230", "")
		var p admin.ResetPlan
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		if n := strings.Count(rec.Body.String(), "secretcard"); may != (n > 0) || may == (p.EffectsHidden > 0) {
			t.Fatalf("may see the child %v: %s", may, rec.Body)
		}
	}
}
