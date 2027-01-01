package undo_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A child charges, is refused the parcel, and its error ends with the list of what it left. The
// order gives that back, or tries to, and returns the error of the child. The last word about the
// money has to be that of the order: who reads the list of the child alone pays back once more.
func TestTheLastWordAboutTheMoneyIsTheRunsOwn(t *testing.T) {
	const list = "not given back: "
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", act{name: "charge", keyed: true}, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	refunds := map[string]struct {
		isMade bool
		err    error
		says   string // behind the error of the child
	}{
		"nobody gave it back":      {false, nil, ""},
		"the refund was refused":   {true, workflow.Permanent(errors.New("the bank is closed")), ""},
		"the refund is done":       {true, nil, "; given back since: parcel#0"},
		"the refund got no answer": {true, errors.New("no reply"), "; not given back: parcel#0 (it may have been given back)"},
	}
	wraps := map[string]func(err error) error{
		"as it is":         func(err error) error { return err },
		"wrapped":          func(err error) error { return fmt.Errorf("the order: %w", err) },
		"joined":           func(err error) error { return errors.Join(errors.New("sorry"), err) },
		"its text alone":   func(err error) error { return fmt.Errorf("we gave up (%v)", err) },
		"a part of it":     func(err error) error { _, text, _ := strings.Cut(err.Error(), "; "); return errors.New(text) },
		"marked as a no":   func(err error) error { return workflow.Permanent(err) },
		"without the list": func(err error) error { return errors.New("we gave up") },
	}
	for refund, c := range refunds {
		for wrap, as := range wraps {
			t.Run(refund+", "+wrap, func(t *testing.T) {
				ctx, store := context.Background(), newStore()
				order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					_, err := workflow.Call(ctx, "parcel", parcel, in)
					if sent, _ := workflow.LastCall(ctx); c.isMade {
						_, _ = workflow.Do(workflow.Compensating(ctx, sent), "refund", act{name: "refund", keyed: true, fail: func(string) error { return c.err }}, in)
					}
					return "", as(err)
				})
				// Two runs above it give nothing back, and hand the error on.
				shop := workflow.Define("shop", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "order", order, in) })
				mall := workflow.Define("mall", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "shop", shop, in) })
				_, failed := workflow.RunInline(ctx, mall, "10", workflow.Store(store), workflow.RunIDOf("m"))
				if failed == nil {
					t.Fatal("setting: the mall did not fail")
				}
				msg := failed.Error()
				if wrap == "without the list" {
					if strings.Contains(msg, list) || strings.Contains(msg, "since") {
						t.Errorf("the error tells of a list that it does not quote: %s", msg)
					}
					return
				}
				if wrap == "marked as a no" && c.says == "" {
					if !strings.Contains(msg, "; "+list+"parcel#0") {
						t.Errorf("the order does not say what it left: %s", msg)
					}
					return
				}
				if !strings.Contains(msg, list+"charge#0") {
					t.Fatalf("setting: the error does not quote the list of the child: %s", msg)
				}
				_, last, _ := strings.Cut(msg, list+"charge#0")
				if last = strings.TrimPrefix(last, ")"); last != c.says {
					t.Errorf("behind the list of the child the error says %q, want %q: %s", last, c.says, msg)
				}
				if isWhole := wrap == "marked as a no" && refund == "the refund is done"; workflow.IsPermanent(failed) && !isWhole { // all is back then, and the flow says no
					t.Errorf("the error is a plain no: %s", msg)
				}
			})
		}
	}
}

// The run above the order gives back the whole order. Each level says what it knows at its end.
func TestEachLevelSaysWhatItGaveBack(t *testing.T) {
	ctx, store := context.Background(), newStore()
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", act{name: "charge", keyed: true}, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("sold out"))
	})
	shop := workflow.Define("shop", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "order", order, in) })
	mall := workflow.Define("mall", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "shop", shop, in)
		sent, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, sent), "refund", act{name: "refund", keyed: true}, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", act{name: "mail", keyed: true}, in); err != nil {
			return "", err
		}
		return "", err
	})
	_, failed := workflow.RunInline(ctx, mall, "10", workflow.Store(store), workflow.RunIDOf("m"))
	const want = "sold out; not given back: charge#0; given back since: shop#0; not given back: mail#0"
	if failed == nil || !strings.HasSuffix(failed.Error(), want) {
		t.Errorf("the mall ended with %v, want %q at the end", failed, want)
	}
	v, err := store.View(ctx, journal.RunID("m"))
	if err != nil || v.Err == nil || !strings.HasSuffix(v.Err.Msg, want) {
		t.Errorf("the saved error is %+v, %v, want %q at the end", v.Err, err, want)
	}
}
