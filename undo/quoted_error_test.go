package undo_test

import (
	"context"
	"errors"
	"fmt"
	"regexp"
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
	advice := regexp.MustCompile(` \(this error wraps no failed call, [^)]*\)`) // where a reset starts, which the library adds
	refunds := map[string]struct {
		isMade bool
		err    error
		says   string // behind the error of the child
	}{
		"nobody gave it back":      {false, nil, ""},
		"the refund was refused":   {true, workflow.Permanent(errors.New("the bank is closed")), ""},
		"the refund is done":       {true, nil, "; given back since: parcel#0"},
		"the refund got no answer": {true, errors.New("no reply"), "; not given back: parcel#0 (nobody knows whether it was done) (it may have been given back)"},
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
				if !strings.Contains(msg, list+"charge#0") {
					t.Fatalf("setting: the error does not quote the list of the child: %s", msg)
				}
				_, last, _ := strings.Cut(msg, list+"charge#0")
				if last = advice.ReplaceAllString(strings.TrimPrefix(last, ")"), ""); last != c.says {
					t.Errorf("behind the list of the child the error says %q, want %q: %s", last, c.says, msg)
				}
				if workflow.IsPermanent(failed) {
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

// A refund gives back what a child left, but for one thing: the child's own refund of that got no
// answer. The child's list names both, so the order has to say that the other one is back.
func TestARefundOfAllButOneThingIsSaid(t *testing.T) {
	ctx, store := context.Background(), newStore()
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "hold", act{name: "hold", keyed: true}, in); err != nil {
			return "", err
		}
		hold, _ := workflow.LastCall(ctx)
		noReply := func(string) error { return errors.New("no reply") }
		_, _ = workflow.Do(workflow.Compensating(ctx, hold), "release", act{name: "release", keyed: true, fail: noReply}, in)
		if _, err := workflow.Do(ctx, "charge", act{name: "charge", keyed: true}, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "parcel", parcel, in)
		sent, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, sent), "refund", act{name: "refund", keyed: true}, in); err != nil {
			return "", err
		}
		return "", err
	})
	_, failed := workflow.RunInline(ctx, order, "10", workflow.Store(store), workflow.RunIDOf("o"))
	if failed == nil || !strings.Contains(failed.Error(), "charge#0") {
		t.Fatalf("setting: the error quotes no list with the charge: %v", failed)
	}
	const want = "; given back since: parcel#0 (but not all of it); not given back: parcel#0/hold#0 (it may have been given back)"
	if !strings.HasSuffix(failed.Error(), want) {
		t.Errorf("the order ended with %v, want %q at the end", failed, want)
	}
}

// The call of a Spawn has no error of its own. What its items left the flow reads in their ends, and
// the run that gives the Spawn back says so all the same.
func TestARefundOfAListIsSaidBehindTheErrorOfAnItem(t *testing.T) {
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", act{name: "charge", keyed: true}, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier goes there"))
	})
	type group = workflow.Group[string]
	for name, c := range map[string]struct {
		opts []workflow.SpawnOption
		read func(ctx workflow.Ctx, g group) (string, error) // the error of an item
	}{
		"when all have ended": {nil, func(ctx workflow.Ctx, g group) (string, error) {
			all, err := workflow.Wait(ctx, "all", g.Done())
			if err != nil {
				return "", err
			}
			return all.Children[1].Err, nil
		}},
		"as each one ends": {[]workflow.SpawnOption{workflow.ReportEach()}, func(ctx workflow.Ctx, g group) (string, error) {
			var said string
			for range g.Size() {
				one, err := workflow.Wait(ctx, "one", g.Ended())
				if err != nil {
					return "", err
				}
				said = one.Err
			}
			return said, nil
		}},
	} {
		for _, isRefunded := range []bool{false, true} {
			ctx, store := context.Background(), newStore()
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				g, err := workflow.Spawn(ctx, "parcels", parcel, []string{in, in + "0"}, c.opts...)
				if err != nil {
					return "", err
				}
				sent, _ := workflow.LastCall(ctx)
				said, err := c.read(ctx, g)
				if err != nil {
					return "", err
				}
				if isRefunded {
					if _, err := workflow.Do(workflow.Compensating(ctx, sent), "refund", act{name: "refund", keyed: true}, in); err != nil {
						return "", err
					}
				}
				return "", fmt.Errorf("a parcel failed: %s", said)
			})
			_, failed := workflow.RunInline(ctx, order, "10", workflow.Store(store), workflow.RunIDOf("o"))
			if failed == nil || !strings.Contains(failed.Error(), "not given back: charge#0") {
				t.Fatalf("setting: %s: the error quotes no list: %v", name, failed)
			}
			if isSaid := strings.HasSuffix(failed.Error(), "; given back since: parcels#0"); isSaid != isRefunded {
				t.Errorf("%s, refunded %v: the order ended with %v", name, isRefunded, failed)
			}
		}
	}
}
