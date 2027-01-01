package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// refunding is an order with a refund that the process dies in at its first try.
type refunding struct {
	now    says // what the refund promises in the release that runs now
	linked bool // it is made on the ctx of Compensating
	pays   int  // how often the payment ran
	tries  int
	stop   context.CancelFunc
}

func (o *refunding) flow() workflow.Flow[string, string] {
	act := promising{&o.now, func(ctx context.Context) (string, error) {
		_ = callKey(ctx)
		if o.tries++; o.tries == 1 {
			o.stop()
			return "", ctx.Err()
		}
		return "refunded", nil
	}}
	return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Run(ctx, "pay", func(context.Context) (string, error) { o.pays++; return "paid", nil }); err != nil {
			return "", err
		}
		back := ctx
		if paid, _ := workflow.LastCall(ctx); o.linked {
			back = workflow.Compensating(ctx, paid)
		}
		return workflow.Do(back, "refund", act, in)
	})
}

// refundIn is the record of the refund.
func refundIn(t *testing.T, st journal.InlineStore) journal.Record {
	t.Helper()
	v, err := st.View(bg, "r")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range v.Records {
		if r.Key == "refund#0" {
			return r
		}
	}
	t.Fatalf("setting: no refund#0 in %+v", v.Records)
	return journal.Record{}
}

// A refund that was a stub, which changes nothing, is at work when the process dies. The next
// release makes it real and puts it on Compensating. Sent with the old link, it would leave
// the payment as one that nobody gave back, so the run stops as changed and sends nothing.
func TestALookThatIsARefundNowNeedsItsLink(t *testing.T) {
	for name, c := range map[string]struct {
		was, is says
		linked  bool // from the first release on
		changed bool
	}{
		"it only read":                 {was: says{reads: true, keyed: true}, is: says{keyed: true}, changed: true},
		"it had no effect":             {was: says{noEffect: true, keyed: true}, is: says{keyed: true}, changed: true},
		"it was real":                  {was: says{keyed: true}, is: says{keyed: true}, changed: true},
		"it only looks now":            {was: says{keyed: true}, is: says{reads: true}, changed: true},
		"a refund that only reads now": {was: says{keyed: true}, is: says{reads: true}, linked: true, changed: true},
		"a refund without effect now":  {was: says{keyed: true}, is: says{noEffect: true}, linked: true, changed: true},
		"it still only reads":          {was: says{reads: true}, is: says{reads: true}},
		"it read, and has no effect":   {was: says{reads: true}, is: says{noEffect: true}},
		"it only read, with that link": {was: says{reads: true, keyed: true}, is: says{keyed: true}, linked: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, stop := context.WithCancel(bg)
			defer stop()
			o := &refunding{now: c.was, linked: c.linked, stop: stop}
			fl, st := o.flow(), journal.NewMemoryJournal()
			opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
			if _, err := workflow.RunInline(ctx, fl, "o", opts...); err == nil || o.tries != 1 {
				t.Fatalf("setting: the first pass is cut off: %v, %d tries", err, o.tries)
			}
			if r := refundIn(t, st); r.Status != journal.StatusRunning || (says{r.ReadOnly, r.NoEffect, r.Keyed}) != c.was {
				t.Fatalf("setting: the first refund is at work: %+v", r)
			}
			o.now, o.linked = c.is, true
			_, err := workflow.RunInline(bg, fl, "o", opts...)
			if c.changed {
				if !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), "refund#0") || o.tries != 1 {
					t.Errorf("the run ended with %v after %d tries, want ErrChanged that names refund#0 after 1", err, o.tries)
				}
				return
			}
			if err != nil || o.tries != 2 {
				t.Errorf("the run ended with %v after %d tries, want none after 2", err, o.tries)
			}
		})
	}
}

// An earlier attempt gave the payment back, or may have. The refund of this one is at work
// when the process dies, and the next release takes back what its action promised: what goes
// out now was never held against what is owed. It stops the run, unless it makes again just
// what is owed.
func TestAPromiseTakenBackIsHeldAgainstWhatIsOwed(t *testing.T) {
	for name, c := range map[string]struct {
		was, is says
		another bool // what is owed is a refund with another input
		says    string
	}{
		"a look, beside another refund":     {was: says{reads: true, keyed: true}, is: says{keyed: true}, another: true, says: "refund#0 now asks for something else"},
		"no effect, beside another refund":  {was: says{noEffect: true, keyed: true}, is: says{keyed: true}, another: true, says: "refund#0 now asks for something else"},
		"a look, and the refund as it was":  {was: says{reads: true, keyed: true}, is: says{keyed: true}},
		"a refund that sends its key still": {was: says{keyed: true}, is: says{keyed: true}},
		"a refund that sends no key now":    {was: says{keyed: true}, says: "refund#0 now sends the same request without its key"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, stop := context.WithCancel(bg)
			defer stop()
			o := &refunding{now: c.was, linked: true, stop: stop}
			fl, st, now := o.flow(), journal.NewMemoryJournal(), time.Unix(1000, 0)
			b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "order", Version: 1, Input: []byte(`"o"`), Now: now})
			if err != nil {
				t.Fatal(err)
			}
			pass := func(ctx context.Context) journal.PassResult {
				return fl.Pass(ctx, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Now: now, Codec: codec.JSON()})
			}
			if res := pass(ctx); o.tries != 1 {
				t.Fatalf("setting: the first pass is cut off: %s, %v, %d tries", res.End, res.Err, o.tries)
			}
			r := refundIn(t, st)
			if r.Status != journal.StatusRunning || r.Request == "" {
				t.Fatalf("setting: the first refund is at work: %+v", r)
			}
			owed := journal.OwedCall{Key: "refund#0", Request: r.Request, Attempt: 1, Kind: journal.KindDo, Action: r.Action, Keyed: true, Effect: "pay#0"}
			if c.another {
				owed.Request += "x"
			}
			b.Owed, b.Count, o.now = []journal.OwedCall{owed}, 2, c.is // with a Count of 0 the pass reads no history
			res := pass(bg)
			if o.pays != 1 {
				t.Fatalf("setting: the second pass read no history: the payment ran %d times", o.pays)
			}
			if c.says == "" {
				if res.End != journal.PassDone || o.tries != 2 {
					t.Errorf("the pass ended %s with %v after %d tries, want done after 2", res.End, res.Err, o.tries)
				}
				return
			}
			if res.End != journal.PassChanged || o.tries != 1 || res.Err == nil || !strings.Contains(res.Err.Error(), c.says) {
				t.Errorf("the pass ended %s with %v after %d tries, want changed after 1, with %q", res.End, res.Err, o.tries, c.says)
			}
		})
	}
}

// A refund with a key is at work when the process dies, so nobody knows whether it worked.
// The next release no longer sends the key. The doc of Compensating says that only the same
// refund, still Keyed, may be sent again, and that the run stops as changed before anything
// is sent. With no reset between the two tries, that must hold too.
func TestARefundInFlightThatLostItsKeyIsNotSentAgain(t *testing.T) {
	for name, c := range map[string]struct {
		keyed bool
		tries int
	}{"it sends its key still": {true, 2}, "it sends no key now": {false, 1}} {
		t.Run(name, func(t *testing.T) {
			ctx, stop := context.WithCancel(bg)
			defer stop()
			o := &refunding{now: says{keyed: true}, linked: true, stop: stop}
			fl, st := o.flow(), journal.NewMemoryJournal()
			opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
			if _, err := workflow.RunInline(ctx, fl, "o", opts...); err == nil || o.tries != 1 {
				t.Fatalf("setting: the first pass is cut off: %v, %d tries", err, o.tries)
			}
			if r := refundIn(t, st); r.Status != journal.StatusRunning || !r.Keyed || r.Compensates != "pay#0" {
				t.Fatalf("setting: the keyed refund is at work: %+v", r)
			}
			o.now = says{keyed: c.keyed}
			_, err := workflow.RunInline(bg, fl, "o", opts...)
			if o.tries != c.tries || errors.Is(err, workflow.ErrChanged) == c.keyed {
				t.Errorf("the run ended with %v after %d tries of the refund, want %d, and ErrChanged only when the key is gone", err, o.tries, c.tries)
			}
		})
	}
}
