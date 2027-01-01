package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/workflowtest"
)

// TestOutput holds the program to output.txt, whose parts the page shows.
func TestOutput(t *testing.T) {
	var got bytes.Buffer
	if err := run(t.Context(), &got); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("output.txt")
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	for line := range strings.Lines(string(b)) {
		if !strings.HasPrefix(line, "# snippet:") {
			want.WriteString(line)
		}
	}
	if got.String() != want.String() {
		t.Fatalf("got:\n%s\nwant:\n%s", &got, &want)
	}
}

func TestCheck(t *testing.T) {
	var w bytes.Buffer
	o := Order{ID: "1", Cents: 5}
	if out, err := workflowtest.Check(t, PlaceOrder(open(&w, "charge"), open(&w, "mail"), open(&w, "courier")), o); err != nil || out != "courier-1" {
		t.Error(out, err)
	}
	courier := open(&w, "courier")
	courier.down = errors.New("no driver today")
	refund := openFor[Refund](&w, "refund")
	if _, err := workflowtest.Check(t, PlaceOrUndo(open(&w, "charge"), courier, refund), o); err == nil || refund.did != 1 {
		t.Errorf("%v, %d refunds", err, refund.did)
	}
}

// A reset keeps what a wait before its point took, gives a wait after it the
// same answer again, and gives a Run a new key.
func TestWhatAResetKeeps(t *testing.T) {
	yes := workflow.NewSignal[string]("yes")
	var keys []string
	fail := true
	fl := workflow.Define("ask", func(ctx workflow.Ctx, _ int) (string, error) {
		who, err := workflow.Wait(ctx, "yes", yes)
		if err != nil {
			return "", err
		}
		return workflow.Run(ctx, "work", func(ctx context.Context) (string, error) {
			k, _ := workflow.CallKey(ctx)
			keys = append(keys, k)
			if fail {
				return "", errors.New("not today")
			}
			return who, nil
		})
	}, workflow.Accepts(yes))
	opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
	once := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return json.Marshal("bob") })
	if _, err := workflow.RunInline(t.Context(), fl, 0, append(opts, once)...); err == nil {
		t.Fatal("it worked")
	}
	fail = false
	for _, from := range []string{"work#0", "yes#0", "~start"} {
		out, err := workflow.RunInline(t.Context(), fl, 0, append(opts, workflow.ResetFrom(from))...)
		if err != nil || out != "bob" {
			t.Fatalf("from %s: %q, %v", from, out, err)
		}
	}
	for i, k := range keys {
		for _, other := range keys[i+1:] {
			if k == other {
				t.Errorf("two attempts share the key %s", k)
			}
		}
	}
}

// An error of the flow's own, a bug, needs no reset: fix it and run it again.
func TestAFixedBodyGoesOn(t *testing.T) {
	var w bytes.Buffer
	charge, bug := open(&w, "charge"), true
	fl := workflow.Define("bug", func(ctx workflow.Ctx, o Order) (string, error) {
		id, err := workflow.Do(ctx, "charge", charge, o)
		if err == nil && bug {
			return "", errors.New("no such country")
		}
		return id, err
	})
	opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
	if _, err := workflow.RunInline(t.Context(), fl, Order{}, opts...); err == nil {
		t.Fatal("it worked")
	}
	bug = false
	if out, err := workflow.RunInline(t.Context(), fl, Order{}, opts...); err != nil || out != "charge-1" || strings.Count(w.String(), "charge:") != 1 {
		t.Fatal(out, err, &w)
	}
}

// Without the link the same reset keeps a charge that was given back.
func TestTheLinkMatters(t *testing.T) {
	for _, linked := range []bool{true, false} {
		var w bytes.Buffer
		charge, courier, refund := open(&w, "charge"), open(&w, "courier"), openFor[Refund](&w, "refund")
		courier.down = errors.New("no driver today")
		fl := workflow.Define("link", func(ctx workflow.Ctx, o Order) (string, error) {
			if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
				return "", err
			}
			charged, _ := workflow.LastCall(ctx)
			label, err := workflow.Do(ctx, "courier", courier, o)
			if err != nil {
				c := ctx
				if linked {
					c = workflow.Compensating(ctx, charged)
				}
				_, undone := workflow.Do(c, "refund", refund, Refund{"charge-1", o.Cents})
				return "", errors.Join(err, undone)
			}
			return label, nil
		})
		opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
		_, _ = workflow.RunInline(t.Context(), fl, Order{}, opts...)
		courier.down = nil
		out, err := workflow.RunInline(t.Context(), fl, Order{}, append(opts, workflow.ResetFrom("courier#0"))...)
		if charge.did != 1 || refund.did != 1 {
			t.Errorf("linked %v: %d charges, %d refunds", linked, charge.did, refund.did)
		}
		if linked && (!errors.Is(err, workflow.ErrMisuse) || courier.did != 0) {
			t.Errorf("the reset was not refused: %q, %v, %d parcels", out, err, courier.did)
		}
		if !linked && (err != nil || courier.did != 1) { // the free lamp the page warns of
			t.Errorf("without the link: %q, %v, %d parcels", out, err, courier.did)
		}
	}
}

// After a refund, done or unknown, no reset makes the charge or the parcel
// again. Only the refund with the unknown end can be asked again, and only once.
func TestOnlyForwardAfterARefund(t *testing.T) {
	for name, unknown := range map[string]bool{"done": false, "unknown": true} {
		t.Run(name, func(t *testing.T) {
			var w bytes.Buffer
			charge, courier, refund := open(&w, "charge"), open(&w, "courier"), openFor[Refund](&w, "refund")
			courier.down = errors.New("no driver today")
			if unknown {
				refund.down = errors.New("the connection broke")
			}
			opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
			reset := func(o ...workflow.InlineOption) error {
				_, err := workflow.RunInline(t.Context(), PlaceOrUndo(charge, courier, refund), Order{}, append(o, opts...)...)
				return err
			}
			if err := reset(); err == nil {
				t.Fatal("it shipped")
			}
			courier.down, refund.down = nil, nil
			refused := func(when string) {
				t.Helper()
				for _, o := range [][]workflow.InlineOption{
					{workflow.ResetFrom("~start")},
					{workflow.ResetFrom("charge#0")},
					{workflow.ResetFrom("charge#0"), workflow.NextKey("charge#0")},
					{workflow.ResetFrom("courier#0")},
				} {
					if err := reset(o...); !errors.Is(err, workflow.ErrMisuse) {
						t.Errorf("%s: a reset was not refused: %v", when, err)
					}
				}
			}
			refused("at first")
			err := reset(workflow.ResetFrom("refund#0"))
			if unknown == errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("reset from the refund: %v", err)
			}
			refused("after the reset from the refund")
			if err := reset(workflow.ResetFrom("refund#0")); !errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("a refund that is done was asked again: %v", err)
			}
			if charge.did != 1 || refund.did != 1 || courier.did != 0 {
				t.Errorf("%d charges, %d refunds, %d parcels\n%s", charge.did, refund.did, courier.did, &w)
			}
		})
	}
}
