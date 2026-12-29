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
	refund := open(&w, "refund")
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
		charge, courier, refund := open(&w, "charge"), open(&w, "courier"), open(&w, "refund")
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
				_, undone := workflow.Do(c, "refund", refund, o)
				return "", errors.Join(err, undone)
			}
			return label, nil
		})
		opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
		_, _ = workflow.RunInline(t.Context(), fl, Order{}, opts...)
		courier.down = nil
		_, err := workflow.RunInline(t.Context(), fl, Order{}, append(opts, workflow.ResetFrom("courier#0"))...)
		if linked { // refused: it would have to start from the charge
			if !errors.Is(err, workflow.ErrMisuse) || charge.did != 1 {
				t.Fatalf("%v, %d charges", err, charge.did)
			}
			_, err = workflow.RunInline(t.Context(), fl, Order{}, append(opts, workflow.ResetFrom("charge#0"))...)
		}
		if err != nil {
			t.Fatal(err)
		}
		if paid := charge.did - refund.did; paid != map[bool]int{true: 1, false: 0}[linked] {
			t.Errorf("linked %v: the customer paid for %d orders", linked, paid)
		}
	}
}

// Both words of a person who looked at the provider's page do what the guide
// says of them.
func TestWhatThePersonSaw(t *testing.T) {
	for name, c := range map[string]struct {
		say     []workflow.InlineOption
		charges int
	}{
		"it went back":       {[]workflow.InlineOption{workflow.ResetFrom("charge#0"), workflow.NextKey("charge#0")}, 2},
		"it did not go back": {[]workflow.InlineOption{workflow.ResetFrom("courier#0"), workflow.KeepCompensated("charge#0")}, 1},
	} {
		var w bytes.Buffer
		charge, courier, refund := open(&w, "charge"), open(&w, "courier"), open(&w, "refund")
		courier.down, refund.down = errors.New("no driver today"), errors.New("the connection broke")
		opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
		fl := PlaceOrUndo(charge, courier, refund)
		if _, err := workflow.RunInline(t.Context(), fl, Order{}, opts...); err == nil {
			t.Fatal("it shipped")
		}
		courier.down = nil
		if out, err := workflow.RunInline(t.Context(), fl, Order{}, append(opts, c.say...)...); err != nil || out != "courier-1" || charge.did != c.charges {
			t.Errorf("%s: %q %v, %d charges\n%s", name, out, err, charge.did, &w)
		}
	}
}
