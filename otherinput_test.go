package workflow_test

import (
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A call made again with another input is another request (design 4.7): what the
// first child did stays, nobody is asked, and the plan and the pages of both runs
// say what stays. With the same input it is the same child.
func TestAnotherInputIsToldNotAsked(t *testing.T) {
	for _, again := range []string{"A", "B"} {
		z := newScripted(t)
		pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) { return z.do(ctx, "card", v) })
		order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
			cart, err := z.step(ctx, "cart")
			if err != nil {
				return "", err
			}
			if _, err := workflow.Call(ctx, "pay", pay, cart); err != nil {
				return "", err
			}
			return z.step(ctx, "close")
		})
		z.script("cart", "A", again)
		z.script("close", "no")
		if _, err := z.run(order); err == nil {
			t.Fatal("the order closed at once")
		}
		p, err := z.plan(journal.ResetRequest{From: "cart#0"})
		if err != nil {
			t.Fatal(err)
		}
		if notes := strings.Join(p.Notes, "\n"); !strings.Contains(notes, "pay#0 with another input leaves child r_") || !strings.Contains(notes, "card#0 stands") {
			t.Errorf("the plan does not say what may stay: %q", p.Notes)
		}
		if err := z.reset(journal.ResetRequest{From: "cart#0"}); err != nil {
			t.Fatal(err)
		}
		if out, err := z.run(order); err != nil {
			t.Fatalf("%q %v", out, err)
		}
		v, err := z.st.View(bg, "o")
		if err != nil {
			t.Fatal(err)
		}
		kid, err := z.st.View(bg, v.Children[len(v.Children)-1].Run)
		if err != nil {
			t.Fatal(err)
		}
		for who, page := range map[string]journal.View{"the parent": v, "the new child": kid} {
			told := ""
			for _, e := range page.Page {
				told += string(e.Output) + "\n"
			}
			if got, want := strings.Contains(told, "made with another input than in attempt 1") && strings.Contains(told, "card#0 stands"), again == "B"; got != want {
				t.Errorf("cart A, then %s: the page of %s says %q", again, who, told)
			}
		}
		if n := z.count("card " + again); n != 1 {
			t.Errorf("cart A, then %s: %d charges for it", again, n)
		}
	}
}
