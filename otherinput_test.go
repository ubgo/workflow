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

// told is what the plan of a reset says, and what the pages of the order and of
// every run below it say after it.
func (z *scripted) told(t *testing.T, order workflow.Flow[string, string], from string) (notes, pages string) {
	t.Helper()
	req := journal.ResetRequest{From: from}
	p, err := z.plan(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := z.reset(req); err != nil {
		t.Fatal(err)
	}
	if _, err := z.run(order); err != nil {
		t.Fatal(err)
	}
	v, err := z.st.View(bg, "o")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range v.Page {
		pages += string(e.Output) + "\n"
	}
	return strings.Join(p.Notes, "\n"), pages
}

// The same of the items of a Spawn: what an item did that the new list does not
// have is told, once, and of an item that is still in it nothing is.
func TestItemsOfAnotherListAreTold(t *testing.T) {
	for _, tc := range []struct {
		name, first, second string
		left                int // items told of on the page
		more                bool
	}{
		{"one changed", "A fee", "B fee", 1, false},
		{"the last changed", "fee A", "fee B", 1, false},
		{"one gone", "fee A", "fee", 1, false},
		{"another order", "A fee", "fee A", 0, false},
		{"one more", "fee", "fee B", 0, false},
		{"many changed", "A B C D E", "F", 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			z := newScripted(t)
			pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) { return z.do(ctx, "card", v) })
			order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
				cart, err := z.step(ctx, "cart")
				if err != nil {
					return "", err
				}
				g, err := workflow.Spawn(ctx, "pays", pay, strings.Fields(cart))
				if err != nil {
					return "", err
				}
				if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
					return "", err
				}
				return z.step(ctx, "close")
			})
			z.script("cart", tc.first, tc.second)
			z.script("close", "no")
			if _, err := z.run(order); err == nil {
				t.Fatal("the order closed at once")
			}
			notes, pages := z.told(t, order, "cart#0")
			if !strings.Contains(notes, "pays#0 with another list leaves the items that are not in it as they are: ") || !strings.Contains(notes, "card#0 stands") {
				t.Errorf("the plan does not say what may stay: %q", notes)
			}
			if n := strings.Count(pages, "card#0 stands"); n != tc.left {
				t.Errorf("the page tells of %d items, want %d: %q", n, tc.left, pages)
			}
			if got := strings.Contains(pages, "and more"); got != tc.more {
				t.Errorf("more items: %v, want %v: %q", got, tc.more, pages)
			}
			if n := strings.Count(pages, "another list"); n > 1 {
				t.Errorf("said %d times", n)
			}
		})
	}
}

// A child that starts again may ask another price: the plan names the calls in it
// whose key holds only with the input they had, and only those.
func TestACallInAChildMayHaveAnotherInput(t *testing.T) {
	z := newScripted(t)
	pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := z.do(ctx, "hold", v); err != nil { // nothing runs before it
			return "", err
		}
		quote, err := z.step(ctx, "quote")
		if err != nil {
			return "", err
		}
		return z.do(ctx, "card", quote)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, v); err != nil {
			return "", err
		}
		return z.step(ctx, "courier")
	})
	z.script("quote", "90", "100")
	z.script("courier", "no")
	if _, err := z.run(order); err == nil {
		t.Fatal("the courier came at once")
	}
	notes, _ := z.told(t, order, "pay#0")
	if z.count("card 90") != 1 || z.count("card 100") != 1 {
		t.Fatal("the story is another one")
	}
	if !strings.Contains(notes, "child pay#0: a call before card#0 runs again and may answer otherwise") || strings.Contains(notes, "hold#0") {
		t.Errorf("the plan says %q", notes)
	}
}
