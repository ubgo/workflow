package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// Another input is another request, so a reset sends it beside the old one.
// The message of a changed run says so where the old one acted or may have.
func TestAnotherInputWarnsOfASecondRequest(t *testing.T) {
	wait := workflow.NewSignal[string]("go")
	for name, c := range map[string]struct {
		err  error
		says string
	}{
		"done":     {nil, "the saved request was done"},
		"unknown":  {errors.New("the reply was lost"), "the saved request may have been done"},
		"declined": {workflow.Permanent(errors.New("no money")), ""},
	} {
		t.Run(name, func(t *testing.T) {
			var keys []string
			pay := keyedAct("pay", func(ctx context.Context, _ string) (string, error) {
				key, _ := workflow.CallKey(ctx)
				keys = append(keys, key)
				return "", c.err
			})
			flow := func(text string) workflow.Flow[string, string] {
				return workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
					_, _ = workflow.Do(ctx, "pay", pay, in+text)
					return workflow.Wait(ctx, "go", wait)
				}, workflow.Accepts(wait))
			}
			st := journal.NewMemoryJournal()
			run := func(text string, opts ...workflow.InlineOption) error {
				_, err := workflow.RunInline(bg, flow(text), "42", append(opts, workflow.Store(st), workflow.RunIDOf("r"))...)
				return err
			}
			if err := run(" ACME"); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatal(err)
			}
			err := run(" ACME LAMPS")
			if !errors.Is(err, workflow.ErrChanged) || strings.Contains(err.Error(), "the saved request") != (c.says != "") || !strings.Contains(err.Error(), c.says) {
				t.Fatal(err)
			}
			if err := run(" ACME LAMPS", workflow.ResetFrom("pay#0")); !errors.Is(err, workflow.ErrWaiting) || len(keys) != 2 || keys[0] == keys[1] {
				t.Fatalf("%v, keys %q", err, keys)
			}
		})
	}
}

type sent struct {
	ID    string
	Lines []string
	Tags  map[string]string
}

// fills is an action that works on its input, as many client libraries do: it
// fills in an id, sorts a list and adds to a map.
type fills struct {
	fail int // the first tries fail, after the change
	saw  *[]string
}

func (*fills) Name() string { return "fills" }

func (f *fills) Run(_ context.Context, in *sent) (string, error) {
	b, _ := json.Marshal(in)
	*f.saw = append(*f.saw, string(b))
	in.ID = "x1"
	slices.Sort(in.Lines)
	in.Tags["by"] = "client"
	if f.fail--; f.fail >= 0 {
		return "", errors.New("no answer")
	}
	return "ok", nil
}

func (*fills) CanDryRun() bool { return true }

func (f *fills) DryRun(ctx context.Context, in *sent) (string, error) { return f.Run(ctx, in) }

// The action works on its own copy of the input, on every try: what it changes
// reaches neither the body, which would read something else on the next pass,
// nor the next try.
func TestAnActionGetsItsOwnInput(t *testing.T) {
	const plain = `{"ID":"","Lines":["b","a"],"Tags":{"k":"v"}}`
	for name, c := range map[string]struct {
		fail int
		opts []workflow.InlineOption
	}{
		"one try":     {0, nil},
		"a third try": {2, nil},
		"a rehearsal": {0, []workflow.InlineOption{workflow.DryRun()}},
	} {
		t.Run(name, func(t *testing.T) {
			fail := c.fail
			var saw, body []string
			act := &fills{fail: fail, saw: &saw}
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				in := &sent{Lines: []string{"b", "a"}, Tags: map[string]string{"k": "v"}}
				if _, err := workflow.Do(ctx, "a", act, in, workflow.Retry(workflow.RetryPolicy{Attempts: 3})); err != nil {
					return "", err
				}
				b, _ := json.Marshal(in)
				body = append(body, string(b))
				err := workflow.Sleep(ctx, "s", time.Hour)
				return in.ID, err
			})
			opts := append(c.opts, workflow.Clock(clock.NewFake(time.Unix(1000, 0))), workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r"))
			out, err := workflow.RunInline(context.Background(), fl, "", opts...)
			if err != nil || out != "" {
				t.Fatalf("%q %v", out, err)
			}
			if len(saw) != fail+1 || len(body) < 2 && c.opts == nil {
				t.Fatalf("%d tries, %d passes over the call", len(saw), len(body))
			}
			for _, s := range append(saw, body...) {
				if s != plain {
					t.Errorf("a try or a pass saw %s", s)
				}
			}
		})
	}
}

// writeOnly encodes and does not decode.
type writeOnly struct{ N int }

func (writeOnly) MarshalJSON() ([]byte, error) { return []byte(`"n"`), nil }

// An input the action could never be given stops the run before anything is
// saved or sent.
func TestAnInputThatDoesNotDecode(t *testing.T) {
	ran := 0
	st := journal.NewMemoryJournal()
	read := plainAct("reads", func(context.Context, writeOnly) (string, error) { ran++; return "", nil })
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "a", read, writeOnly{1}, workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
	})
	_, err := workflow.RunInline(context.Background(), fl, "", workflow.Store(st), workflow.RunIDOf("r"))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "writeOnly") || ran != 0 {
		t.Fatalf("%v, the action ran %d times", err, ran)
	}
	v, err := st.View(context.Background(), "r")
	if err != nil || len(v.Records) != 0 {
		t.Fatalf("%v, saved %+v", err, v.Records)
	}
}

// A call made again with another input is another request: what the first child
// did stays, nobody is asked, and the plan and the pages of both runs say what
// stays. With the same input it is the same child.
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
		if notes := strings.Join(p.Notes, "\n"); !strings.Contains(notes, "pay#0: if it is made with another input this time, child r_") || !strings.Contains(notes, "card#0 stands") {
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

// told is what the plan of a reset says, and what the page of the order says
// after it.
func (z *scripted) told(t *testing.T, order workflow.Flow[string, string], from string) (notes, page string) {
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
		page += string(e.Output) + "\n"
	}
	return strings.Join(p.Notes, "\n"), page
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
			const stays = "if it is made with another list this time, the items that are no longer in it stay as they are: "
			kept, err := z.plan(journal.ResetRequest{From: "cart#0", KeepDone: true})
			if err != nil || !strings.Contains(strings.Join(kept.Notes, "\n"), "pays#0: KeepDone keeps what is done and is asked for again under the same key. "+stays) {
				t.Errorf("the plan with KeepDone does not say what is kept: %v, %q", err, kept.Notes)
			}
			notes, pages := z.told(t, order, "cart#0")
			if !strings.Contains(notes, "pays#0: "+stays) || !strings.Contains(notes, "card#0 stands") {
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

func TestAnInputThatIsNotUTF8(t *testing.T) {
	n := 0
	raw := plainAct("raw", func(context.Context, json.RawMessage) (int, error) { n++; return n, nil })
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Do(ctx, "d", raw, json.RawMessage("\"\xff\""))
	})
	if _, err := workflow.RunInline(bg, fl, 1); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("an input with bytes that are not UTF-8 was accepted: %v", err)
	}
}

type note struct {
	Text string
	Copy *int
}

// A pointer to zero is not no pointer: a call whose input goes from one to the
// other while its run waits stops the run, and one with an equal input goes on.
func TestAPointerToZeroIsAnotherInput(t *testing.T) {
	zero, one := new(int), 1
	ok := workflow.NewSignal[string]("ok")
	for _, c := range []struct {
		name          string
		before, after *int
		stops         bool
	}{
		{"no copy stays none", nil, nil, false},
		{"another pointer to zero", zero, new(int), false},
		{"none becomes a zero", nil, zero, true},
		{"a zero becomes none", zero, nil, true},
		{"a zero becomes a one", zero, &one, true},
	} {
		ran, in := 0, c.before
		noted := plainAct("note", func(context.Context, note) (string, error) { ran++; return "", nil })
		fl := workflow.Define("notes", func(ctx workflow.Ctx, _ int) (string, error) {
			if _, err := workflow.Do(ctx, "note", noted, note{"hi", in}); err != nil {
				return "", err
			}
			return workflow.Wait(ctx, "ok", ok)
		}, workflow.Accepts(ok))
		opts := []workflow.InlineOption{workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r")}
		if _, err := workflow.RunInline(bg, fl, 0, opts...); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(c.name, err)
		}
		in = c.after
		want := workflow.ErrWaiting
		if c.stops {
			want = workflow.ErrChanged
		}
		if _, err := workflow.RunInline(bg, fl, 0, opts...); !errors.Is(err, want) || ran != 1 {
			t.Errorf("%s: %v after %d requests, want %v after one", c.name, err, ran, want)
		}
	}
}
