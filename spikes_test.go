package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// The cases of the design's spikes (design 13.8) that no other test holds.

// mailer sends a mail once per key, and counts what it was asked.
type mailer struct {
	full  map[string]bool // these mailboxes refuse
	asked map[string]int
	done  map[string]bool // by key
	sent  map[string]int
}

func (*mailer) Name() string { return "mail" }

func (m *mailer) Run(ctx context.Context, to string) (string, error) {
	key, _ := workflow.CallKey(ctx)
	m.asked[to]++
	if m.full[to] {
		return "", errors.New("mailbox full")
	}
	if !m.done[key] {
		m.done[key] = true
		m.sent[to]++
	}
	return "sent to " + to, nil
}

// teller tells the key of each of its calls.
type teller struct{ keys *sync.Map }

func (teller) Name() string { return "tell" }

func (t teller) Run(ctx context.Context, id string) (string, error) {
	k, _ := workflow.CallKey(ctx)
	t.keys.Store(id, k)
	return "", nil
}

// Branches finish in another order each time, and no key follows that order. Two
// of them fail: the run names the failed call that was saved first, whichever it
// is, so a reset from there runs both again.
func TestKeysDoNotFollowTheFinishOrder(t *testing.T) {
	const runs = 200
	seen, orders := map[string]bool{}, map[string]bool{}
	for range runs {
		down := true
		finished, given := make(chan string, 24), &sync.Map{}
		fl := workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
			var fs []*workflow.Future[int]
			for b := range 4 {
				fs = append(fs, workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
					for s := range 3 {
						id := fmt.Sprintf("b%d-s%d", b, s)
						if _, err := workflow.Run(ctx, id, func(ctx context.Context) (string, error) {
							_, _ = teller{given}.Run(ctx, id)
							time.Sleep(time.Duration(rand.IntN(200)) * time.Microsecond)
							finished <- id
							if down && s == 2 && b%2 == 1 {
								return "", errors.New("down")
							}
							return "", nil
						}); err != nil {
							return 0, err
						}
						if _, err := workflow.Do(ctx, id+"-do", teller{given}, id+"-do"); err != nil {
							return 0, err
						}
					}
					return 0, nil
				}))
			}
			var errs []error
			for _, f := range fs {
				_, err := f.Get(ctx)
				errs = append(errs, err)
			}
			return 0, errors.Join(errs...)
		})
		st := journal.NewMemoryJournal()
		if _, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r")); err == nil {
			t.Fatal("two branches failed and the run did not")
		}
		v, err := st.View(bg, "r")
		if err != nil {
			t.Fatal(err)
		}
		var keys []string
		given.Range(func(id, key any) bool {
			k, ok := strings.CutPrefix(key.(string), string(v.Instance)+"/")
			if !ok {
				t.Fatalf("%s has the key %s", id, key)
			}
			keys = append(keys, id.(string)+" "+k)
			return true
		})
		if len(keys) != 22 { // 12 Runs, and a Do after each that did not fail
			t.Fatalf("%d calls told a key: %q", len(keys), keys)
		}
		slices.Sort(keys)
		seen[strings.Join(keys, " ")] = true
		order := ""
		for len(finished) > 0 {
			order += <-finished + " "
		}
		orders[order] = true
		down = false
		if _, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom(v.Anchor)); err != nil {
			t.Fatalf("a reset from %s leaves a failed call: %v", v.Anchor, err)
		}
	}
	if len(orders) < 2 {
		t.Fatal("every run finished in one order: the test shows nothing")
	}
	if len(seen) != 1 {
		t.Fatalf("%d runs in %d finish orders gave %d sets of keys", runs, len(orders), len(seen))
	}
}

// Three mails go out in a loop that goes on after a failure. A reset from the one
// that failed asks for it again, and nobody who has the mail gets a second one.
func TestAMailLoopAfterAReset(t *testing.T) {
	m := &mailer{full: map[string]bool{"alice": true}, asked: map[string]int{}, done: map[string]bool{}, sent: map[string]int{}}
	fl := workflow.Define("news", func(ctx workflow.Ctx, _ int) (int, error) {
		var errs []error
		for _, to := range []string{"bob", "alice", "carol"} {
			_, err := workflow.Do(ctx, "mail", m, to)
			errs = append(errs, err)
		}
		return 0, errors.Join(errs...)
	})
	st := journal.NewMemoryJournal()
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
	if _, err := workflow.RunInline(bg, fl, 0, opts...); err == nil {
		t.Fatal("a full mailbox did not fail the run")
	}
	m.full = nil
	v, err := st.View(bg, "r")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.RunInline(bg, fl, 0, append(opts, workflow.ResetFrom(v.Anchor))...); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(m.sent, m.asked); got != "map[alice:1 bob:1 carol:1] map[alice:2 bob:1 carol:2]" {
		t.Fatalf("mails and requests: %s", got)
	}
}

// Get of a branch that waits for its next try stops the pass there: the code after
// it never sees a result that is not one.
func TestGetOfABranchInBackoffStopsThePass(t *testing.T) {
	tries, passes, after := 0, 0, 0
	fl := workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
		passes++
		f := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			return workflow.Run(ctx, "flaky", func(context.Context) (int, error) {
				if tries++; tries == 1 {
					return 0, errors.New("lost")
				}
				return 7, nil
			}, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}))
		})
		n, err := f.Get(ctx)
		after++
		return n, err
	})
	if out, err := workflow.RunInline(bg, fl, 0); err != nil || out != 7 || passes != 2 || after != 1 {
		t.Fatalf("%d %v: %d passes, the code after Get ran %d times, want 7, 2 passes and once", out, err, passes, after)
	}
}

type note struct {
	Text string
	Copy *int
}

type noter struct{ ran *int }

func (noter) Name() string                                { return "note" }
func (n noter) Run(context.Context, note) (string, error) { *n.ran++; return "", nil }

// A pointer to zero is not no pointer: a call whose input goes from one to the
// other while its run waits stops the run, and one with an equal input goes on.
func TestAPointerToZeroIsAnotherInput(t *testing.T) {
	zero, one := new(int), 1
	ok := workflow.NewSignal[string]("ok")
	for _, c := range []struct {
		name          string
		before, after *int
		stops         bool
	}{{"no copy stays none", nil, nil, false}, {"another pointer to zero", zero, new(int), false}, {"none becomes a zero", nil, zero, true}, {"a zero becomes none", zero, nil, true}, {"a zero becomes a one", zero, &one, true}} {
		ran, in := 0, c.before
		fl := workflow.Define("notes", func(ctx workflow.Ctx, _ int) (string, error) {
			if _, err := workflow.Do(ctx, "note", noter{&ran}, note{"hi", in}); err != nil {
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

// A branch taken out of a flow stops the runs that made it, unless the new body
// keeps it for their version.
func TestARemovedBranchIsKeptByVersion(t *testing.T) {
	ok := workflow.NewSignal[string]("ok")
	texts, ships := 0, 0
	text := func(ctx workflow.Ctx) error {
		_, err := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			return workflow.Run(ctx, "text", func(context.Context) (int, error) { texts++; return 1, nil })
		}).Get(ctx)
		return err
	}
	v1 := workflow.Define("order", func(ctx workflow.Ctx, _ int) (string, error) {
		if err := text(ctx); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "ok", ok)
	}, workflow.Accepts(ok))
	for _, keeps := range []bool{false, true} {
		texts, ships = 0, 0
		v2 := workflow.Define("order", func(ctx workflow.Ctx, _ int) (string, error) {
			if keeps && workflow.Info(ctx).Version < 2 {
				if err := text(ctx); err != nil {
					return "", err
				}
			}
			if _, err := workflow.Wait(ctx, "ok", ok); err != nil {
				return "", err
			}
			return workflow.Run(ctx, "ship", func(context.Context) (string, error) { ships++; return "shipped", nil })
		}, workflow.Accepts(ok), workflow.Version(2), workflow.UpgradeFrom(1))
		opts := []workflow.InlineOption{workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r")}
		if _, err := workflow.RunInline(bg, v1, 0, opts...); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(err)
		}
		out, err := workflow.RunInline(bg, v2, 0, append(opts, workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"yes"`), nil }))...)
		if keeps && (err != nil || out != "shipped" || ships != 1) {
			t.Errorf("the branch kept for version 1: %q %v, shipped %d times", out, err, ships)
		}
		if !keeps && (!errors.Is(err, workflow.ErrChanged) || ships != 0) {
			t.Errorf("the branch taken out: %v, shipped %d times", err, ships)
		}
		if texts != 1 {
			t.Errorf("kept %v: %d texts, want one", keeps, texts)
		}
	}
}

// Every hook of a try reads the labels of its run, and a hook that changes them
// changes its own copy only.
func TestHooksReadTheLabelsOfTheRun(t *testing.T) {
	var saw []string
	hook := func(name string) workflow.Hooks {
		look := func(when string, c workflow.CallInfo) {
			saw = append(saw, fmt.Sprintf("%s %s %v", name, when, c.Labels))
			c.Labels["tenant"] = "other"
		}
		return workflow.Hooks{
			Before: func(ctx context.Context, c workflow.CallInfo) context.Context { look("before", c); return ctx },
			After:  func(_ context.Context, c workflow.CallInfo, _ workflow.CallResult) { look("after", c) },
		}
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "a", echo{"e"}, in) })
	st := journal.NewMemoryJournal()
	b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), InputFP: "sha256:x", KeyHash: "sha256", Labels: map[string]string{"tenant": "acme"}})
	if err != nil {
		t.Fatal(err)
	}
	res := fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Hooks: []workflow.Hooks{hook("one"), hook("two")}})
	want := "one before map[tenant:acme], two before map[tenant:acme], two after map[tenant:acme], one after map[tenant:acme]"
	if got := strings.Join(saw, ", "); res.End != journal.PassDone || got != want {
		t.Fatalf("%s %v: %s, want %s", res.End, res.Err, got, want)
	}
}

// Whatever stops a run under RunInline, the error names the run, so whoever reads
// it can go on with that run.
func TestAnInlineErrorNamesItsRun(t *testing.T) {
	ok := workflow.NewSignal[string]("ok")
	for status, body := range map[workflow.RunStatus]func(workflow.Ctx) error{
		workflow.StatusFailed:    func(workflow.Ctx) error { return errors.New("down") },
		workflow.StatusWaiting:   func(ctx workflow.Ctx) error { _, err := workflow.Wait(ctx, "w", ok); return err },
		workflow.StatusCancelled: func(ctx workflow.Ctx) error { return workflow.Sleep(ctx, "z", time.Hour) },
	} {
		opts := []workflow.DefineOption{workflow.Accepts(ok)}
		if status == workflow.StatusCancelled {
			opts = append(opts, workflow.Timeout(time.Minute))
		}
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { return 0, body(ctx) }, opts...)
		_, err := workflow.RunInline(bg, fl, 0, workflow.RunIDOf("r"), workflow.Clock(clock.NewFake(rvT0)))
		var re *workflow.RunError
		if !errors.As(err, &re) || re.Status != status || re.Ref.ID != "r" || re.Ref.Flow != "f" {
			t.Errorf("%s: %#v", status, err)
		}
	}
}
