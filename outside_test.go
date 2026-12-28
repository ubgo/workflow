package workflow_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
)

// answerYes answers every wait.
var answerYes = workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"y"`), nil })

// An interceptor that logs an error and forgets to return it does not make a
// failed call a done one.
func TestInterceptorThatLosesAnError(t *testing.T) {
	bad := func(ctx context.Context, c workflow.CallInfo, next func(context.Context) error) error {
		_ = next(ctx)
		return nil
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) { return "", workflow.Permanent(errors.New("declined")) }}, "x")
	})
	st := journal.NewMemoryJournal()
	out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Intercept(bad))
	v, _ := st.View(bg, "r")
	if err == nil || v.Records[0].Status != journal.StatusFailed {
		t.Fatalf("a declined charge: %q %v, saved %s", out, err, v.Records[0].Status)
	}
}

func TestInterceptorThatLosesAJobsError(t *testing.T) {
	bad := func(ctx context.Context, c workflow.CallInfo, next func(context.Context) error) error {
		_ = next(ctx)
		return nil
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { return "", errors.New("smtp down") })
	out, err := workflow.RunInline(bg, fl, "x", workflow.Intercept(bad))
	if err == nil {
		t.Fatalf("a failed job is done: %q", out)
	}
}

// One that calls next again is judged by the last answer.
func TestInterceptorThatRetries(t *testing.T) {
	twice := func(ctx context.Context, _ workflow.CallInfo, next func(context.Context) error) error {
		if next(ctx) == nil {
			return nil
		}
		return next(ctx)
	}
	n := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "a", rvAct{"a", func(context.Context, string) (string, error) {
			if n++; n == 1 {
				return "", errors.New("busy")
			}
			return "ok", nil
		}}, "x")
	})
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Intercept(twice)); out != "ok" || err != nil {
		t.Fatalf("%q %v", out, err)
	}
}

// A reset after the flow of a Spawn was replaced starts the new flow's children.
func TestSpawnOfAnotherFlowAfterAReset(t *testing.T) {
	st := journal.NewMemoryJournal()
	kid := func(name string) workflow.Flow[string, string] {
		return workflow.Define(name, func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Do(ctx, "a", rvAct{"a", func(_ context.Context, in string) (string, error) { return name + in, nil }}, in)
		})
	}
	mk := func(k workflow.Flow[string, string], fail bool) workflow.Flow[string, string] {
		return workflow.Define("parent", func(ctx workflow.Ctx, _ string) (string, error) {
			g, err := workflow.Spawn(ctx, "kids", k, []string{"1"})
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "w", g.Done())
			if err != nil {
				return "", err
			}
			if fail {
				return "", errors.New("bad result")
			}
			return r.Children[0].Out, nil
		})
	}
	_, _ = workflow.RunInline(bg, mk(kid("one"), true), "x", workflow.Store(st), workflow.RunIDOf("r"))
	out, err := workflow.RunInline(bg, mk(kid("two"), false), "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("kids#0"))
	if err != nil || out != "two1" {
		t.Fatalf("reset with the fixed flow: %q %v", out, err)
	}
}

func TestActionThatEndsItsGoroutineAfterACancel(t *testing.T) {
	ctx, cancel := context.WithCancel(bg)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Run(ctx, "a", func(context.Context) (string, error) {
			cancel()
			time.Sleep(20 * time.Millisecond)
			runtime.Goexit()
			return "", nil
		}, workflow.Timeout(time.Hour))
	})
	done := make(chan error, 1)
	go func() { _, err := workflow.RunInline(ctx, fl, "x", workflow.Grace(50*time.Millisecond)); done <- err }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("done")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("RunInline never returns")
	}
}

func TestBranchThatEndsItsGoroutine(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { runtime.Goexit(); return "", nil })
		time.Sleep(20 * time.Millisecond)
		return "done", nil
	})
	_, err := workflow.RunInline(bg, fl, "x")
	if err == nil {
		t.Fatal("a branch that ended its own goroutine is a done run")
	}
}

// The action charges under its key, and then runs another flow whose own call
// was refused for good: the charge was not.
func TestPermanentFailureOfAnotherRun(t *testing.T) {
	receipt := workflow.Define("receipt", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "mail", rvAct{"mail", func(context.Context, string) (string, error) {
			return "", workflow.Permanent(errors.New("bad address"))
		}}, "x")
	})
	charges := map[string]bool{} // the provider dedupes by the key
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "pay", rvAct{"pay", func(c context.Context, _ string) (string, error) {
			k, _ := workflow.CallKey(c)
			charges[k] = true
			return workflow.RunInline(c, receipt, "x")
		}}, "x")
	})
	st := journal.NewMemoryJournal()
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
	v, _ := st.View(bg, "r")
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("pay#0"))
	if v.Records[0].Definite || len(charges) != 1 {
		t.Fatalf("one order was charged %d times: %v", len(charges), charges)
	}
}

// A person deletes a run's folder to start over, while another process keeps
// the old records in memory.
func TestADeletedRunIsNotServedFromMemory(t *testing.T) {
	dir := t.TempDir()
	sig := workflow.NewSignal[string]("go")
	price := "old price"
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		p, err := workflow.Do(ctx, "price", rvAct{"price", func(context.Context, string) (string, error) { return price, nil }}, "x")
		if err != nil {
			return "", err
		}
		_, err = workflow.Wait(ctx, "ok", sig)
		return p, err
	}, workflow.Accepts(sig))
	server := filestore.Dir(dir)
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(server), workflow.RunIDOf("r"))
	if err := os.RemoveAll(dir + "/r"); err != nil {
		t.Fatal(err)
	}
	price = "new price"
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("r")) // another process
	out, err := workflow.RunInline(bg, fl, "x", workflow.Store(server), workflow.RunIDOf("r"), answerYes)
	if err != nil || out != "new price" {
		t.Fatalf("the run ends with a result of the deleted run: %q %v", out, err)
	}
}

// shortHash is a key service that hashes short messages only.
type shortHash struct {
	workflow.Codec
}

func (c *shortHash) Name() string      { return "h" }
func (c *shortHash) KeyHashID() string { return "k" }
func (c *shortHash) KeyHash(_ context.Context, id string, b []byte) ([]byte, error) {
	if len(b) > 12 {
		return nil, errors.New("the message is too long")
	}
	m := hmac.New(sha256.New, []byte(id))
	m.Write(b)
	return m.Sum(nil), nil
}

// A Spawn that failed before it started anything counts none of its items.
func TestSpawnAfterAFailedSpawn(t *testing.T) {
	c := &shortHash{Codec: codec.JSON()}
	sig := workflow.NewSignal[string]("go")
	charges := map[string]bool{}
	kid := workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", rvAct{"charge", func(c context.Context, _ string) (string, error) {
			k, _ := workflow.CallKey(c)
			charges[k] = true
			return "ok", nil
		}}, in); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "w", sig)
	}, workflow.Accepts(sig))
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Spawn(ctx, "kids", kid, []string{"card 1", "card 2"}); err == nil {
			t.Error("the whole list was taken")
		}
		g, err := workflow.Spawn(ctx, "kids", kid, []string{"card 1"})
		if err != nil {
			return "", err
		}
		_, err = workflow.Wait(ctx, "done", g.Done())
		return "", err
	})
	st := journal.WithCodec(journal.NewMemoryJournal(), c)
	for range 2 {
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
	}
	if len(charges) != 1 {
		t.Fatalf("one card was charged %d times: %v", len(charges), charges)
	}
}

// A panic in a deferred function fails the run, also when the body had already
// handed over to its next generation, or parked.
func TestPanicInADeferAfterTheBody(t *testing.T) {
	self := workflow.Ref[int, string]("f")
	sig := workflow.NewSignal[string]("go")
	for name, leave := range map[string]func(ctx workflow.Ctx) error{
		"continued": func(ctx workflow.Ctx) error { return self.ContinueAsNew(ctx, 1) },
		"parked":    func(ctx workflow.Ctx) error { _, err := workflow.Wait(ctx, "w", sig); return err },
	} {
		t.Run(name, func(t *testing.T) {
			fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (string, error) {
				if n == 1 {
					return "second", nil
				}
				defer func() { panic("lost") }()
				return "", leave(ctx)
			}, workflow.Accepts(sig))
			out, err := workflow.RunInline(bg, fl, 0)
			var re *workflow.RunError
			if !errors.As(err, &re) || re.Status != workflow.StatusFailed || !strings.Contains(err.Error(), "lost") {
				t.Fatalf("%q %v", out, err)
			}
		})
	}
}

// An interceptor that tries the body again never enters a flow's body twice in
// one pass: the second entry would make every Do again at the next position,
// under a second key, and charge twice.
func TestInterceptorThatRetriesTheBody(t *testing.T) {
	again := func(ctx context.Context, _ workflow.CallInfo, next func(context.Context) error) error {
		if next(ctx) == nil {
			return nil
		}
		return next(ctx)
	}
	var keys []string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", rvAct{"charge", func(c context.Context, in string) (string, error) {
			k, _ := workflow.CallKey(c)
			keys = append(keys, k)
			return in, nil
		}}, "x"); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", rvAct{"ship", func(context.Context, string) (string, error) { return "", workflow.Permanent(errors.New("no courier")) }}, "x")
	})
	_, err := workflow.RunInline(bg, fl, "x", workflow.Intercept(again))
	if len(keys) != 1 || !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("the body ran again: charged under %q, %v", keys, err)
	}
}

// A dry run never runs a plain job's body for real: the body has no dry form.
func TestDryRunOfAPlainJob(t *testing.T) {
	charged := 0
	fl := workflow.Define("charge-card", func(ctx workflow.Ctx, in string) (string, error) {
		if _, ok := workflow.CallKey(ctx); !ok {
			return "", errors.New("no key")
		}
		charged++
		return "charged", nil
	})
	out, err := workflow.RunInline(bg, fl, "x", workflow.DryRun())
	if charged != 0 || !errors.Is(err, workflow.ErrNoDryRun) {
		t.Fatalf("a rehearsal charged the card: %q %v, charged %d", out, err, charged)
	}
}

// A panicking Observer still gives the run back: the next RunInline of it is
// not told that a pass of this process holds it.
func TestObserverThatPanics(t *testing.T) {
	st := journal.NewMemoryJournal()
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
	func() {
		defer func() { _ = recover() }()
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("order-42"), workflow.Observe(func(o workflow.Observed) {
			if o.Status == workflow.StatusRunning {
				panic("observer bug")
			}
		}))
		t.Fatal("the observer's panic was swallowed")
	}()
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("order-42")); err != nil || out != "x" {
		t.Fatalf("the run stays held: %q %v", out, err)
	}
}

// A panicking Observer on a saved call never fails the run: the panic goes up
// to the host, the run is given back, and the next pass finds the call done.
func TestObserverThatPanicsOnARecord(t *testing.T) {
	st := journal.NewMemoryJournal()
	charges := 0
	fl := workflow.Define("checkout", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) { charges++; return "paid", nil }}, in)
	})
	var got any
	func() {
		defer func() { got = recover() }()
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("order-42"), workflow.Observe(func(o workflow.Observed) {
			if o.Record.Status == journal.StatusDone {
				panic("observer bug")
			}
		}))
	}()
	if got != "observer bug" {
		t.Fatalf("the host never saw its observer's panic: %v", got)
	}
	if v, _ := st.View(bg, "order-42"); v.Status == workflow.StatusFailed {
		t.Fatalf("the observer's panic failed the run: %+v", v.Err)
	}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("order-42")); err != nil || out != "paid" || charges != 1 {
		t.Fatalf("%q %v, charged %d times", out, err, charges)
	}
}
