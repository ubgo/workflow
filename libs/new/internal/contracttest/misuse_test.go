package contracttest

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

var bg = context.Background()

func one(context.Context) (int, error) { return 1, nil }

type wrapped struct{ workflow.Ctx }

type overrides struct{ workflow.Ctx }

func (overrides) Done() <-chan struct{} { return make(chan struct{}) }

// Every misuse fails the run, whatever the body does with the returned error,
// and names what went wrong. Each case runs many times: none is a matter of
// luck.
func TestMisuseFailsTheRunEveryTime(t *testing.T) {
	sig, other := workflow.NewSignal[string]("s"), workflow.NewSignal[int]("s")
	child := workflow.Define("child", func(workflow.Ctx, int) (int, error) { return 1, nil })
	var kept workflow.Ctx
	cases := []struct {
		name string
		says string
		body func(ctx workflow.Ctx) error
	}{
		{"an outer Ctx captured inside a call", "inside another call", func(ctx workflow.Ctx) error {
			_, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { return workflow.Run(ctx, "b", one) })
			return err
		}},
		{"a raw goroutine", "a goroutine the pass did not start", func(ctx workflow.Ctx) error {
			ch := make(chan error)
			go func() { _, err := workflow.Run(ctx, "a", one); ch <- err }()
			return <-ch
		}},
		{"a branch that uses its parent's Ctx", "a goroutine the pass did not start", func(ctx workflow.Ctx) error {
			_, err := workflow.Go(ctx, func(workflow.Ctx) (int, error) { return workflow.Run(ctx, "a", one) }).Get(ctx)
			return err
		}},
		{"a Run id used twice", "used twice", func(ctx workflow.Ctx) error {
			_, _ = workflow.Run(ctx, "a", one)
			_, err := workflow.Run(ctx, "a", one)
			return err
		}},
		{"a branch id used twice", "used twice", func(ctx workflow.Ctx) error {
			a := workflow.Go(ctx, func(c workflow.Ctx) (string, error) { return workflow.Do(c, "x", echoAct[string]("e"), "1") })
			b := workflow.Go(ctx, func(c workflow.Ctx) (string, error) { return workflow.Do(c, "x", echoAct[string]("e"), "2") })
			_, _ = a.Get(ctx)
			_, err := b.Get(ctx)
			return err
		}},
		{"a bad id", "use letters", func(ctx workflow.Ctx) error { _, err := workflow.Run(ctx, "a#0/x", one); return err }},
		{"a sleep in a branch", "inside a Go branch", inBranch(func(ctx workflow.Ctx) error { return workflow.Sleep(ctx, "z", 1) })},
		{"a wait in a branch", "inside a Go branch", inBranch(func(ctx workflow.Ctx) error { _, err := workflow.Wait(ctx, "w", sig); return err })},
		{"a child in a branch", "inside a Go branch", inBranch(func(ctx workflow.Ctx) error { _, err := workflow.Call(ctx, "c", child, 1); return err })},
		{"a Spawn in a branch", "inside a Go branch", inBranch(func(ctx workflow.Ctx) error { _, err := workflow.Spawn(ctx, "c", child, []int{1}); return err })},
		{"a branch in a branch", "inside a Go branch", inBranch(func(ctx workflow.Ctx) error {
			_, err := workflow.Go(ctx, func(workflow.Ctx) (int, error) { return 0, nil }).Get(ctx)
			return err
		})},
		{"a signal read as another type", "read as int and accepted as string", func(ctx workflow.Ctx) error {
			_, err := workflow.Wait(ctx, "w", other)
			return err
		}},
		{"a Call in a queue with a long name", "the limit is 128", func(ctx workflow.Ctx) error {
			_, err := workflow.Call(ctx, "c", child, 1, workflow.Queue(strings.Repeat("q", 129)))
			return err
		}},
		{"a Spawn in a queue with a zero byte", "has a zero byte", func(ctx workflow.Ctx) error {
			_, err := workflow.Spawn(ctx, "c", child, []int{1}, workflow.Queue("a\x00b"))
			return err
		}},
		{"a Select with one signal twice", "two cases on signal s", func(ctx workflow.Ctx) error {
			on := workflow.On(sig, func(workflow.Ctx, string) (int, error) { return 0, nil })
			_, err := workflow.Select(ctx, "s", on, on)
			return err
		}},
		{"a Select with no signal", "waits for no signal", func(ctx workflow.Ctx) error { _, err := workflow.Select[int](ctx, "s"); return err }},
		{"Ended without ReportEach", "without ReportEach", func(ctx workflow.Ctx) error {
			g, err := workflow.Spawn(ctx, "c", child, []int{1})
			if err == nil {
				_, err = workflow.Wait(ctx, "w", g.Ended())
			}
			return err
		}},
		{"an input that does not encode", "does not encode", func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "a", plainAct("act", func(context.Context, chan int) (int, error) { return 0, nil }), make(chan int))
			return err
		}},
		{"a string that is not UTF-8", "not valid UTF-8", func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "a", echoAct[string]("e"), "a\xff")
			return err
		}},
		{"a wrapper that replaces Done", "replaces its Done", func(ctx workflow.Ctx) error { _, err := workflow.Run(overrides{ctx}, "a", one); return err }},
		{"Start in a flow's body", "not a saved call", func(ctx workflow.Ctx) error {
			_, _ = workflow.Run(ctx, "a", one)
			_, err := child.Start(ctx, newHost(), 1)
			return err
		}},
		{"Info in a body", "Info with a flow's Ctx", func(ctx workflow.Ctx) error {
			_, err := child.Attach(newHost(), workflow.RunRef{ID: "r"}).Info(ctx)
			return err
		}},
		{"a call after a job's Start", "belongs to a plain job", func(ctx workflow.Ctx) error {
			if _, err := child.Start(ctx, newHost(), 1); err != nil {
				return err
			}
			_, err := workflow.Run(ctx, "a", one)
			return err
		}},
		{"a call after a body read CallKey", "belongs to a plain job", func(ctx workflow.Ctx) error {
			_, _ = workflow.CallKey(ctx)
			_, err := workflow.Run(ctx, "a", one)
			return err
		}},
		{"CallKey after a call", "CallKey in a flow's body", func(ctx workflow.Ctx) error {
			_, _ = workflow.Run(ctx, "a", one)
			_, _ = workflow.CallKey(ctx)
			return nil
		}},
		{"Compensating a call not made", "has not made", func(ctx workflow.Ctx) error {
			_, err := workflow.Run(workflow.Compensating(ctx, workflow.CallRef{}), "a", one)
			return err
		}},
		{"Compensating a Spawn", "names c#0, a Spawn", func(ctx workflow.Ctx) error {
			_, _ = workflow.Spawn(ctx, "c", child, []int{1})
			kids, _ := workflow.LastCall(ctx)
			_, err := workflow.Run(workflow.Compensating(ctx, kids), "back", one)
			return err
		}},
		{"Compensating a compensation", "which itself undoes a#0", func(ctx workflow.Ctx) error {
			_, _ = workflow.Run(ctx, "a", one)
			a, _ := workflow.LastCall(ctx)
			_, _ = workflow.Run(workflow.Compensating(ctx, a), "back", one)
			back, _ := workflow.LastCall(ctx)
			_, err := workflow.Run(workflow.Compensating(ctx, back), "again", one)
			return err
		}},
		{"ContinueAsNew of another flow", "ContinueAsNew of flow child", func(ctx workflow.Ctx) error { return child.ContinueAsNew(ctx, 1) }},
		{"a Ref never defined", "never defined", func(ctx workflow.Ctx) error {
			var none workflow.Flow[int, int]
			_, err := workflow.Call(ctx, "c", none, 1)
			return err
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			for range 25 {
				fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
					_ = c.body(ctx) // the mistake is not reported: the run fails all the same
					return 1, nil
				}, workflow.Accepts(sig))
				_, err := workflow.RunInline(bg, fl, 0, workflow.Clock(clock.NewFake(time.Unix(0, 0))), workflow.Grace(50*time.Millisecond))
				if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), c.says) {
					t.Fatalf("got %v, want misuse that says %q", err, c.says)
				}
			}
		})
	}

	t.Run("a Ctx used after its pass", func(t *testing.T) {
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { kept = ctx; return 1, nil })
		if _, err := workflow.RunInline(bg, fl, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := workflow.Run(kept, "a", one); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "after its pass ended") {
			t.Fatal(err)
		}
		if _, err := child.Start(kept, newHost(), 1); !errors.Is(err, workflow.ErrMisuse) {
			t.Fatalf("a start with a dead Ctx: %v", err)
		}
	})
	t.Run("a nil Ctx", func(t *testing.T) {
		for _, ctx := range []workflow.Ctx{nil, wrapped{}} {
			if _, err := workflow.Run(ctx, "a", one); !errors.Is(err, workflow.ErrMisuse) {
				t.Fatal(err)
			}
			if _, err := workflow.Do(ctx, "a", echoAct[string]("e"), ""); !errors.Is(err, workflow.ErrMisuse) {
				t.Fatal(err)
			}
			if i := workflow.Info(ctx); i.Flow != "" {
				t.Fatal(i)
			}
		}
	})
}

func inBranch(fn func(workflow.Ctx) error) func(workflow.Ctx) error {
	return func(ctx workflow.Ctx) error {
		_, err := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) { return 0, fn(ctx) }).Get(ctx)
		return err
	}
}

func TestUnknownSignalIsNamed(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (string, error) {
		return workflow.Wait(ctx, "w", workflow.NewSignal[string]("s"))
	})
	if _, err := workflow.RunInline(bg, fl, 0); err == nil || !strings.Contains(err.Error(), "does not accept this signal: s") {
		t.Fatal(err)
	}
}

// A context derived from a Ctx cannot make calls; WithValues keeps its values,
// and a struct around a Ctx keeps its own.
func TestValuesReachCalls(t *testing.T) {
	type key struct{}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (string, error) {
		c, cancel := context.WithCancel(context.WithValue(ctx, key{}, "span"))
		cancel() // only the values are taken
		v := workflow.WithValues(ctx, c)
		return workflow.Run(wrapped{v}, "a", func(ctx context.Context) (string, error) {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			if _, ok := workflow.CallKey(ctx); !ok {
				return "", errors.New("no CallKey")
			}
			return ctx.Value(key{}).(string), nil
		})
	})
	if out, err := workflow.RunInline(bg, fl, 0); err != nil || out != "span" {
		t.Fatal(out, err)
	}
}

// A body stuck on plain Go after a fault is abandoned, and what it does later
// changes nothing.
func TestStuckBodyIsAbandoned(t *testing.T) {
	release, wrote := make(chan struct{}), make(chan error, 1)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) { return 0, workflow.Sleep(ctx, "z", 1) }) // the fault
		<-release
		go func() { _, err := workflow.Run(ctx, "late", one); wrote <- err }()
		return 1, nil
	})
	start := time.Now()
	_, err := workflow.RunInline(bg, fl, 0, workflow.Grace(50*time.Millisecond))
	if !errors.Is(err, workflow.ErrMisuse) || time.Since(start) > 3*time.Second {
		t.Fatalf("%v after %v", err, time.Since(start))
	}
	close(release)
	if err := <-wrote; !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("a write after the pass: %v", err)
	}
}

// A branch blocked on the body through plain Go does not hold a parked run,
// and its finished calls do not run again.
func TestParkedBodyLeavesABlockedBranch(t *testing.T) {
	sig := workflow.NewSignal[string]("item")
	var mu sync.Mutex
	uses := map[string]int{}
	fl := workflow.Define("pipe", func(ctx workflow.Ctx, _ int) (int, error) {
		items := make(chan string, 2)
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			n := 0
			for it := range items {
				if _, err := workflow.Run(ctx, "use-"+it, func(context.Context) (int, error) {
					mu.Lock()
					defer mu.Unlock()
					uses[it]++
					return 0, nil
				}); err != nil {
					return 0, err
				}
				n++
			}
			return n, nil
		})
		for range 2 {
			it, err := workflow.Wait(ctx, "next", sig)
			if err != nil {
				return 0, err
			}
			items <- it
		}
		close(items)
		return b.Get(ctx)
	}, workflow.Accepts(sig))
	next := []string{`"a"`, `"b"`}
	out, err := workflow.RunInline(bg, fl, 0, workflow.Grace(30*time.Millisecond), workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
		a := next[0]
		next = next[1:]
		return []byte(a), nil
	}))
	if err != nil || out != 2 || uses["a"] != 1 || uses["b"] != 1 {
		t.Fatal(out, err, uses)
	}
}

// A branch that is only slow is left behind when the body parks, and its saved
// calls, not reached this time, do not stop the run as changed.
func TestParkedBodyLeavesASlowBranch(t *testing.T) {
	sig := workflow.NewSignal[string]("s")
	var passes atomic.Int32
	parked := make(chan struct{})
	st := journal.NewMemoryJournal()
	fl := workflow.Define("slow", func(ctx workflow.Ctx, _ int) (int, error) {
		n := passes.Add(1)
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			if n == 2 {
				<-parked // busy for longer than its pass waits
			}
			return workflow.Run(ctx, "side", one)
		})
		if _, err := workflow.Wait(ctx, "w", sig); err != nil {
			return 0, err
		}
		return b.Get(ctx)
	}, workflow.Accepts(sig))
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r"), workflow.Grace(40 * time.Millisecond)}
	for range 2 {
		if _, err := workflow.RunInline(bg, fl, 0, opts...); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(err)
		}
	}
	close(parked)
	if _, err := st.Deliver(bg, "r", journal.Record{ID: "s", Output: []byte(`"x"`)}); err != nil {
		t.Fatal(err)
	}
	if out, err := workflow.RunInline(bg, fl, 0, opts...); err != nil || out != 1 {
		t.Fatal(out, err)
	}
}

// Without the goroutine check, as in production, misuse never swaps results:
// distinct ids stay apart, and a repeated one still fails the run.
func TestMisuseWithoutTheGoroutineCheck(t *testing.T) {
	for i := range 100 {
		same := i%2 == 0
		fl := workflow.Define("raw", func(ctx workflow.Ctx, _ int) (int, error) {
			var out [2]int
			var wg sync.WaitGroup
			for n := range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					id := "a"
					if n == 1 && !same {
						id = "b"
					}
					out[n], _ = workflow.Run(ctx, id, func(context.Context) (int, error) { return n + 1, nil })
				}()
			}
			wg.Wait()
			return out[0]*10 + out[1], nil
		})
		st := journal.NewMemoryJournal()
		b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "raw", Version: 1, Input: []byte("0"), KeyHash: "sha256"})
		if err != nil {
			t.Fatal(err)
		}
		res := fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Grace: 50 * time.Millisecond})
		misused := errors.Is(res.Err, workflow.ErrMisuse)
		if same && !misused || !misused && string(res.Output) != "12" {
			t.Fatalf("same id %v: %s %s %v", same, res.End, res.Output, res.Err)
		}
	}
}

// A cancelled pass waits for its call in flight, does not save its error as
// the call's, and gives a run held by a blocked goroutine back.
func TestCancelledPass(t *testing.T) {
	st := journal.NewMemoryJournal()
	ctx, cancel := context.WithCancel(bg)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "load", func(ctx context.Context) (int, error) {
			cancel()
			<-ctx.Done()
			return 0, ctx.Err()
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 5}))
	})
	if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(st), workflow.RunIDOf("r")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	v, err := st.View(bg, "r")
	if err != nil || v.Records[0].Status != journal.StatusRunning || v.Status != journal.RunQueued || v.DueAt.After(time.Now()) {
		t.Fatalf("%+v %v", v, err)
	}
	ctx, cancel = context.WithCancel(bg)
	stuck := workflow.Define("g", func(workflow.Ctx, int) (int, error) { cancel(); select {} })
	if _, err := workflow.RunInline(ctx, stuck, 0, workflow.Grace(30*time.Millisecond), workflow.Store(st), workflow.RunIDOf("stuck")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if v, err := st.View(bg, "stuck"); err != nil || v.Status != journal.RunQueued {
		t.Fatalf("the run of the blocked goroutine is %s, %v", v.Status, err)
	}
}

// A new call that waits for a saved one while the only branch that could reach
// it is blocked for good stops the run instead of holding it for ever.
func TestStallStopsTheRun(t *testing.T) {
	st := journal.NewMemoryJournal()
	sig := workflow.NewSignal[string]("s")
	var blocked atomic.Bool // the abandoned branch still reads it
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		gate := make(chan struct{})
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			if blocked.Load() {
				<-gate // fed by the body, which waits on its new call below
			}
			return workflow.Run(ctx, "side", one)
		})
		if blocked.Load() {
			if _, err := workflow.Run(ctx, "new", one); err != nil {
				return 0, err
			}
		}
		close(gate)
		if _, err := b.Get(ctx); err != nil {
			return 0, err
		}
		_, err := workflow.Wait(ctx, "w", sig)
		return 1, err
	}, workflow.Accepts(sig))
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r"), workflow.Grace(60 * time.Millisecond)}
	if _, err := workflow.RunInline(bg, fl, 0, opts...); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	blocked.Store(true)
	if _, err := workflow.RunInline(bg, fl, 0, opts...); !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), "side#0") {
		t.Fatal(err)
	}
	blocked.Store(false)
	if _, err := st.Deliver(bg, "r", journal.Record{ID: "s", Output: []byte(`"x"`)}); err != nil {
		t.Fatal(err)
	}
	if out, err := workflow.RunInline(bg, fl, 0, opts...); err != nil || out != 1 {
		t.Fatal(out, err)
	}
}

// failing is a store whose writes fail when asked to.
type failing struct {
	journal.InlineStore
	puts, failAt int
}

func (f *failing) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	if f.puts++; f.puts == f.failAt {
		return errors.New("connection reset")
	}
	return f.InlineStore.Put(ctx, run, l, recs...)
}

// A store that fails is not the flow's failure: nothing is settled, no try is
// counted, and the run finishes when the store is back.
func TestStoreFailureIsNotTheFlows(t *testing.T) {
	ran := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { ran++; return 0, nil }); err != nil {
			return 0, err
		}
		return workflow.Run(ctx, "b", one)
	})
	st := &failing{InlineStore: journal.NewMemoryJournal(), failAt: 3} // b's running record
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
	if _, err := workflow.RunInline(bg, fl, 0, opts...); err == nil || !strings.Contains(err.Error(), "connection reset") {
		t.Fatal(err)
	}
	if v, _ := st.View(bg, "r"); v.Status.Stopped() || v.BodyTries != 0 {
		t.Fatalf("settled %s", v.Status)
	}
	if out, err := workflow.RunInline(bg, fl, 0, opts...); err != nil || out != 1 || ran != 1 {
		t.Fatal(out, err, ran)
	}
}

func TestHistoryLimit(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		for range 10 {
			if _, err := workflow.Do(ctx, "a", echoAct[string]("e"), "x"); err != nil {
				return 0, err
			}
		}
		return 1, nil
	})
	for name, limits := range map[string]journal.Limits{"records": {Records: 5}, "bytes": {Bytes: 10}} {
		st := journal.NewMemoryJournal()
		b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte("0"), KeyHash: "sha256"})
		if err != nil {
			t.Fatal(err)
		}
		res := fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Limits: limits})
		if res.End != journal.PassFailed || !strings.Contains(res.Err.Error(), "Spawn") {
			t.Errorf("%s: %s %v", name, res.End, res.Err)
		}
	}
}
