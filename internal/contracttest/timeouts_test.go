package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// A branch that computes for longer than the grace, while the body waits to
// make a new call, stops a run whose code did not change (design 4.8). The
// error names that cause and what to do, and with a longer grace the run goes
// on and nothing runs twice.
func TestALongComputationIsNamed(t *testing.T) {
	st, ran := journal.NewMemoryJournal(), map[string]int{}
	piece := func(id string) func(context.Context) (string, error) {
		return func(context.Context) (string, error) { ran[id]++; return id, nil }
	}
	paid := workflow.NewSignal[string]("paid")
	computes := false
	computed := make(chan struct{})
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			if _, err := workflow.Run(ctx, "a1", piece("a1")); err != nil {
				return "", err
			}
			if computes {
				<-computed // stands for plain Go that computes
			}
			return workflow.Run(ctx, "a2", piece("a2"))
		})
		if !computes { // the first time, both calls are saved before the wait
			if _, err := b.Get(ctx); err != nil {
				return "", err
			}
		}
		if _, err := workflow.Wait(ctx, "w", paid); err != nil {
			return "", err
		}
		return workflow.Run(ctx, "new", piece("new"))
	}, workflow.Accepts(paid))
	run := func(grace time.Duration, answer func(context.Context, workflow.Waiting) ([]byte, error)) (string, error) {
		return workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Grace(grace), workflow.Answers(answer))
	}
	if _, err := run(time.Second, func(context.Context, workflow.Waiting) ([]byte, error) { return nil, workflow.ErrWaiting }); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	computes = true
	yes := func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"y"`), nil }
	_, err := run(30*time.Millisecond, yes)
	if !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), "a2#0 was not reached") || !strings.Contains(err.Error(), "raise the grace and run it again, and for later runs put the long computation inside a Run, in a new version") {
		t.Fatalf("%v", err)
	}
	close(computed) // only now: it took longer than the grace
	if out, err := run(10*time.Second, yes); out != "new" || err != nil || ran["a1"] != 1 || ran["a2"] != 1 || ran["new"] != 1 {
		t.Fatalf("%q %v, ran %v", out, err, ran)
	}
}

type funcAct struct {
	name string
	fn   func(context.Context, string) (string, error)
}

func (a funcAct) Name() string                                     { return a.name }
func (a funcAct) Keyed() bool                                      { return true }
func (a funcAct) Run(c context.Context, in string) (string, error) { return a.fn(c, in) }

var startOf2026 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// Under RunInline a Call's Timeout or the run's Timeout does not reach a grandchild (and the run's Timeout races with a sleeping child).
func TestATimeoutReachesAGrandchild(t *testing.T) {
	charged := false
	grand := workflow.Define("grand", func(ctx workflow.Ctx, in string) (string, error) {
		if err := workflow.Sleep(ctx, "z", 24*time.Hour); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "charge", funcAct{"charge", func(context.Context, string) (string, error) { charged = true; return "", nil }}, in)
	})
	child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "g", grand, in) })
	fl := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "c", child, in, workflow.Timeout(time.Hour))
		if !errors.Is(err, workflow.ErrTimeout) {
			return "", fmt.Errorf("got %v", err)
		}
		return "gave up", nil
	})
	ck := clock.NewFake(startOf2026)
	out, err := workflow.RunInline(bg, fl, "x", workflow.Clock(ck))
	t.Log(out, err, ck.Now().Sub(startOf2026))
	if charged {
		t.Fatalf("the Call timed out after 1h, and its grandchild charged after %v", ck.Now().Sub(startOf2026))
	}
}

func TestAParentsTimeoutEndsASleepingChild(t *testing.T) {
	n := 0
	for range 50 {
		child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) {
			if err := workflow.Sleep(ctx, "z", 24*time.Hour); err != nil {
				return "", err
			}
			return workflow.Do(ctx, "charge", funcAct{"charge", func(context.Context, string) (string, error) { n++; return "", nil }}, in)
		})
		fl := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "c", child, in) }, workflow.Timeout(time.Hour))
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Clock(clock.NewFake(startOf2026)))
	}
	if n > 0 {
		t.Fatalf("the run's Timeout is 1h, and its child charged after 24h in %d of 50 runs", n)
	}
}

// A call with a Timeout is not waited for when the caller's ctx reaches its deadline.
func TestACallIsWaitedForPastTheCallersDeadline(t *testing.T) {
	const grace = 10 * time.Millisecond
	for _, d := range []time.Duration{0, time.Hour} {
		var running atomic.Bool
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Do(ctx, "load", funcAct{"load", func(c context.Context, _ string) (string, error) {
				running.Store(true)
				<-c.Done()
				outlast(grace) // it goes on for longer than the pass waits for a branch
				running.Store(false)
				return "ok", errors.New("x")
			}}, "x", workflow.Timeout(d))
		})
		ctx, c := context.WithTimeout(bg, 50*time.Millisecond)
		_, err := workflow.RunInline(ctx, fl, "x", workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r"), workflow.Grace(grace))
		c()
		if running.Load() {
			t.Errorf("Timeout(%v): the run was given back (%v) while its call was still running", d, err)
		}
	}
}

// A backoff is not waited for when the run's Timeout comes first.
func TestATimeoutThatComesBeforeTheNextTry(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, errors.New("x") }, workflow.Retry(workflow.RetryPolicy{Attempts: 9, Initial: 10 * time.Second}))
	}, workflow.Timeout(50*time.Millisecond))
	_, err := workflow.RunInline(bg, fl, 1, workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r"))
	if errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("a backoff is always waited for, and the run's Timeout is 50ms away: %v", err)
	}
}

// A detached child outlives its parent's Timeout, and is not waited for past it.
func TestADetachedChildOutlivesTheTimeout(t *testing.T) {
	for _, own := range []bool{true, false} { // the run's Timeout, or the Call's
		st, ck := journal.NewMemoryJournal(), clock.NewFake(startOf2026)
		child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) { return in, workflow.Sleep(ctx, "z", 24*time.Hour) })
		callOpts, flowOpts := []workflow.ChildOption{workflow.Detach()}, []workflow.DefineOption{}
		if own {
			flowOpts = append(flowOpts, workflow.Timeout(time.Hour))
		} else {
			callOpts = append(callOpts, workflow.Timeout(time.Hour))
		}
		fl := workflow.Define("p", func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Call(ctx, "c", child, in, callOpts...)
		}, flowOpts...)
		_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("p"), workflow.Clock(ck))
		if !errors.Is(err, workflow.ErrTimeout) {
			t.Fatal(err)
		}
		if passed := ck.Now().Sub(startOf2026); passed != time.Hour {
			t.Errorf("own %v: the parent took %v to time out", own, passed)
		}
		v, _ := st.View(bg, "p")
		if c, _ := st.View(bg, v.Children[0].Run); c.Status != journal.RunWaiting {
			t.Errorf("own %v: the detached child is %s", own, c.Status)
		}
	}
}

// A grandchild's call in flight is stopped when the Call above it times out.
func TestADeadlineReachesACallInFlight(t *testing.T) {
	grand := workflow.Define("grand", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "slow", func(c context.Context) (int, error) {
			select {
			case <-c.Done():
				return 0, c.Err()
			case <-time.After(20 * time.Second):
				return 1, nil
			}
		})
	})
	child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "g", grand, 1) })
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Call(ctx, "c", child, 1, workflow.Timeout(50*time.Millisecond))
	})
	st, start := journal.NewMemoryJournal(), time.Now()
	_, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("p"))
	if !errors.Is(err, workflow.ErrTimeout) || time.Since(start) > 10*time.Second {
		t.Fatalf("%v after %v", err, time.Since(start))
	}
	v, _ := st.View(bg, "p")
	if c, _ := st.View(bg, v.Children[0].Run); c.Status != journal.RunCancelled {
		t.Fatalf("the child is %s", c.Status)
	}
}

// A detached child's call in flight at its parent's deadline runs to its end.
func TestADetachedCallInFlightRunsToItsEnd(t *testing.T) {
	for _, own := range []bool{true, false} { // the run's Timeout, or the Call's
		st, finished, late := journal.NewMemoryJournal(), false, make(chan struct{})
		child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "slow", func(c context.Context) (int, error) {
				select {
				case <-c.Done():
					return 0, c.Err()
				case <-late:
					finished = true
					return 1, nil
				}
			})
		})
		callOpts, flowOpts := []workflow.ChildOption{workflow.Detach()}, []workflow.DefineOption{}
		if own {
			flowOpts = append(flowOpts, workflow.Timeout(50*time.Millisecond))
		} else {
			callOpts = append(callOpts, workflow.Timeout(50*time.Millisecond))
		}
		fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) {
			// A call beside it with the same Timeout, begun first, is cut when that has passed.
			workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
				return workflow.Run(ctx, "beside", func(c context.Context) (int, error) { <-c.Done(); close(late); return 0, c.Err() }, workflow.Timeout(50*time.Millisecond))
			})
			return workflow.Call(ctx, "c", child, 1, callOpts...)
		}, flowOpts...)
		if _, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("p")); !own && !errors.Is(err, workflow.ErrTimeout) || !finished { // a body that made all its calls ends done, even past the run's own deadline
			t.Errorf("own %v: the detached child's call finished: %v; the parent: %v", own, finished, err)
		}
		v, _ := st.View(bg, "p")
		if c, _ := st.View(bg, v.Children[0].Run); c.Status != journal.RunDone {
			t.Errorf("own %v: the detached child is %s", own, c.Status)
		}
	}
}

func TestAJobsTimeoutThatComesBeforeItsNextTry(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fl := workflow.Define("job", func(ctx workflow.Ctx, _ int) (int, error) { return 0, errors.New("x") },
		workflow.JobRetry(workflow.RetryPolicy{Attempts: 5, Initial: 2 * time.Hour}), workflow.Timeout(time.Hour))
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	_, err := workflow.RunInline(ctx, fl, 1, workflow.Clock(clock.NewFake(start)))
	if !errors.Is(err, workflow.ErrTimeout) {
		t.Fatalf("a one hour Timeout, the next try in two: %v", err)
	}
}

// A detached job's next try comes after the deadline its parent leaves it.
func TestADetachedJobsNextTryAfterItsDeadline(t *testing.T) {
	job := workflow.Define("job", func(workflow.Ctx, int) (int, error) { return 0, errors.New("x") },
		workflow.JobRetry(workflow.RetryPolicy{Attempts: 5, Initial: 2 * time.Hour}))
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "c", job, 1) }, workflow.Timeout(time.Hour))
	ctx, stop := context.WithTimeout(bg, 5*time.Second)
	defer stop()
	if _, err := workflow.RunInline(ctx, fl, 1, workflow.Clock(clock.NewFake(startOf2026))); !errors.Is(err, workflow.ErrTimeout) || ctx.Err() != nil {
		t.Fatalf("a parent's one hour Timeout, its child's next try in two: %v", err)
	}
}
