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
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/journal"
)

// A branch that computes for longer than the grace, while the body waits to
// make a new call, stops a run whose code did not change. The error names that
// cause and what to do, and with a longer grace the run goes on and nothing
// runs twice.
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
	if _, err := run(time.Second, func(context.Context, workflow.Waiting) ([]byte, error) {
		return nil, workflow.ErrWaiting
	}); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	computes = true
	yes := func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"y"`), nil }
	_, err := run(30*time.Millisecond, yes)
	if !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), "a2#0 was not reached") ||
		!strings.Contains(err.Error(), "raise the grace and run it again, and for later runs put the long computation inside a Run, in a new version") {
		t.Fatalf("%v", err)
	}
	close(computed) // only now: it took longer than the grace
	if out, err := run(10*time.Second, yes); out != "new" || err != nil || ran["a1"] != 1 || ran["a2"] != 1 || ran["new"] != 1 {
		t.Fatalf("%q %v, ran %v", out, err, ran)
	}
}

var startOf2026 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// Under RunInline a Call's Timeout ends the child it started and what that child started.
func TestATimeoutReachesAGrandchild(t *testing.T) {
	charged := false
	grand := workflow.Define("grand", func(ctx workflow.Ctx, in string) (string, error) {
		if err := workflow.Sleep(ctx, "z", 24*time.Hour); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) { charged = true; return "", nil }), in)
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
	st := journal.NewMemoryJournal()
	out, err := workflow.RunInline(bg, fl, "x", workflow.Clock(ck), workflow.Store(st), workflow.RunIDOf("r"))
	if passed := ck.Now().Sub(startOf2026); out != "gave up" || err != nil || passed != time.Hour {
		t.Errorf("the run ended %q, %v after %v", out, err, passed)
	}
	for id, below := workflow.RunID("r"), 0; below < 2; below++ {
		v, err := st.View(bg, id)
		if err != nil || len(v.Children) != 1 {
			t.Fatalf("run %s has %d children, %v", id, len(v.Children), err)
		}
		id = v.Children[0].Run
		if v, err = st.View(bg, id); err != nil || v.Status != journal.RunCancelled {
			t.Errorf("%s is %s, %v", v.Flow, v.Status, err)
		}
	}
	if charged {
		t.Fatalf("the Call timed out after 1h, and its grandchild charged after %v", ck.Now().Sub(startOf2026))
	}
}

// The run's own Timeout ends a child that sleeps, every time.
func TestAParentsTimeoutEndsASleepingChild(t *testing.T) {
	n := 0
	for range 50 {
		child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) {
			if err := workflow.Sleep(ctx, "z", 24*time.Hour); err != nil {
				return "", err
			}
			return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) { n++; return "", nil }), in)
		})
		fl := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "c", child, in) }, workflow.Timeout(time.Hour))
		st := journal.NewMemoryJournal()
		_, err := workflow.RunInline(bg, fl, "x", workflow.Clock(clock.NewFake(startOf2026)), workflow.Store(st), workflow.RunIDOf("r"))
		if !errors.Is(err, workflow.ErrTimeout) {
			t.Fatal(err)
		}
		v, _ := st.View(bg, "r")
		if c, err := st.View(bg, v.Children[0].Run); err != nil || c.Status != journal.RunCancelled {
			t.Fatalf("the child is %s, %v", c.Status, err)
		}
	}
	if n > 0 {
		t.Fatalf("the run's Timeout is 1h, and its child charged after 24h in %d of 50 runs", n)
	}
}

// A call in flight is waited for when the caller's ctx reaches its deadline, with a
// Timeout of its own or without.
func TestACallIsWaitedForPastTheCallersDeadline(t *testing.T) {
	const grace = 10 * time.Millisecond
	for _, d := range []time.Duration{0, time.Hour} {
		var running atomic.Bool
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Do(ctx, "load", keyedAct("load", func(c context.Context, _ string) (string, error) {
				running.Store(true)
				<-c.Done()
				outlast(grace) // it goes on for longer than the pass waits for a branch
				running.Store(false)
				return "ok", errors.New("x")
			}), "x", workflow.Timeout(d))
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
		return workflow.Run(ctx, "a", func(context.Context) (int, error) {
			return 0, errors.New("x")
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 9, Initial: 10 * time.Second}))
	}, workflow.Timeout(50*time.Millisecond))
	start := time.Now()
	_, err := workflow.RunInline(bg, fl, 1, workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r"))
	if passed := time.Since(start); !errors.Is(err, workflow.ErrTimeout) || passed > 5*time.Second {
		t.Fatalf("the run's Timeout is 50ms and its next try ten seconds away: %v after %v", err, passed)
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
				return workflow.Run(ctx, "beside", func(c context.Context) (int, error) {
					<-c.Done()
					close(late)
					return 0, c.Err()
				}, workflow.Timeout(50*time.Millisecond))
			})
			return workflow.Call(ctx, "c", child, 1, callOpts...)
		}, flowOpts...)
		// A body that made all its calls ends done, even past the run's own deadline.
		if _, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("p")); !own && !errors.Is(err, workflow.ErrTimeout) || !finished {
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

// The next try of a job, detached or not, comes after its parent's deadline: the parent
// times out and does not wait for it.
func TestAChildJobsNextTryAfterTheDeadline(t *testing.T) {
	job := workflow.Define("job", func(workflow.Ctx, int) (int, error) { return 0, errors.New("x") },
		workflow.JobRetry(workflow.RetryPolicy{Attempts: 5, Initial: 2 * time.Hour}))
	for _, opts := range [][]workflow.ChildOption{nil, {workflow.Detach()}} {
		fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "c", job, 1, opts...) }, workflow.Timeout(time.Hour))
		ctx, stop := context.WithTimeout(bg, 5*time.Second)
		if _, err := workflow.RunInline(ctx, fl, 1, workflow.Clock(clock.NewFake(startOf2026))); !errors.Is(err, workflow.ErrTimeout) || ctx.Err() != nil {
			t.Errorf("%d options: a parent's one hour Timeout, its child's next try in two: %v", len(opts), err)
		}
		stop()
	}
}

// Attempt 1 pays. A reset asks again, and by then the time for the payment is over. The
// flow hears that an earlier attempt did it, whatever kind of call it is.
func TestALateCallNamesWhatAnEarlierAttemptDid(t *testing.T) {
	charges := 0
	charge := keyedAct("charge", func(context.Context, string) (string, error) { charges++; return "charged", nil })
	child := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	for name, pay := range map[string]func(ctx workflow.Ctx, in string, limit time.Duration) error{
		"Call": func(ctx workflow.Ctx, in string, limit time.Duration) error {
			_, err := workflow.Call(ctx, "pay", child, in, workflow.Timeout(limit))
			return err
		},
		"Do": func(ctx workflow.Ctx, in string, limit time.Duration) error {
			_, err := workflow.Do(ctx, "pay", charge, in, workflow.Timeout(limit))
			return err
		},
		"Run": func(ctx workflow.Ctx, _ string, limit time.Duration) error {
			_, err := workflow.Run(ctx, "pay", func(context.Context) (string, error) { charges++; return "charged", nil }, workflow.Timeout(limit))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			charges = 0
			limit, st := time.Hour, journal.NewMemoryJournal()
			var heard error
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				if heard = pay(ctx, in, limit); heard != nil {
					return "", heard
				}
				return workflow.Run(ctx, "courier", func(context.Context) (string, error) { return "", errLost }, workflow.ReadOnly())
			})
			run := func(more ...workflow.InlineOption) error {
				_, err := workflow.RunInline(bg, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...)
				return err
			}
			if err := run(); err == nil || heard != nil || charges != 1 {
				t.Fatalf("setting: attempt 1 ended %v, the charge %v, %d charges", err, heard, charges)
			}
			limit = -time.Hour
			if err := run(workflow.ResetFrom("pay#0")); err == nil || !errors.Is(heard, workflow.ErrTimeout) || charges != 1 {
				t.Fatalf("setting: attempt 2 ended %v, the charge %v, %d charges", err, heard, charges)
			}
			if !strings.Contains(heard.Error(), "an earlier attempt did it") {
				t.Errorf("the flow hears %q, and attempt 1 charged", heard)
			}
		})
	}
}

// A Timeout below 0 is over at once, as a deadline that passed before a late run
// reached the call: nothing is called, started or waited for.
func TestATimeoutBelowZeroIsOver(t *testing.T) {
	late := workflow.Timeout(-time.Hour)
	never := workflow.NewSignal[int]("never")
	called := 0
	act := func(context.Context) (int, error) { called++; return 1, nil }
	kid := workflow.Define("kid", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Run(ctx, "work", act) })
	for name, call := range map[string]func(workflow.Ctx) (int, error){
		"Run": func(ctx workflow.Ctx) (int, error) {
			return workflow.Run(ctx, "c", act, late, workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Hour}))
		},
		"Call": func(ctx workflow.Ctx) (int, error) { return workflow.Call(ctx, "c", kid, 1, late) },
		"Wait": func(ctx workflow.Ctx) (int, error) { return workflow.Wait(ctx, "c", never, late) },
		"OnTimeout": func(ctx workflow.Ctx) (int, error) {
			return workflow.Select(ctx, "c", workflow.OnTimeout(-time.Hour, func(workflow.Ctx) (int, error) { return 0, workflow.ErrTimeout }),
				workflow.On(never, func(_ workflow.Ctx, v int) (int, error) { return v, nil }))
		},
	} {
		t.Run(name, func(t *testing.T) {
			called = 0
			ck, st := clock.NewFake(startOf2026), journal.NewMemoryJournal()
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (string, error) {
				if _, err := call(ctx); !errors.Is(err, workflow.ErrTimeout) {
					return "", fmt.Errorf("got %v, want ErrTimeout", err)
				}
				return "late", nil
			}, workflow.Accepts(never))
			if out, err := workflow.RunInline(bg, fl, 0, workflow.Clock(ck), workflow.Store(st), workflow.RunIDOf("r")); out != "late" || err != nil {
				t.Errorf("%q %v", out, err)
			}
			if v, err := st.View(bg, "r"); err != nil || len(v.Children) > 0 {
				t.Errorf("%d children were started, %v", len(v.Children), err)
			}
			if called != 0 || !ck.Now().Equal(startOf2026) {
				t.Errorf("%d calls were made and %v passed, want none", called, ck.Now().Sub(startOf2026))
			}
		})
	}
	if err := workflow.Define("f", func(workflow.Ctx, int) (int, error) { return 0, nil }, late).Err(); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a flow with a Timeout below 0: %v, want ErrMisuse", err)
	}
	everyDay := cron.Spec{Expr: "0 9 * * *"}
	for name, opt := range map[string]workflow.ScheduleOption{
		"a jitter below 0":           workflow.Jitter(-time.Minute),
		"a policy that is not there": workflow.Misfire(workflow.MisfirePolicy(7), 0),
	} {
		if err := workflow.Schedule(kid, "s", everyDay, 1, opt).Err(); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("%s: %v, want ErrMisuse", name, err)
		}
	}
	if err := workflow.Schedule(kid, "s", everyDay, 1, workflow.Misfire(workflow.FireAll, -time.Hour)).Err(); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a misfire window below 0: %v, want ErrMisuse", err)
	}
}
