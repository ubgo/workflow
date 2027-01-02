//go:build go1.25

package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
)

// These tests play in a bubble, whose time costs nothing and is the same each time.

// during lets d go by, and calls do every 5 ms, as a busy app wakes its workers.
func during(d time.Duration, do func()) {
	over, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	for over.Err() == nil {
		do()
		next, stop := context.WithTimeout(over, 5*time.Millisecond)
		<-next.Done()
		stop()
	}
}

// outage is something that fails until it is mended, and when it was tried.
type outage struct {
	mu     sync.Mutex
	isWell bool
	at     []time.Time
}

var errAway = errors.New("it is away")

func (f *outage) try() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at = append(f.at, time.Now())
	if f.isWell {
		return nil
	}
	return errAway
}

func (f *outage) mend() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.isWell = true
}

func (f *outage) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.at)
}

// pauses are the times between the tries.
func (f *outage) pauses() (out []time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := 1; i < len(f.at); i++ {
		out = append(out, f.at[i].Sub(f.at[i-1]))
	}
	return out
}

func ms(all ...int) (out []time.Duration) {
	for _, n := range all {
		out = append(out, time.Duration(n)*time.Millisecond)
	}
	return out
}

// beats are the two flows of a worker with one schedule each, of which the tick of "bad" fails.
func beats(t *testing.T, f *outage, opts ...engine.Option) (r *rig, good func() int, stop func()) {
	t.Helper()
	r = newRig(t, append(opts, engine.Poll(time.Hour), engine.InterceptStart(func(ctx context.Context, req workflow.StartRequest,
		next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		if req.Flow == "again-bad" {
			if err := f.try(); err != nil {
				panic(err) // an error would refuse the tick for good
			}
		}
		return next(ctx, req)
	}))...)
	var mu sync.Mutex
	ran := 0
	nothing := func(workflow.Ctx, string) (string, error) { return "", nil }
	bad := workflow.Define("again-bad", nothing)
	well := workflow.Define("again-well", func(workflow.Ctx, string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		ran++
		return "", nil
	})
	w := r.eng.Worker()
	if err := w.Register(bad, well); err != nil {
		t.Fatal(err)
	}
	if err := w.Schedule(badBeat(0), workflow.Schedule(well, "beat", cron.Spec{Expr: "@every 1s"}, "")); err != nil {
		t.Fatal(err)
	}
	return r, func() int { mu.Lock(); defer mu.Unlock(); return ran }, r.stoppable(w)
}

// badBeat is the schedule whose tick fails.
func badBeat(revision int) workflow.ScheduleDef {
	return workflow.Schedule(workflow.Ref[string, string]("again-bad"), "beat", cron.Spec{Expr: "@every 1s"}, "", workflow.Revision(revision))
}

// A worker that is woken all the time tries a tick that fails again after a pause that grows up to
// GiveBackDelay, and the other schedule fires each second meanwhile.
func TestATickThatFailsIsTriedAgainAfterAGrowingPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &outage{}
		r, good, stop := beats(t, f, engine.GiveBackDelay(2*time.Second))
		defer stop()
		during(10*time.Second, r.eng.Wake)
		if got, want := f.pauses(), ms(100, 200, 400, 800, 1600, 2000, 2000); !slices.Equal(got, want) {
			t.Errorf("a tick that failed was tried again after %v, want %v", got, want)
		}
		if n := good(); n < 8 {
			t.Errorf("the other schedule fired %d times in 10 s, want each second", n)
		}
		if n := strings.Count(r.log.String(), "schedule tick failed"); n != f.count() {
			t.Errorf("%d lines in the log for %d tries", n, f.count())
		}
	})
}

// The end of a pause wakes the worker: with a poll of an hour, a tick that failed fires all the same.
func TestTheEndOfAPauseNeedsNoWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &outage{}
		r, _, stop := beats(t, f)
		defer stop()
		for f.count() == 0 { // the worker looks only when it is woken
			during(100*time.Millisecond, r.eng.Wake)
		}
		f.mend()
		n := f.count()
		during(time.Minute, func() {})
		if f.count() == n {
			t.Error("a tick that failed waits for the next poll, and its pause is long over")
		}
	})
}

// Who mends a schedule, or asks with Idle, does not wait for the pause.
func TestAPauseEndsWhenTheScheduleIsWrittenOrIdleAsks(t *testing.T) {
	for what, end := range map[string]func(t *testing.T, r *rig){
		"written": func(t *testing.T, r *rig) {
			if err := r.eng.PutSchedule(r.ctx, badBeat(1)); err != nil {
				t.Fatal(err)
			}
			r.eng.Wake()
			synctest.Wait()
		},
		"asked": func(t *testing.T, r *rig) {
			if err := r.eng.Idle(r.ctx); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(what, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &outage{}
				r, _, stop := beats(t, f, engine.GiveBackDelay(time.Hour))
				defer stop()
				during(20*time.Second, r.eng.Wake)
				f.mend()
				before, n := time.Now(), f.count()
				end(t, r)
				if f.count() == n || time.Since(before) > 0 {
					t.Errorf("%d tries, and %d after %v: want one more at once", n, f.count(), time.Since(before))
				}
			})
		})
	}
}

// A claim that fails, and a read of the due schedules, pause in the same way, and never longer than a poll.
func TestAFailedLookPausesUpToAPoll(t *testing.T) {
	for _, method := range []string{"Claim", "FireDue"} {
		t.Run(method, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &outage{}
				r := newRig(t)
				eng := r.engineOn(&hooked{Backend: r.be, before: func(_ context.Context, m string) error {
					if m == method {
						return f.try()
					}
					return nil
				}}, engine.Poll(time.Second))
				w := eng.Worker()
				if err := w.Register(workflow.Define("again-look", func(workflow.Ctx, string) (string, error) { return "", nil })); err != nil {
					t.Fatal(err)
				}
				defer r.stoppable(w)()
				during(4*time.Second, eng.Wake)
				if got, want := f.pauses(), ms(100, 200, 400, 800, 1000, 1000); !slices.Equal(got, want) {
					t.Errorf("%s failed and was called again after %v, want %v", method, got, want)
				}
				f.mend()
				during(time.Second, eng.Wake)
				n := f.count()
				during(time.Second, eng.Wake)
				if got := f.count() - n; got < 100 {
					t.Errorf("%s works again, and was called %d times at 200 wakes", method, got)
				}
			})
		})
	}
}

// An Idle that ended a pause leaves no look for the end of it: the test that called Idle may move its clock.
func TestNoLookComesAfterIdleEndedThePause(t *testing.T) {
	for _, method := range []string{"Claim", "FireDue"} {
		t.Run(method, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, looks := &outage{}, &outage{isWell: true}
				r := newRig(t)
				eng := r.engineOn(&hooked{Backend: r.be, before: func(_ context.Context, m string) error {
					if m == "Claim" {
						_ = looks.try()
					}
					if m == method {
						return f.try()
					}
					return nil
				}}, engine.Poll(time.Hour))
				w := eng.Worker()
				if err := w.Register(workflow.Define("again-look", func(workflow.Ctx, string) (string, error) { return "", nil })); err != nil {
					t.Fatal(err)
				}
				defer r.stoppable(w)()
				during(20*time.Second, eng.Wake) // the pause is 12.8 s by now
				f.mend()
				if err := eng.Idle(r.ctx); err != nil {
					t.Fatal(err)
				}
				n := looks.count()
				during(9*time.Second, func() {}) // the worker of a rig lives for 30 s
				if got := looks.count() - n; got != 0 {
					t.Errorf("the worker looked %d times more, and nobody woke it", got)
				}
			})
		})
	}
}

// While the backend is down, Idle rests before it asks for each new look, and the
// worker looks at nothing meanwhile.
func TestIdleRestsBetweenFailedLooks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newFakeRig(t)
		be, left := failing(r.be, "Claim")
		r.eng = r.engineOn(be)
		rests := make(chan chan<- time.Time)
		engine.Rest(r.eng, func(time.Duration) <-chan time.Time {
			over := make(chan time.Time, 1)
			select {
			case rests <- over:
			case <-r.ctx.Done():
			}
			return over
		})
		left.Store(5) // one or two before the first rest, and one after each
		r.worker(r.eng, defs(tickFlow("rested")))
		done := make(chan error, 1)
		go func() { done <- r.eng.Idle(r.ctx) }()
		for n := 0; ; n++ {
			select {
			case over := <-rests:
				if looking := engine.Looking(r.eng); looking != 0 {
					t.Errorf("rest %d: the worker looks for work meanwhile", n)
				}
				over <- time.Time{}
			case err := <-done:
				if err != nil || n < 4 || n > 5 {
					t.Errorf("Idle rested %d times over 5 looks that failed, and said %v", n, err)
				}
				return
			}
		}
	})
}

// silentVersions is a backend whose Versions gets no answer, as on a connection that broke.
type silentVersions struct{ *Backend }

func (silentVersions) Versions(ctx context.Context) ([]backend.VersionCount, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// The look for stranded runs has the time of one lease. A worker that only warns starts without it, and one
// under StrictStrand is refused.
func TestAStartDoesNotWaitForEverForTheVersions(t *testing.T) {
	for what, isStrict := range map[string]bool{"a worker that warns": false, "a strict one": true} {
		t.Run(what, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t)
				eng := r.engineOn(silentVersions{r.be}, engine.Lease(5*time.Second))
				var opts []engine.WorkerOption
				if isStrict {
					opts = append(opts, engine.StrictStrand())
				}
				w := eng.Worker(opts...)
				fl := workflow.Define("again-silent", func(workflow.Ctx, string) (string, error) { return "ran", nil })
				if err := w.Register(fl); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(r.ctx)
				defer cancel()
				began, over := time.Now(), begin(ctx, w)
				during(6*time.Second, func() {})
				if isStrict {
					if err := stopped(t, over); !errors.Is(err, context.DeadlineExceeded) || time.Since(began) > 6*time.Second {
						t.Errorf("Start of a strict worker answers %v after %v, want the end of its time after one lease", err, time.Since(began))
					}
					return
				}
				h, err := fl.Start(ctx, eng, "")
				if err != nil {
					t.Fatal(err)
				}
				if out, err := h.Result(ctx); err != nil || out != "ran" {
					t.Errorf("a run of that worker: %q, %v", out, err)
				}
				if !strings.Contains(r.log.String(), "no answer within one lease") {
					t.Error("the log says nothing of the look that had no answer")
				}
				cancel()
				_ = stopped(t, over)
			})
		})
	}
}

// An app that counts "in use, less my own" may come below 0 for a moment. That lets no more runs in.
func TestANegativeHeldOutsideLetsNoMoreRunsIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		var mu sync.Mutex
		in, most := 0, 0
		fl := workflow.Define("again-limit", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "work", func(context.Context) (int, error) {
				mu.Lock()
				in++
				most = max(most, in)
				mu.Unlock()
				during(time.Second, func() {})
				mu.Lock()
				defer mu.Unlock()
				in--
				return 0, nil
			})
		}).LimitBy(1, func(int) string { return "account" })
		w := r.eng.Worker(engine.HeldOutside(func(context.Context, string) (int, error) { return -1, nil }))
		if err := w.Register(fl); err != nil {
			t.Fatal(err)
		}
		defer r.stoppable(w)()
		for i := range 3 {
			h, err := fl.Start(r.ctx, r.eng, i)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if _, err := h.Result(r.ctx); err != nil {
					t.Error(err)
				}
			}()
		}
		if err := r.eng.Idle(r.ctx); err != nil {
			t.Fatal(err)
		}
		if most != 1 || !strings.Contains(r.log.String(), "below 0") {
			t.Errorf("%d runs at one time under a limit of 1, when HeldOutside answers -1; the log: %s", most, r.log)
		}
	})
}

// A page that asks for a run each second, without the key of its progress, leaves one line a minute in the log,
// and the next line says how many there would have been.
func TestInfoWithoutTheKeySaysSoOnceAMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		goOn := workflow.NewSignal[string]("go")
		fl := says(goOn)
		eng := r.engine(engine.Codec(sealingCodec(t)))
		w := eng.Worker()
		if err := w.Register(fl); err != nil {
			t.Fatal(err)
		}
		stop := r.stoppable(w)
		h, err := fl.Start(r.ctx, eng, in{})
		if err != nil {
			t.Fatal(err)
		}
		if err := eng.Idle(r.ctx); err != nil {
			t.Fatal(err)
		}
		stop() // the run waits, and the worker of a rig lives for 30 s
		ask := func() int {
			for range 100 {
				if _, err := r.eng.Info(t.Context(), h.Ref()); err != nil {
					t.Fatal(err)
				}
			}
			return strings.Count(r.log.String(), "the progress of a run does not open")
		}
		if n := ask(); n != 1 {
			t.Errorf("100 questions left %d lines, want 1", n)
		}
		during(time.Minute, func() {})
		if n := ask(); n != 2 || !strings.Contains(r.log.String(), `"left_out":99`) {
			t.Errorf("a minute later there are %d lines, want 2, the second with the 99 left out", n)
		}
	})
}
