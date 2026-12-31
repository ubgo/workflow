package contracttest

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// says is what an action's code promises of itself.
type says struct{ reads, noEffect, keyed bool }

// promising is an action whose promises are those of the release that runs now.
type promising struct {
	now *says
	run func(context.Context) (string, error)
}

func (promising) Name() string                                      { return "charge" }
func (a promising) ReadOnly() bool                                  { return a.now.reads }
func (a promising) NoEffect() bool                                  { return a.now.noEffect }
func (a promising) Keyed() bool                                     { return a.now.keyed }
func (a promising) Run(c context.Context, _ string) (string, error) { return a.run(c) }

// A call waits for its next try while a new release changes what its action promises.
// The record speaks for the tries of both, so it says only what both promise, and a try
// that got no answer under a promise that was taken back may have acted.
func TestAPromiseCountsOnlyWhenEveryTryMadeIt(t *testing.T) {
	for name, c := range map[string]struct {
		was, is, saved says
		unsure         bool // the lost first try may have acted, and no later answer settles it
		no             bool // a no of the second try, under the key, says that nothing was done
	}{
		"reads no more":                {was: says{reads: true}, unsure: true},
		"has an effect after all":      {was: says{noEffect: true}, unsure: true},
		"sends no key any more":        {was: says{keyed: true}, unsure: true},
		"none of two any more":         {was: says{reads: true, keyed: true}, unsure: true},
		"reads no more, sends its key": {was: says{reads: true, keyed: true}, is: says{keyed: true}, saved: says{keyed: true}, no: true},
		"sends its key now":            {is: says{keyed: true}, unsure: true},
		"only reads now":               {is: says{reads: true}, unsure: true},
		"sent its key, only reads now": {was: says{keyed: true}, is: says{reads: true, keyed: true}, unsure: true},
		"sent its key, no effect now":  {was: says{keyed: true}, is: says{noEffect: true, keyed: true}, unsure: true},
		"no effect, and now it reads":  {was: says{noEffect: true}, is: says{reads: true}, saved: says{noEffect: true}, no: true},
		"as it was, with a key":        {was: says{keyed: true}, is: says{keyed: true}, saved: says{keyed: true}, no: true},
		"as it was, it reads":          {was: says{reads: true}, is: says{reads: true}, saved: says{reads: true}, no: true},
	} {
		for _, second := range []string{"done", "a no"} {
			t.Run(name+"/"+second, func(t *testing.T) {
				now, tries, st := c.was, 0, journal.NewMemoryJournal()
				act := promising{&now, func(ctx context.Context) (string, error) {
					callKey(ctx)
					if tries++; tries == 1 {
						return "", errLost
					}
					if second == "done" {
						return "paid", nil
					}
					return "", errNo
				}}
				var heard error
				fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
					if tries == 1 { // the second pass runs the new release
						now = c.is
					}
					_, heard = workflow.Do(ctx, "charge", act, in, workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
					return "", nil
				})
				if _, err := workflow.RunInline(bg, fl, "o1", workflow.Store(st), workflow.RunIDOf("r")); err != nil || tries != 2 {
					t.Fatalf("setting: %v, %d tries", err, tries)
				}
				v, err := st.View(bg, "r")
				if err != nil || len(v.Records) != 1 {
					t.Fatalf("setting: %v, %d records", err, len(v.Records))
				}
				r := v.Records[0]
				if got := (says{r.ReadOnly, r.NoEffect, r.Keyed}); got != c.saved {
					t.Errorf("saved as %+v, want %+v", got, c.saved)
				}
				if r.Unsure != c.unsure {
					t.Errorf("an earlier try may have acted: %v, want %v", r.Unsure, c.unsure)
				}
				if second == "a no" && workflow.IsPermanent(heard) != c.no {
					t.Errorf("the flow hears that nothing was done: %v, want %v (%v)", !c.no, c.no, heard)
				}
			})
		}
	}
}

// A worker dies in the first try, and the next release takes the promise back.
func TestAPromiseTakenBackAfterAWorkerDied(t *testing.T) {
	for _, was := range []says{{reads: true}, {noEffect: true}, {keyed: true}} {
		t.Run(fmt.Sprintf("%+v", was), func(t *testing.T) {
			now, tries, st := was, 0, journal.NewMemoryJournal()
			ctx, stop := context.WithCancel(bg)
			defer stop()
			act := promising{&now, func(context.Context) (string, error) {
				if tries++; tries == 1 {
					stop()
					return "", errLost
				}
				return "paid", nil
			}}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", act, in) })
			opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
			if _, err := workflow.RunInline(ctx, fl, "o1", opts...); !errors.Is(err, context.Canceled) {
				t.Fatal("setting:", err)
			}
			if v, err := st.View(bg, "r"); err != nil || len(v.Records) != 1 || v.Records[0].Status != journal.StatusRunning {
				t.Fatalf("setting: %v, %+v", err, v.Records)
			}
			now = says{}
			if _, err := workflow.RunInline(bg, fl, "o1", opts...); err != nil || tries != 2 {
				t.Fatalf("setting: %v, %d tries", err, tries)
			}
			v, err := st.View(bg, "r")
			if err != nil {
				t.Fatal(err)
			}
			if r := v.Records[0]; r.ReadOnly || r.NoEffect || r.Keyed || !r.Unsure {
				t.Errorf("saved as %+v, unsure %v: the try that was cut off may have acted", says{r.ReadOnly, r.NoEffect, r.Keyed}, r.Unsure)
			}
		})
	}
}

// dyingWorkers is a store that says at a run's third pass that its workers died too often.
type dyingWorkers struct {
	journal.InlineStore
	passes int
}

func (d *dyingWorkers) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	b, err := d.InlineStore.Begin(ctx, req)
	if d.passes++; d.passes == 3 {
		b.BodyReclaims = journal.DefaultMaxReclaims
	}
	return b, err
}

// A plain job fails twice, and its third pass ends the run in some way. Its page still
// says how often it was tried.
func TestAJobSaysItsTriesHoweverItEnds(t *testing.T) {
	broken := errors.New("broken")
	for name, c := range map[string]struct {
		last  func(ctx workflow.Ctx) error // nil: its workers died, and the body does not start
		tries int
	}{
		"an error":              {func(workflow.Ctx) error { return broken }, 3},
		"ends its goroutine":    {func(workflow.Ctx) error { runtime.Goexit(); return nil }, 3},
		"a panic":               {func(workflow.Ctx) error { panic("boom") }, 3},
		"it snoozes past Until": {func(workflow.Ctx) error { return workflow.Snooze(48 * time.Hour) }, 2},
		"its workers died":      {nil, 2},
		"an input that is no JSON": {func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "x", echoAct[func()]("echo"), func() {})
			return err
		}, 3},
	} {
		t.Run(name, func(t *testing.T) {
			mem, n := journal.NewMemoryJournal(), 0
			var st journal.InlineStore = mem
			if c.last == nil {
				st = &dyingWorkers{InlineStore: mem}
			}
			job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
				if n++; n < 3 || c.last == nil {
					return "", broken
				}
				return "", c.last(ctx)
			}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Until: 24 * time.Hour}))
			if _, err := workflow.RunInline(bg, job, "x", workflow.Store(st), workflow.RunIDOf("j")); err == nil {
				t.Fatal("setting: it did not fail")
			}
			v, err := mem.View(bg, "j")
			if err != nil {
				t.Fatal(err)
			}
			if v.Status != journal.RunFailed || v.BodyTries != c.tries {
				t.Errorf("%s after %d tries (%v), want failed after %d", v.Status, v.BodyTries, v.Err, c.tries)
			}
		})
	}
}
