package hosts_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What the author of a flow may count on when a run parks, fails, is reset or
// meets changed code: each case is one such rule, and it holds on every host.
// Two kinds of mistake are not here, since no host has a part in them. A Ctx
// used where it does not belong (in a goroutine of the app's own, inside a call,
// in a branch that has its own) is refused by the pass itself: see
// misuse_test.go of internal/contracttest. A lock held over a wait is found in
// the code before it runs, by workflowvet.
func TestFlowRulesOnEveryHost(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, h host, name string)
	}{
		{"ParkIsNotAnError", parkIsNotAnError},
		{"GetOfParkedBranchUnwinds", getOfParkedBranch},
		{"RenameFinishedCall", renameFinishedCall},
		{"ConfigFlipStops", configFlip},
		{"LoopGrowsAtFront", loopGrowsAtFront},
		{"HandledByReturnedError", handledFailure},
		{"ErrorSameOnReplay", errorSameOnReplay},
		{"TwoBranchesOneSignal", oneSignalPerWait},
		{"RetryAfterAlertDoesNotStop", resetAfterAlert},
		{"RetryCollectLoopMailsOnce", collectLoop},
		{"RetryBranchBillingBillsOnce", branchBilling},
		{"ReplacedErrorSaysNoRetry", replacedError},
		{"PointerZeroIsAChange", pointerZero},
		{"RetryKeepsUnrelatedBranch", retryKeepsBranch},
		{"RenamedWaitStops", renamedWait},
		{"InputStructGainsField", inputGainsField},
		{"DefersOnPark", defersOnPark},
		{"StuckBodyIsAbandoned", stuckBody},
		{"RemovedBranchByVersion", removedBranch},
		{"OlderCodeIsRefused", olderCode},
		{"ParentContinuesWhileBranchParks", parentContinues},
	}
	eachHost(t, func(t *testing.T, h host) {
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) { c.run(t, h, c.name) })
		}
	})
}

// wait is the wait most of these flows park on.
func wait(ctx workflow.Ctx) (string, error) { return workflow.Wait(ctx, "ok", ok) }

// A run that parks returns no error to its body, so "on an error, tell ops" does
// not run, and neither does a saved call in a defer.
func parkIsNotAnError(t *testing.T, h host, name string) {
	w, told := newWorld(), 0
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		defer func() { _ = w.do(ctx, "bye", "bye", "") }()
		v, err := wait(ctx)
		if err != nil {
			told++
			_ = w.do(ctx, "alert", "alert", "")
		}
		return v, err
	})
	ends(t, h.drive(t, fl, "r"), workflow.StatusWaiting)
	equal(t, "while it waits", w.counts("alert", "bye"), "alert 0/0, bye 0/0")
	h.send(t, fl, "r", "yes")
	e := h.drive(t, fl, "r")
	ends(t, e, workflow.StatusDone)
	equal(t, "output", e.out, "yes")
	equal(t, "at the end", w.counts("alert", "bye"), "alert 0/0, bye 1/1")
	equal(t, "errors the body saw", told, 0)
}

// Get of a branch that waits for its next try stops the pass there.
func getOfParkedBranch(t *testing.T, h host, name string) {
	tries, passes, after := 0, 0, 0
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		passes++
		f := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Run(ctx, "flaky", func(context.Context) (string, error) {
				if tries++; tries == 1 {
					return "", errors.New("lost")
				}
				return "in", nil
			}, twice)
		})
		v, err := f.Get(ctx)
		after++
		return v, err
	})
	e := h.drive(t, fl, "r")
	ends(t, e, workflow.StatusDone)
	equal(t, "output, tries, passes, times after Get", say(e.out, tries, passes, after), "in 2 2 1")
}

var twice = workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Minute})

// A finished call under another name stops the run, and never charges again. The
// new body keeps the old name for the runs of version 1.
func renameFinishedCall(t *testing.T, h host, name string) {
	w := newWorld()
	mk := func(callID func(ctx workflow.Ctx) string, opts ...workflow.DefineOption) flow {
		return define(name, func(ctx workflow.Ctx, _ string) (string, error) {
			if err := w.do(ctx, callID(ctx), "charge", "42"); err != nil {
				return "", err
			}
			return wait(ctx)
		}, opts...)
	}
	named := func(s string) func(workflow.Ctx) string { return func(workflow.Ctx) string { return s } }
	v1 := mk(named("charge"))
	ends(t, h.drive(t, v1, "r"), workflow.StatusWaiting)
	h.send(t, v1, "r", "yes")
	ends(t, h.drive(t, mk(named("charge-card")), "r"), workflow.StatusChanged, "saved call charge#0 was not reached")
	ends(t, h.drive(t, mk(func(ctx workflow.Ctx) string {
		if workflow.Info(ctx).Version < 2 {
			return "charge"
		}
		return "charge-card"
	}, workflow.Version(2), workflow.UpgradeFrom(1)), "r"), workflow.StatusDone)
	equal(t, "charges", w.counts("charge 42"), "charge 42 1/1")
}

// A flag read outside a call that flips while the run waits stops it: the other
// path does not run.
func configFlip(t *testing.T, h host, name string) {
	w, path := newWorld(), "old"
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		if err := w.do(ctx, path+"-path", path, ""); err != nil {
			return "", err
		}
		return wait(ctx)
	})
	ends(t, h.drive(t, fl, "r"), workflow.StatusWaiting)
	h.send(t, fl, "r", "yes")
	path = "new"
	ends(t, h.drive(t, fl, "r"), workflow.StatusChanged, "old-path#0 was not reached")
	equal(t, "paths", w.counts("old", "new"), "old 1/1, new 0/0")
}

// A list that grows at its front while the run waits stops the run: nobody gets
// a second mail, and nobody a first one in another's place.
func loopGrowsAtFront(t *testing.T, h host, name string) {
	w, list := newWorld(), []string{"alice"}
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		for _, to := range list {
			if err := w.do(ctx, "mail", "mail", to); err != nil {
				return "", err
			}
		}
		return wait(ctx)
	})
	ends(t, h.drive(t, fl, "r"), workflow.StatusWaiting)
	h.send(t, fl, "r", "yes")
	list = []string{"bob", "alice"}
	ends(t, h.drive(t, fl, "r"), workflow.StatusChanged, "mail#0 was saved with another input")
	equal(t, "mails", w.counts("mail alice", "mail bob"), "mail alice 1/1, mail bob 0/0")
}

// A failure the body goes on from stays as it is. One it returns fails the run,
// and no pass follows by itself, whatever job retry says.
func handledFailure(t *testing.T, h host, name string) {
	w, passes := newWorld(), 0
	w.set("charge", errDeclined)
	mk := func(name string, goesOn bool) flow {
		return define(name, func(ctx workflow.Ctx, _ string) (string, error) {
			passes++
			if err := w.do(ctx, "charge", "charge", name); err != nil {
				_ = w.do(ctx, "tell", "tell", name)
				if !goesOn {
					return "", err
				}
			}
			return wait(ctx)
		}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 5}))
	}
	fails, goes := mk(name, false), mk(name+"On", true)
	ends(t, h.drive(t, fails, "r"), workflow.StatusFailed, "card declined")
	equal(t, "passes of the failed run", passes, 1)
	ends(t, h.drive(t, goes, "r"), workflow.StatusWaiting)
	h.send(t, goes, "r", "yes")
	ends(t, h.drive(t, goes, "r"), workflow.StatusDone)
	equal(t, "requests", w.counts("charge "+name, "tell "+name, "charge "+name+"On", "tell "+name+"On"),
		fmt.Sprintf("charge %[1]s 1/0, tell %[1]s 1/1, charge %[1]sOn 1/0, tell %[1]sOn 1/1", name))
}

// A failed call gives its body one error on every pass: the text, the
// registered error and whether it is permanent.
func errorSameOnReplay(t *testing.T, h host, name string) {
	w := newWorld()
	w.set("charge", workflow.Permanent(fmt.Errorf("card 7: %w", errDeclined)))
	var saw []string
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		failed := w.do(ctx, "charge", "charge", "")
		saw = append(saw, say(failed, errors.Is(failed, errDeclined), workflow.IsPermanent(failed)))
		if _, err := wait(ctx); err != nil {
			return "", err
		}
		return "", failed
	})
	ends(t, h.drive(t, fl, "r"), workflow.StatusWaiting)
	h.send(t, fl, "r", "yes")
	e := h.drive(t, fl, "r")
	ends(t, e, workflow.StatusFailed)
	equal(t, "what the passes saw", fmt.Sprintf("%q", saw), `["charge#0: card 7: card declined true true" "charge#0: card 7: card declined true true"]`)
	equal(t, "the run's error keeps both", say(errors.Is(e.err, errDeclined), workflow.IsPermanent(e.err)), "true true")
}

// Two waits for one signal take one each, in the order they were sent.
func oneSignalPerWait(t *testing.T, h host, name string) {
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		a, err := wait(ctx)
		if err != nil {
			return "", err
		}
		b, err := workflow.Wait(ctx, "second", ok)
		return a + b, err
	})
	ends(t, h.drive(t, fl, "r"), workflow.StatusWaiting)
	h.send(t, fl, "r", "a")
	h.send(t, fl, "r", "b")
	e := h.drive(t, fl, "r")
	ends(t, e, workflow.StatusDone)
	equal(t, "output", e.out, "ab")
}

// A run that failed and told ops goes on after a reset: a second failure tells
// ops nothing new, and success is not stopped by the alert no pass reaches now.
func resetAfterAlert(t *testing.T, h host, name string) {
	w := newWorld()
	w.set("charge", errors.New("gateway 503"))
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		if err := w.do(ctx, "charge", "charge", ""); err != nil {
			_ = w.do(ctx, "alert", "alert", "")
			return "", fmt.Errorf("charging: %w", err)
		}
		return "", w.do(ctx, "ship", "ship", "")
	})
	ends(t, h.drive(t, fl, "r"), workflow.StatusFailed, "gateway 503")
	h.reset(t, fl, "r")
	ends(t, h.drive(t, fl, "r"), workflow.StatusFailed, "gateway 503")
	h.reset(t, fl, "r")
	w.set("charge", nil)
	ends(t, h.drive(t, fl, "r"), workflow.StatusDone)
	equal(t, "requests", w.counts("charge", "alert", "ship"), "charge 3/1, alert 2/1, ship 1/1")
}

// A loop that goes on after a failure: a reset mails the one who has no mail,
// and nobody else gets a second one.
func collectLoop(t *testing.T, h host, name string) {
	w := newWorld()
	w.set("mail-alice", errors.New("mailbox full"))
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		var errs []error
		for _, to := range []string{"bob", "alice", "carol"} {
			errs = append(errs, w.do(ctx, "mail:"+to, "mail-"+to, ""))
		}
		return "", errors.Join(errs...)
	})
	ends(t, h.drive(t, fl, "r"), workflow.StatusFailed, "mailbox full")
	h.reset(t, fl, "r")
	w.set("mail-alice", nil)
	ends(t, h.drive(t, fl, "r"), workflow.StatusDone)
	equal(t, "mails", w.counts("mail-bob", "mail-alice", "mail-carol"), "mail-bob 1/1, mail-alice 2/1, mail-carol 2/1")
}

// Branches fetch and the body bills what was fetched. One fetch fails: after a
// reset each item is billed once.
func branchBilling(t *testing.T, h host, name string) {
	w := newWorld()
	w.set("fetch-a", errors.New("timeout"))
	items := []string{"a", "b", "c"}
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		var fs []*workflow.Future[string]
		for _, it := range items {
			fs = append(fs, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return it, w.do(ctx, "fetch:"+it, "fetch-"+it, "") }))
		}
		var errs []error
		for _, f := range fs {
			it, err := f.Get(ctx)
			if err == nil {
				err = w.do(ctx, "bill:"+it, "bill", it)
			}
			errs = append(errs, err)
		}
		return "", errors.Join(errs...)
	})
	ends(t, h.drive(t, fl, "r"), workflow.StatusFailed, "timeout")
	equal(t, "bills of the first attempt", w.counts("bill a", "bill b", "bill c"), "bill a 0/0, bill b 1/1, bill c 1/1")
	h.reset(t, fl, "r")
	w.set("fetch-a", nil)
	ends(t, h.drive(t, fl, "r"), workflow.StatusDone)
	for _, it := range items {
		equal(t, "effects of the bill of "+it, w.made["bill "+it], 1)
	}
}

// A body that returns another error in place of a call's says so in the run's
// error, and names the call a reset starts from.
func replacedError(t *testing.T, h host, name string) {
	w := newWorld()
	w.set("charge", errDeclined)
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		if err := w.do(ctx, "charge", "charge", ""); err != nil {
			return "", fmt.Errorf("shop: %v", err) // the mistake: %v
		}
		return "", nil
	})
	e := h.drive(t, fl, "r")
	ends(t, e, workflow.StatusFailed, "this error wraps no failed call", "charge#0")
	equal(t, "the reset point", h.view(t, fl, "r").Anchor, "charge#0")
}

type note struct {
	Text string
	Copy *int
}

type grown struct {
	Text   string
	Copy   *int
	Region string `json:",omitzero"`
}

type noter[T any] struct{ ran *int }

func (noter[T]) Name() string                             { return "note" }
func (n noter[T]) Run(context.Context, T) (string, error) { *n.ran++; return "", nil }

// noting makes one saved call with an input, then waits.
func noting[T any](name string, ran *int, in T) flow {
	return define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Do(ctx, "note", noter[T]{ran}, in); err != nil {
			return "", err
		}
		return wait(ctx)
	})
}

// inputs drives a run to its wait on one body, then to its end on another.
func inputs(t *testing.T, h host, run string, ran *int, before, after flow, stops bool) {
	t.Helper()
	*ran = 0
	ends(t, h.drive(t, before, run), workflow.StatusWaiting)
	h.send(t, before, run, "yes")
	e := h.drive(t, after, run)
	if stops {
		ends(t, e, workflow.StatusChanged, "note#0 was saved with another input")
	} else {
		ends(t, e, workflow.StatusDone)
	}
	equal(t, run+": requests", *ran, 1)
}

// A pointer to zero is not no pointer.
func pointerZero(t *testing.T, h host, name string) {
	ran := 0
	with := func(p *int) flow { return noting(name, &ran, note{"hi", p}) }
	inputs(t, h, "none-stays-none", &ran, with(nil), with(nil), false)
	inputs(t, h, "another-pointer-to-zero", &ran, with(new(int)), with(new(int)), false)
	inputs(t, h, "none-becomes-zero", &ran, with(nil), with(new(int)), true)
	inputs(t, h, "zero-becomes-none", &ran, with(new(int)), with(nil), true)
}

// A field added to an input leaves the runs that wait alone while it is empty,
// and stops them when it says something.
func inputGainsField(t *testing.T, h host, name string) {
	ran := 0
	before := noting(name, &ran, note{Text: "hi"})
	inputs(t, h, "an-empty-field", &ran, before, noting(name, &ran, grown{Text: "hi"}), false)
	inputs(t, h, "a-field-with-a-value", &ran, before, noting(name, &ran, grown{Text: "hi", Region: "eu"}), true)
	inputs(t, h, "a-changed-value", &ran, before, noting(name, &ran, grown{Text: "ho"}), true)
}

// One branch fails and is tried again: the branch beside it, finished in the
// pass before, is not asked twice.
func retryKeepsBranch(t *testing.T, h host, name string) {
	w, tries := newWorld(), 0
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		mail := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return "", w.do(ctx, "mail", "mail", "") })
		card := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Run(ctx, "card", func(context.Context) (string, error) {
				if tries++; tries == 1 {
					return "", errors.New("503")
				}
				return "", nil
			}, twice)
		})
		_, err := mail.Get(ctx)
		if _, failed := card.Get(ctx); failed != nil {
			err = failed
		}
		if err != nil {
			_ = w.do(ctx, "alert", "alert", "")
			return "", err
		}
		return "", w.do(ctx, "ship", "ship", "")
	})
	ends(t, h.drive(t, fl, "r"), workflow.StatusDone)
	equal(t, "tries of the card", tries, 2)
	equal(t, "requests", w.counts("mail", "alert", "ship"), "mail 1/1, alert 0/0, ship 1/1")
}

// A wait that took its signal is a saved decision: under another name it stops
// the run, and never takes the answer meant for the next wait.
func renamedWait(t *testing.T, h host, name string) {
	var manager []string
	mk := func(first func(ctx workflow.Ctx) string, opts ...workflow.DefineOption) flow {
		return define(name, func(ctx workflow.Ctx, _ string) (string, error) {
			m, err := workflow.Wait(ctx, first(ctx), ok)
			if err != nil {
				return "", err
			}
			manager = append(manager, m)
			return workflow.Wait(ctx, "director", ok)
		}, opts...)
	}
	named := func(s string) func(workflow.Ctx) string { return func(workflow.Ctx) string { return s } }
	v1 := mk(named("approval"))
	ends(t, h.drive(t, v1, "r"), workflow.StatusWaiting)
	h.send(t, v1, "r", "manager-yes")
	ends(t, h.drive(t, v1, "r"), workflow.StatusWaiting)
	h.send(t, v1, "r", "director-no")
	ends(t, h.drive(t, mk(named("manager")), "r"), workflow.StatusChanged, "saved call approval#0 was not reached")
	e := h.drive(t, mk(func(ctx workflow.Ctx) string {
		if workflow.Info(ctx).Version < 2 {
			return "approval"
		}
		return "manager"
	}, workflow.Version(2), workflow.UpgradeFrom(1)), "r")
	ends(t, e, workflow.StatusDone)
	equal(t, "the answers", say(manager, e.out), "[manager-yes manager-yes] director-no")
}

// A plain defer runs on every pass and gives its lock back at a park; a saved
// call in a defer runs once, when the body really ends.
func defersOnPark(t *testing.T, h host, name string) {
	w, plain := newWorld(), 0
	var mu sync.Mutex
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		defer func() { plain++ }()
		defer func() { _ = w.do(ctx, "bye", "bye", "") }()
		if _, err := wait(ctx); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "second", ok)
	})
	for i := range 2 {
		ends(t, h.drive(t, fl, "r"), workflow.StatusWaiting)
		equal(t, "defers and goodbyes at a park", say(plain, w.counts("bye")), say(i+1, "bye 0/0"))
		h.send(t, fl, "r", "yes")
	}
	ends(t, h.drive(t, fl, "r"), workflow.StatusDone)
	equal(t, "defers and goodbyes at the end", say(plain, w.counts("bye")), "3 bye 1/1")
}

// A body that hangs after a change was found is left behind after the grace: the
// run stops as changed, and what the body does later is refused.
func stuckBody(t *testing.T, h host, name string) {
	w := newWorld()
	before := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		if err := w.do(ctx, "charge", "charge", "1"); err != nil {
			return "", err
		}
		return wait(ctx)
	})
	ends(t, h.drive(t, before, "r"), workflow.StatusWaiting)
	h.send(t, before, "r", "yes")
	release, late := make(chan struct{}), make(chan error, 1)
	begun := time.Now()
	ends(t, h.drive(t, define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return "", w.do(ctx, "charge", "charge", "2") })
		<-release // the branch met another input, and never sends anything
		late <- w.do(ctx, "late", "late", "")
		return "", nil
	}), "r"), workflow.StatusChanged, "charge#0 was saved with another input")
	if took := time.Since(begun); took > 20*time.Second { // a grace is 50 milliseconds here
		t.Errorf("the hanging body held the run for %v", took)
	}
	close(release)
	select {
	case err := <-late:
		if err == nil {
			t.Error("a call after its pass ended was made")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the late call did not return")
	}
	equal(t, "requests", w.counts("charge 1", "charge 2", "late"), "charge 1 1/1, charge 2 0/0, late 0/0")
	for _, r := range h.view(t, before, "r").Records {
		if r.ID == "late" {
			t.Errorf("the late call was saved: %+v", r)
		}
	}
}

// A branch taken out of a flow stops the runs that made it, unless the new body
// keeps it for their version. A new run never makes it.
func removedBranch(t *testing.T, h host, name string) {
	w := newWorld()
	text := func(ctx workflow.Ctx) error {
		_, err := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return "", w.do(ctx, "text", "text", "") }).Get(ctx)
		return err
	}
	v1 := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		if err := text(ctx); err != nil {
			return "", err
		}
		return wait(ctx)
	})
	v2 := func(keeps bool) flow {
		return define(name, func(ctx workflow.Ctx, _ string) (string, error) {
			if keeps && workflow.Info(ctx).Version < 2 {
				if err := text(ctx); err != nil {
					return "", err
				}
			}
			if _, err := wait(ctx); err != nil {
				return "", err
			}
			return "", w.do(ctx, "ship", "ship", "")
		}, workflow.Version(2), workflow.UpgradeFrom(1))
	}
	ends(t, h.drive(t, v1, "old"), workflow.StatusWaiting)
	h.send(t, v1, "old", "yes")
	ends(t, h.drive(t, v2(false), "old"), workflow.StatusChanged, "text#0 was not reached")
	equal(t, "the branch taken out", w.counts("text", "ship"), "text 1/1, ship 0/0")
	ends(t, h.drive(t, v2(true), "old"), workflow.StatusDone)
	equal(t, "the branch kept for version 1", w.counts("text", "ship"), "text 1/1, ship 1/1")
	ends(t, h.drive(t, v2(true), "new"), workflow.StatusWaiting)
	h.send(t, v2(true), "new", "yes")
	ends(t, h.drive(t, v2(true), "new"), workflow.StatusDone)
	equal(t, "a new run", w.counts("text", "ship"), "text 1/1, ship 2/2")
}

// Code older than a run's version never takes it: the run stays as it was until
// its own version is back.
func olderCode(t *testing.T, h host, name string) {
	w := newWorld()
	mk := func(v int) flow {
		return define(name, func(ctx workflow.Ctx, _ string) (string, error) {
			if _, err := wait(ctx); err != nil {
				return "", err
			}
			return "", w.do(ctx, "ship", "ship", fmt.Sprint(v))
		}, workflow.Version(v))
	}
	ends(t, h.drive(t, mk(2), "r"), workflow.StatusWaiting)
	h.send(t, mk(2), "r", "yes")
	ends(t, h.drive(t, mk(1), "r"), workflow.StatusQueued)
	equal(t, "on version 1", w.counts("ship 1", "ship 2"), "ship 1 0/0, ship 2 0/0")
	equal(t, "the run's pin", h.view(t, mk(2), "r").Pin, 2)
	ends(t, h.drive(t, mk(2), "r"), workflow.StatusDone)
	equal(t, "on version 2", w.counts("ship 1", "ship 2"), "ship 1 0/0, ship 2 1/1")
}

// A branch in backoff parks alone: the body goes on beside it, and what the body
// did is not done again when the branch comes back.
func parentContinues(t *testing.T, h host, name string) {
	w, tries, passes := newWorld(), 0, 0
	backsOff := make(chan struct{}) // the branch waits for its next try
	h.watch(func(o workflow.Observed) {
		if o.Record.Status == journal.StatusRetry {
			close(backsOff)
		}
	})
	defer h.watch(nil)
	beside := false
	fl := define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		passes++
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Run(ctx, "flaky", func(context.Context) (string, error) {
				if tries++; tries == 1 {
					return "", errors.New("lost")
				}
				return "in", nil
			}, twice)
		})
		if passes == 1 {
			<-backsOff
		}
		if err := w.do(ctx, "prep", "prep", ""); err != nil {
			return "", err
		}
		beside = beside || passes == 1
		return b.Get(ctx)
	})
	e := h.drive(t, fl, "r")
	ends(t, e, workflow.StatusDone)
	equal(t, "output, tries and passes", say(e.out, tries, passes), "in 2 2")
	equal(t, "the body went on in the first pass", beside, true)
	equal(t, "requests", w.counts("prep"), "prep 1/1")
}
