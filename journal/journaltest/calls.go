package journaltest

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// callCases are what one call keeps: its answer, its key, its tries and its end.
var callCases = []suiteCase{
	{"finished calls return their saved results", finishedCallsReturnSavedResults},
	{"a failed try retries under one key and the body never sees it", failedTryRetriesUnderOneKey},
	{"a call with no policy fails at its first failed try", callWithoutPolicyFailsAtFirstTry},
	{"a permanent failure is final and definite", permanentFailureIsFinal},
	{"RetryAfter and Snooze", retryAfterAndSnooze},
	{"a call snoozes at most a hundred times", snoozesHaveALimit},
	{"Until ends tries and snoozes", untilEndsTriesAndSnoozes},
	{"a snooze past its policy's Until fails at once, and one up to it runs again", snoozePastUntilFailsAtOnce},
	{"a snooze past the run's Timeout: the run ends cancelled at the deadline", snoozePastRunTimeoutCancels},
	{"a snooze is not bound by the Timeout of its Do, which bounds each try", snoozeIsNotBoundByTryTimeout},
	{"Timeout ends a try that ignores its context", timeoutEndsTryThatIgnoresContext},
	{"a panic is a failed try", panicIsAFailedTry},
	{"a result comes from its saved bytes on every pass", resultComesFromSavedBytes},
	{"a result that does not encode fails the call for good, outcome unknown", resultThatDoesNotEncodeFailsTheCall},
	{"a plain job retries as a whole and saves nothing", plainJobRetriesAsAWhole},
	{"an Event keeps job retry on and each try writes its own", eventKeepsJobRetryOn},
	{"a body with a saved call is never retried", bodyWithSavedCallIsNeverRetried},
	{"a crash in a call runs it again under its key and is counted", crashInCallRunsItAgain},
	{"a call that kills its worker is abandoned", callThatKillsItsWorkerIsAbandoned},
	{"branches run beside each other and only a failed one runs again", onlyFailedBranchRunsAgain},
	{"a deferred saved call runs once, when the body really ends", deferredCallRunsOnce},
	{"a whole-run Timeout ends the run cancelled", runTimeoutCancels},
	{"another input is another run", anotherInputIsAnotherRun},
	{"a dry run is a run of its own", dryRunIsARunOfItsOwn},
	{"a branch in backoff parks alone: its siblings and the body run on", branchInBackoffParksAlone},
	{"a body that returned waits for a branch in backoff", returnedBodyWaitsForBranchInBackoff},
	{"a stalled worker's writes are refused and its call is the only one that repeats", stalledWorkerIsRefused},
	{"a second pass of a run that a live pass of this process holds is refused", secondPassInOneProcessIsRefused},
	{"a plain job never touches the journal", plainJobNeverTouchesTheJournal},
}

func finishedCallsReturnSavedResults(s *suite) {
	pay, ship := s.plain("pay"), s.plain("ship")
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		a, err := do(ctx, "pay", pay, in)
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "rest", 30*24*time.Hour); err != nil {
			return "", err
		}
		b, err := do(ctx, "ship", ship, in)
		return a + "," + b, err
	})
	s.equal("output", done(s, fl, "o-1", "42"), "pay 42=1,ship 42=2")
	s.equal("charges", s.world.asked("pay 42"), 1)
	s.equal("a done run asked again", done(s, fl, "o-1", "42"), "pay 42=1,ship 42=2")
	s.equal("ships", s.world.asked("ship 42"), 1)
	s.equal("the clock moved past the sleep", s.clock.Now().Sub(epoch) >= 30*24*time.Hour, true)
}

func failedTryRetriesUnderOneKey(s *suite) {
	s.world.failNext("pay", errBoom, errBoom)
	seen := 0
	fl := workflow.Define("retry", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := do(ctx, "pay", s.keyed("pay"), in, attempts(3))
		if err != nil {
			seen++
		}
		return out, err
	})
	s.equal("output", done(s, fl, "r", "7"), "pay 7=1")
	s.equal("failures the body saw", seen, 0)
	s.equal("tries", s.world.asked("pay 7"), 3)
	s.equal("keys", s.world.distinctKeys("pay 7"), 1)
	s.equal("saved tries", s.record("r", "pay#0").Tries, 3)
	s.equal("saved try errors", len(s.record("r", "pay#0").TryErrs), 2)
	s.equal("backoff 1s then 2s", s.clock.Now().Sub(epoch), 3*time.Second)
}

func callWithoutPolicyFailsAtFirstTry(s *suite) {
	s.world.failNext("pay", errBoom)
	fl := workflow.Define("once", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := do(ctx, "pay", s.plain("pay"), in)
		var ce *workflow.CallError
		if !errors.As(err, &ce) || ce.Call() != "pay#0" || ce.Attempts != 1 || ce.Message != "boom" {
			s.Errorf("the body got %#v", err)
		}
		return "", err
	})
	s.equal("error", stops(s, fl, "r", "7", workflow.StatusFailed), "pay#0: boom")
	s.equal("anchor", s.view("r").Anchor, "pay#0")
	s.equal("tries", s.world.asked("pay 7"), 1)
}

func permanentFailureIsFinal(s *suite) {
	s.world.failNext("pay", workflow.Permanent(errBoom))
	fl := workflow.Define("perm", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := do(ctx, "pay", s.plain("pay"), in, attempts(5))
		if !workflow.IsPermanent(err) {
			return "", fmt.Errorf("not permanent: %w", err)
		}
		if err := workflow.Sleep(ctx, "z", time.Hour); err != nil { // the next pass replays the failure
			return "", err
		}
		return err.Error(), nil
	})
	s.equal("the body went on", done(s, fl, "r", "7"), "pay#0: boom")
	s.equal("tries", s.world.asked("pay 7"), 1)
	s.equal("definite", s.record("r", "pay#0").Definite, true)
}

func retryAfterAndSnooze(s *suite) {
	s.world.failNext("pay", workflow.RetryAfter(time.Hour, errBoom), workflow.Snooze(2*time.Hour), workflow.Snooze(3*time.Hour))
	fl := workflow.Define("later", func(ctx workflow.Ctx, in string) (string, error) {
		return do(ctx, "pay", s.plain("pay"), in, attempts(2))
	})
	done(s, fl, "r", "7")
	s.equal("waited", s.clock.Now().Sub(epoch), 6*time.Hour)
	r := s.record("r", "pay#0")
	s.equal("a snooze is not a try", fmt.Sprint(r.Tries, r.Snoozes), "2 2")
}

func snoozesHaveALimit(s *suite) {
	n := 0
	fl := workflow.Define("doze", func(ctx workflow.Ctx, in string) (int, error) {
		return workflow.Run(ctx, "wait", func(context.Context) (int, error) { n++; return 0, workflow.Snooze(time.Minute) })
	})
	err := stops(s, fl, "r", "", workflow.StatusFailed)
	s.equal("runs", n, 101)
	s.equal("message", strings.Contains(err.Error(), "snoozed 100 times, the most a call may"), true)
}

func untilEndsTriesAndSnoozes(s *suite) {
	s.world.failNext("a", errBoom, errBoom, errBoom, errBoom, errBoom, errBoom, errBoom)
	s.world.failNext("b", workflow.Snooze(24*time.Hour))
	until := workflow.Retry(workflow.RetryPolicy{Initial: time.Minute, Max: time.Minute, Until: 3 * time.Minute})
	fl := workflow.Define("until", func(ctx workflow.Ctx, id string) (string, error) { return do(ctx, id, s.plain(id), "x", until) })
	stops(s, fl, "r1", "a", workflow.StatusFailed)
	s.equal("tries before the deadline", s.world.asked("a x"), 3)
	stops(s, fl, "r2", "b", workflow.StatusFailed)
	s.equal("a snooze past the deadline", s.world.asked("b x"), 1)
}

func snoozePastUntilFailsAtOnce(s *suite) {
	for _, c := range []struct {
		run    string
		d      time.Duration
		tries  int
		waited time.Duration
	}{{"past", 3 * time.Minute, 1, 0}, {"before", 3*time.Minute - time.Second, 2, 3*time.Minute - time.Second}} {
		s.world.failNext(c.run, workflow.Snooze(c.d))
		fl := workflow.Define("until", func(ctx workflow.Ctx, id string) (string, error) {
			return do(ctx, id, s.plain(id), "x", workflow.Retry(workflow.RetryPolicy{Until: 3 * time.Minute}))
		})
		began := s.clock.Now()
		if c.tries == 1 {
			stops(s, fl, c.run, c.run, workflow.StatusFailed)
		} else {
			done(s, fl, c.run, c.run)
		}
		s.equal("tries, a snooze "+c.run, s.world.asked(c.run+" x"), c.tries)
		s.equal("waited, a snooze "+c.run, s.clock.Now().Sub(began), c.waited)
	}
}

func snoozePastRunTimeoutCancels(s *suite) {
	s.world.failNext("quota", workflow.Snooze(48*time.Hour))
	n := 0
	for run, fl := range map[string]workflow.Flow[string, string]{
		"call": workflow.Define("snoozer", func(ctx workflow.Ctx, in string) (string, error) {
			return do(ctx, "quota", s.plain("quota"), in)
		}, workflow.Timeout(24*time.Hour)),
		"job": workflow.Define("snoozer-job", func(workflow.Ctx, string) (string, error) {
			n++
			return "", workflow.Snooze(48 * time.Hour)
		}, workflow.Timeout(24*time.Hour)),
	} {
		began := s.clock.Now()
		stops(s, fl, run, "x", workflow.StatusCancelled, workflow.ErrCancelled, workflow.ErrTimeout)
		s.equal(run+" ended at the deadline", s.clock.Now().Sub(began), 24*time.Hour)
	}
	s.equal("tries of the call and the job", fmt.Sprint(s.world.asked("quota x"), n), "1 1")
}

func snoozeIsNotBoundByTryTimeout(s *suite) {
	s.world.failNext("quota", workflow.Snooze(48*time.Hour))
	fl := workflow.Define("snoozer", func(ctx workflow.Ctx, in string) (string, error) {
		return do(ctx, "quota", s.plain("quota"), in, workflow.Timeout(time.Hour))
	})
	done(s, fl, "r", "x")
	s.equal("tries", s.world.asked("quota x"), 2)
	s.equal("waited", s.clock.Now().Sub(epoch), 48*time.Hour)
}

func timeoutEndsTryThatIgnoresContext(s *suite) {
	block := make(chan struct{})
	defer close(block)
	fl := workflow.Define("hang", func(ctx workflow.Ctx, _ string) (int, error) {
		return workflow.Run(ctx, "hang", func(context.Context) (int, error) { <-block; return 1, nil }, workflow.Timeout(20*time.Millisecond))
	})
	stops(s, fl, "r", "", workflow.StatusFailed, workflow.ErrTimeout)
}

func panicIsAFailedTry(s *suite) {
	n := 0
	fl := workflow.Define("panics", func(ctx workflow.Ctx, _ string) (int, error) {
		return workflow.Run(ctx, "p", func(context.Context) (int, error) {
			if n++; n == 1 {
				panic("nil reply")
			}
			return n, nil
		}, attempts(2))
	})
	s.equal("output", done(s, fl, "r", ""), 2)
	body := workflow.Define("panics-body", func(ctx workflow.Ctx, _ string) (int, error) {
		_ = workflow.Event(ctx, "e", "about to")
		if _, err := workflow.Run(ctx, "x", func(context.Context) (int, error) { return 1, nil }); err != nil {
			return 0, err
		}
		panic("in the body")
	})
	err := stops(s, body, "r2", "", workflow.StatusFailed)
	s.equal("the panic is named", strings.Contains(err.Error(), "in the body"), true)
}

func resultComesFromSavedBytes(s *suite) {
	type lossy struct {
		Kept string
		lost string
	}
	var seen []string
	fl := workflow.Define("lossy", func(ctx workflow.Ctx, _ string) (string, error) {
		v, err := workflow.Run(ctx, "v", func(context.Context) (lossy, error) { return lossy{"a", "b"}, nil })
		if err != nil {
			return "", err
		}
		seen = append(seen, v.Kept+v.lost)
		if err := workflow.Sleep(ctx, "z", time.Hour); err != nil {
			return "", err
		}
		return "", nil
	})
	done(s, fl, "r", "")
	s.equal("what each pass saw", fmt.Sprint(seen), "[a a]")
}

func resultThatDoesNotEncodeFailsTheCall(s *suite) {
	n := 0
	fl := workflow.Define("chan", func(ctx workflow.Ctx, _ string) (int, error) {
		_, err := workflow.Run(ctx, "c", func(context.Context) (chan int, error) { n++; return make(chan int), nil }, attempts(5))
		return 0, err
	})
	stops(s, fl, "r", "", workflow.StatusFailed)
	s.equal("runs", n, 1)
	s.equal("unknown", s.record("r", "c#0").Unknown(), true)
}

func plainJobRetriesAsAWhole(s *suite) {
	var keys []string
	fl := workflow.Define("job", func(ctx workflow.Ctx, in string) (string, error) {
		k, ok := workflow.CallKey(ctx)
		if !ok {
			return "", errors.New("no body key")
		}
		keys = append(keys, k)
		if len(keys) < 3 {
			return "", errBoom
		}
		return in, nil
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Initial: time.Minute}))
	s.equal("output", done(s, fl, "j", "x"), "x")
	s.equal("one key", keys[0] == keys[1] && keys[1] == keys[2] && strings.HasSuffix(keys[0], "/~body"), true)
	s.equal("records", len(s.view("j").Records), 0)
	s.equal("waited 1m then 2m", s.clock.Now().Sub(epoch), 3*time.Minute)
}

func eventKeepsJobRetryOn(s *suite) {
	n := 0
	fl := workflow.Define("job", func(ctx workflow.Ctx, _ string) (int, error) {
		n++
		if err := workflow.Event(ctx, fmt.Sprintf("try-%d", n), "trying"); err != nil {
			return 0, err
		}
		if n < 2 {
			return 0, errBoom
		}
		return n, nil
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 2}))
	s.equal("output", done(s, fl, "j", ""), 2)
	v := s.view("j")
	s.equal("current events", len(v.Records), 1)
	s.equal("the failed try's events are history", len(v.Past), 1)
}

func bodyWithSavedCallIsNeverRetried(s *suite) {
	n := 0
	fl := workflow.Define("flow", func(ctx workflow.Ctx, _ string) (int, error) {
		n++
		if _, err := do(ctx, "a", s.plain("a"), "x"); err != nil {
			return 0, err
		}
		return 0, errBoom
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 5}))
	stops(s, fl, "f", "", workflow.StatusFailed)
	s.equal("passes", n, 1)
}

func crashInCallRunsItAgain(s *suite) {
	ctx, id := context.Background(), journal.RunID("r")
	var key string
	fl := workflow.Define("crash", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Run(ctx, "k", func(ctx context.Context) (string, error) { key, _ = workflow.CallKey(ctx); return "ok", nil })
	})
	b, err := s.store.Begin(ctx, s.begin(fl, "r", "7"))
	if err != nil {
		s.Fatal(err)
	}
	rec := journal.Record{Key: "k#0", ID: "k", Kind: journal.KindRun, Status: journal.StatusRunning, Attempt: 1}
	if err := s.store.Put(ctx, id, b.Lease, rec); err != nil {
		s.Fatal(err)
	}
	s.reopen() // the worker died inside the call
	s.equal("output", done(s, fl, "r", "7"), "ok")
	s.equal("reclaims", s.record("r", "k#0").Reclaims, 1)
	s.equal("key", key, b.Instance+"/k~a1")
	if err := s.store.Put(ctx, id, b.Lease, rec); !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("the dead worker's write: %v", err)
	}
}

func callThatKillsItsWorkerIsAbandoned(s *suite) {
	ctx, id := context.Background(), journal.RunID("r")
	calls := 0
	fl := workflow.Define("kills", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Run(ctx, "k", func(context.Context) (string, error) { calls++; return "ok", nil })
	})
	for i := range 5 {
		b, err := s.store.Begin(ctx, s.begin(fl, "r", "7"))
		if err != nil {
			s.Fatal(err)
		}
		if i == 0 {
			if err := s.store.Put(ctx, id, b.Lease, journal.Record{Key: "k#0", ID: "k", Kind: journal.KindRun, Status: journal.StatusRunning, Attempt: 1}); err != nil {
				s.Fatal(err)
			}
		}
		s.reopen()
	}
	stops(s, fl, "r", "7", workflow.StatusFailed)
	s.equal("code", s.record("r", "k#0").Err.Code, "abandoned")
	s.equal("runs", calls, 0)
}

func onlyFailedBranchRunsAgain(s *suite) {
	s.world.failNext("b", errBoom)
	fl := workflow.Define("fan", func(ctx workflow.Ctx, _ string) (string, error) {
		var fs []*workflow.Future[string]
		for _, n := range []string{"a", "b", "c"} {
			fs = append(fs, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, n, s.plain(n), "x", attempts(2)) }))
		}
		out := ""
		for _, f := range fs {
			v, err := f.Get(ctx)
			if err != nil {
				return "", err
			}
			out += strings.Fields(v)[0]
		}
		return out, nil
	})
	s.equal("output", done(s, fl, "r", ""), "abc")
	s.equal("requests", fmt.Sprint(s.world.asked("a x"), s.world.asked("b x"), s.world.asked("c x")), "1 2 1")
}

func deferredCallRunsOnce(s *suite) {
	defers := 0
	fl := workflow.Define("defer", func(ctx workflow.Ctx, _ string) (string, error) {
		defer func() { defers++ }()
		defer func() { _, _ = do(ctx, "bye", s.plain("bye"), "x") }()
		if err := workflow.Sleep(ctx, "z", time.Hour); err != nil {
			return "", err
		}
		if s.world.asked("bye x") > 0 {
			return "", errors.New("it ran while the run only parked")
		}
		return "ok", nil
	})
	done(s, fl, "r", "")
	s.equal("goodbyes", s.world.asked("bye x"), 1)
	s.equal("defers run on every pass", defers, 2)
}

func runTimeoutCancels(s *suite) {
	fl := workflow.Define("slow", func(ctx workflow.Ctx, _ string) (string, error) {
		return "", workflow.Sleep(ctx, "z", 48*time.Hour)
	}, workflow.Timeout(24*time.Hour))
	stops(s, fl, "r", "", workflow.StatusCancelled, workflow.ErrCancelled, workflow.ErrTimeout)
	s.equal("ended at the deadline", s.clock.Now().Sub(epoch), 24*time.Hour)
}

func anotherInputIsAnotherRun(s *suite) {
	fl := workflow.Define("ship", func(ctx workflow.Ctx, who string) (string, error) { return do(ctx, "ship", s.plain("ship"), who) })
	done(s, fl, "order-42", "alice")
	if _, err := inline(s, fl, "order-42", "bob"); !errors.Is(err, workflow.ErrKeyConflict) || !errors.Is(err, workflow.ErrExists) {
		s.Fatalf("bob's input on alice's run: %v", err)
	}
	s.equal("shipped to bob", s.world.asked("ship bob"), 0)
}

func dryRunIsARunOfItsOwn(s *suite) {
	fl := workflow.Define("deploy", func(ctx workflow.Ctx, in string) (string, error) {
		now, err := workflow.Run(ctx, "now", func(context.Context) (string, error) { return "noon", nil }, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "z", time.Hour); err != nil {
			return "", err
		}
		_, err = do(ctx, "push", s.plain("push"), in)
		if errors.Is(err, workflow.ErrNoDryRun) {
			return now + " rehearsed", nil
		}
		return now + " pushed", err
	})
	s.equal("rehearsal", done(s, fl, "d-42", "x", workflow.DryRun()), "noon rehearsed")
	s.equal("pushes", s.world.asked("push x"), 0)
	s.equal("the real run", done(s, fl, "d-42", "x"), "noon pushed")
	s.equal("pushes", s.world.asked("push x"), 1)
}

func branchInBackoffParksAlone(s *suite) {
	s.world.failNext("flaky", errBoom)
	passes := 0
	fl := workflow.Define("fan", func(ctx workflow.Ctx, _ string) (string, error) {
		passes++
		a := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "flaky", s.plain("flaky"), "x", attempts(2)) })
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "steady", s.plain("steady"), "x") })
		if _, err := b.Get(ctx); err != nil {
			return "", err
		}
		if _, err := do(ctx, "body", s.plain("body"), "x"); err != nil {
			return "", err
		}
		if passes == 1 && s.world.asked("body x") != 1 {
			return "", errors.New("the body did not go on")
		}
		return a.Get(ctx)
	})
	done(s, fl, "r", "")
	s.equal("requests", fmt.Sprint(s.world.asked("flaky x"), s.world.asked("steady x"), s.world.asked("body x")), "2 1 1")
	s.equal("passes", passes, 2)
}

func returnedBodyWaitsForBranchInBackoff(s *suite) {
	s.world.failNext("side", errBoom)
	fl := workflow.Define("fan", func(ctx workflow.Ctx, _ string) (string, error) {
		workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "side", s.plain("side"), "x", attempts(2)) })
		return "ok", nil
	})
	s.equal("output", done(s, fl, "r", ""), "ok")
	s.equal("the branch finished", s.record("r", "side#0").Status, journal.StatusDone)
}

func stalledWorkerIsRefused(s *suite) {
	entered, release, first := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	stall := true
	fl := workflow.Define("stall", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "before", s.plain("before"), in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "charge", hook{s.keyed("charge"), func() {
			if stall { // read and written before the second worker starts
				stall = false
				close(entered)
				<-release
			}
		}}, in)
	})
	go func() { _, err := inline(s, fl, "r", "7"); first <- err }()
	<-entered // the first worker stands still inside the call, past its lease
	f, forgets := s.store.(interface{ Forget() })
	if !forgets { // one process holds the store: another pass of the run is refused while the first lives (design question 40)
		_, err := inline(s, fl, "r", "7")
		close(release)
		ferr := <-first
		if !errors.Is(err, journal.ErrLeaseLost) {
			s.Errorf("a second pass in the process of the first: %v", err)
		}
		if ferr != nil {
			s.Errorf("the first worker: %v", ferr)
		}
		s.equal("one key, one charge", fmt.Sprint(s.world.distinctKeys("charge 7"), s.world.count("charge 7")), "1 1")
		return
	}
	f.Forget() // the first worker's process is gone, as far as the store can tell, and its writes reach the store still
	s.equal("the second worker finishes", done(s, fl, "r", "7"), "charge 7=2")
	close(release)
	if err := <-first; !errors.Is(err, journal.ErrLeaseLost) {
		s.Fatalf("the first worker: %v", err)
	}
	s.equal("requests", fmt.Sprint(s.world.asked("before 7"), s.world.asked("charge 7")), "1 2")
	s.equal("one key, one charge", fmt.Sprint(s.world.distinctKeys("charge 7"), s.world.count("charge 7")), "1 1")
}

// Two calls of RunInline for one run in one process, the second while the
// first is inside a call: the second is refused, so the call never runs
// twice and the first finishes (design question 40).
func secondPassInOneProcessIsRefused(s *suite) {
	entered, release, first := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var calls atomic.Int32
	fl := workflow.Define("twice", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", hook{s.plain("charge"), func() {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
		}}, in)
	})
	go func() { _, err := inline(s, fl, "r", "7"); first <- err }()
	<-entered
	_, err := inline(s, fl, "r", "7")
	close(release)
	if !errors.Is(err, journal.ErrLeaseLost) {
		s.Errorf("the second pass: %v", err)
	}
	if err := <-first; err != nil {
		s.Fatalf("the first pass: %v", err)
	}
	s.equal("the charge ran", s.world.count("charge 7"), 1)
	done(s, fl, "r", "7") // then the run is free again
}

func plainJobNeverTouchesTheJournal(s *suite) {
	c := &counting{InlineStore: s.store}
	s.store = c
	fl := workflow.Define("job", func(_ workflow.Ctx, in string) (string, error) { return in, nil })
	done(s, fl, "j", "x")
	s.equal("reads and writes", c.n, 0)
}

// hook is an action that does something before it asks the provider.
type hook struct {
	action
	before func()
}

func (h hook) Run(ctx context.Context, in string) (string, error) {
	h.before()
	return h.action.Run(ctx, in)
}

// counting counts the journal operations of passes.
type counting struct {
	journal.InlineStore
	n int
}

func (c *counting) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	c.n++
	return c.InlineStore.Snapshot(ctx, run)
}

func (c *counting) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	c.n++
	return c.InlineStore.Put(ctx, run, l, recs...)
}

// begin is the Begin of a flow's run with a string input, as RunInline makes
// it.
func (s *suite) begin(fl workflow.Definition, run, in string) journal.BeginRequest {
	b := fmt.Appendf(nil, "%q", in)
	return journal.BeginRequest{Run: journal.RunID(run), Flow: fl.Name(), Version: fl.Version(), Input: b, InputFP: fmt.Sprintf("sha256:%x", sha256.Sum256(b)), KeyHash: "sha256", Now: s.clock.Now()}
}

// reopen lets another process take over, when the store outlives one.
func (s *suite) reopen() {
	if s.h.Reopen != nil {
		s.store = s.h.Reopen(s.T, s.store)
	} else if f, ok := s.store.(interface{ Forget() }); ok { // the process that held its runs is gone, and its holds with it
		f.Forget()
	}
}
