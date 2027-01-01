package contracttest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// waits is an action that changes nothing outside the run, yet must not run
// in a rehearsal: it waits on something only a real run made.
type waits struct{ real, dry *int }

func (waits) Name() string   { return "waits" }
func (waits) NoEffect() bool { return true }
func (w waits) Run(context.Context, string) (string, error) {
	*w.real++
	return "up", nil
}
func (waits) CanDryRun() bool { return true }
func (w waits) DryRun(context.Context, string) (string, error) {
	*w.dry++
	return "up", nil
}

// An action with no effect is saved as one, apart from a read-only action: a
// rehearsal calls its dry run, never the action for real.
func TestAnActionWithNoEffect(t *testing.T) {
	var real, dry int
	act := waits{&real, &dry}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "healthy", act, "app")
	})
	st := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(context.Background(), fl, "", workflow.Store(st), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	v, err := st.View(context.Background(), "r")
	if err != nil || len(v.Records) != 1 {
		t.Fatalf("%v, saved %+v", err, v.Records)
	}
	if r := v.Records[0]; !r.NoEffect || r.ReadOnly || r.Keyed {
		t.Fatalf("saved %+v", r)
	}
	if _, err := workflow.RunInline(context.Background(), fl, "", workflow.DryRun()); err != nil {
		t.Fatal(err)
	}
	if real != 1 || dry != 1 {
		t.Fatalf("ran %d for real and %d dry", real, dry)
	}
}

func TestJitterStaysBelowMax(t *testing.T) {
	for range 50 {
		var at []time.Time
		ck := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		fl := workflow.Define("job", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "a", func(context.Context) (int, error) { at = append(at, ck.Now()); return 0, errors.New("x") },
				workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Hour, Max: time.Hour, Jitter: 0.2}))
		})
		_, _ = workflow.RunInline(context.Background(), fl, 1, workflow.Clock(ck))
		if d := at[1].Sub(at[0]); d > time.Hour {
			t.Fatalf("Max is 1h, the delay %v", d)
		}
	}
}

// The longest delay there is, with jitter, is still a delay.
func TestJitterOfTheLongestDelay(t *testing.T) {
	for range 50 {
		var at []time.Time
		ck := clock.NewFake(startOf2026)
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "a", func(context.Context) (int, error) { at = append(at, ck.Now()); return 0, errors.New("x") },
				workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: math.MaxInt64, Jitter: 0.2}))
		})
		_, _ = workflow.RunInline(bg, fl, 1, workflow.Clock(ck))
		if len(at) != 2 || at[1].Sub(at[0]) < time.Hour {
			t.Fatalf("no delay: %v", at)
		}
	}
}

// A snooze that does not fit fails the call for good, and its After sees that
// failure, not a snooze, with the real count.
func TestASnoozeThatDoesNotFitIsAFailure(t *testing.T) {
	codes := workflow.NewErrorCodes()
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) {
			return "", workflow.Snooze(time.Hour)
		}), "x", workflow.Retry(workflow.RetryPolicy{Until: time.Minute}))
	})
	var seen []workflow.CallResult
	h := workflow.Hooks{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) { seen = append(seen, r) }}
	_, err := workflow.RunInline(bg, fl, "x", workflow.WithErrors(codes), workflow.Hook(h))
	if err == nil || !strings.Contains(err.Error(), "past its policy's Until after 0 snoozes") {
		t.Fatalf("run: %v", err)
	}
	if len(seen) != 1 || seen[0].Snoozed || seen[0].Err == nil || codes.Code(seen[0].Err) == "snooze" ||
		!strings.Contains(seen[0].Err.Error(), "past its policy") {
		t.Fatalf("After %+v", seen)
	}
}

// A call that was never sent stays a definite no when its policy's DelayFor
// panics, as when it does not.
func TestAnUnsentCallStaysDefinite(t *testing.T) {
	for _, bad := range []bool{false, true} {
		p := workflow.RetryPolicy{Until: time.Minute, Initial: time.Hour}
		if bad {
			p.DelayFor = func(error) (time.Duration, bool) { boom("DelayFor"); return 0, false }
		}
		ran := 0
		r := runOn(journal.WithCodec(journal.NewMemoryJournal(), unsealable{}), bodyFlow(func(c workflow.Ctx) (string, error) {
			return workflow.Do(c, "d", keyedAct("a", func(context.Context, string) (string, error) { ran++; return "", nil }), "x", workflow.Retry(p))
		}))
		if rec := r.clean(t).view.Records[0]; rec.Status != journal.StatusFailed || !rec.Definite || ran != 0 || !strings.Contains(rec.Err.Msg, "nothing was sent") {
			t.Errorf("DelayFor panics %v: ran %d, %s, definite %v, %s", bad, ran, rec.Status, rec.Definite, firstLine(r.err))
		}
	}
}

// dyingJournal fails every write from when dead is set: the process died.
type dyingJournal struct {
	journal.Journal
	dead *bool
}

func (d dyingJournal) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	if *d.dead {
		return errors.New("gone")
	}
	return d.Journal.Put(ctx, run, l, recs...)
}

// Every way up to three tries can end before a last definite no, as a Do and as
// a plain job's body, against the rule of 4.7 and 4.8: with no key, with one that
// each try reads, with one that the no comes before, and with one that a Do declares
// and never reads.
func TestEveryWayThreeTriesEnd(t *testing.T) {
	ways := []string{"lost", "snooze", "panic", "timeout", "stop", "crash", "crash-late"}
	var seqs [][]string
	var grow func(s []string)
	grow = func(s []string) {
		seqs = append(seqs, append([]string(nil), s...))
		if len(s) < 3 {
			for _, w := range ways {
				grow(append(append([]string(nil), s...), w))
			}
		}
	}
	grow(nil)
	n := 0
	for _, seq := range seqs {
		for _, asJob := range []bool{false, true} {
			for _, key := range []string{"none", "read", "no first", "never read"} {
				keyed := key != "none"
				if asJob && key == "never read" { // a body declares nothing: this is one without a key
					continue
				}
				n++
				st := journal.NewMemoryJournal()
				try := 0
				dead := false
				var stop context.CancelFunc
				act := func(ctx context.Context) (string, error) {
					try++
					if key == "read" || key == "no first" && try <= len(seq) {
						workflow.CallKey(ctx)
					}
					if try > len(seq) {
						return "", workflow.Permanent(errors.New("no"))
					}
					switch seq[try-1] {
					case "snooze":
						return "", workflow.Snooze(0)
					case "panic":
						panic("boom")
					case "timeout":
						return "", context.DeadlineExceeded
					case "stop":
						stop()
						return "", ctx.Err()
					case "crash":
						dead = true
						return "", errors.New("lost")
					case "crash-late":
						dead = true
						return "x", nil
					}
					return "", errors.New("lost")
				}
				retry := workflow.RetryPolicy{Attempts: 10, Initial: time.Nanosecond, Max: time.Nanosecond}
				fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
					if asJob {
						return act(ctx)
					}
					return workflow.Do(ctx, "a", tryAct(keyed, act), in)
				}, workflow.Retry(retry), workflow.JobRetry(retry))
				now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
				var v journal.View
				for i := 0; i < 12; i++ {
					now = now.Add(time.Hour)
					b, err := st.Begin(bg, journal.BeginRequest{
						Run:     "r",
						Flow:    "f",
						Version: 1,
						Input:   []byte(`"x"`),
						InputFP: "x",
						KeyHash: "sha256",
						Codec:   "json",
						Now:     now,
					})
					if err != nil {
						t.Fatal(err)
					}
					if b.Lease == (journal.Lease{}) {
						break
					}
					ctx, cancel := context.WithCancel(bg)
					stop, dead = cancel, false
					at := now
					res := fl.Pass(ctx, journal.PassRequest{Run: "r", Pass: "p", Lease: b.Lease, Journal: dyingJournal{st, &dead}, Begun: b, Now: now,
						Clock: func(context.Context) (time.Time, error) { return at, nil }})
					cancel()
					if !dead {
						if _, err := st.Settle(bg, b.Lease, res.Settlement("r", now)); err != nil {
							t.Fatal(err)
						}
					}
				}
				v, _ = st.View(bg, "r")
				if v.Status != journal.RunFailed || try != len(seq)+1 {
					t.Fatalf("%v job %v key %s: %s after %d tries: %+v", seq, asJob, key, v.Status, try, v.Err)
				}
				crashed := false // a try that was cut off saved nothing of what it did
				for _, w := range seq {
					crashed = crashed || w == "crash" || w == "crash-late"
				}
				unknown := len(seq) > 0 && key != "read" || asJob && crashed // only a no under the key settles a try
				got := v.BodyEnd != journal.BodyNo
				if !asJob {
					got = v.Records[0].Unknown()
					if v.Records[0].Declined() == got {
						t.Errorf("%v: neither or both", seq)
					}
				}
				if got != unknown || (len(v.Stands()) > 0) != unknown {
					t.Errorf("tries %v, job %v, key %s: unknown %v, stands %d; want unknown %v", seq, asJob, key, got, len(v.Stands()), unknown)
				}
			}
		}
	}
	t.Logf("%d histories", n)
}

// A Do or a job whose first try sent no key and got no answer, whose second read
// its key and got none either, and whose third said no: the first may have acted.
func TestAKeyReadFromTheSecondTry(t *testing.T) {
	for _, asJob := range []bool{false, true} {
		st, try := journal.NewMemoryJournal(), 0
		act := func(ctx context.Context) (string, error) {
			try++
			if try > 1 {
				workflow.CallKey(ctx)
			}
			if try > 2 {
				return "", workflow.Permanent(errors.New("no"))
			}
			return "", errors.New("lost")
		}
		retry := workflow.RetryPolicy{Attempts: 10, Initial: time.Nanosecond, Max: time.Nanosecond}
		fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
			if asJob {
				return act(ctx)
			}
			return workflow.Do(ctx, "a", tryAct(false, act), in)
		}, workflow.Retry(retry), workflow.JobRetry(retry))
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		for i := 0; i < 6; i++ {
			now = now.Add(time.Hour)
			at := now
			b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), InputFP: "x", KeyHash: "sha256", Codec: "json", Now: now})
			if err != nil {
				t.Fatal(err)
			}
			if b.Lease == (journal.Lease{}) {
				break
			}
			res := fl.Pass(bg, journal.PassRequest{Run: "r", Pass: "p", Lease: b.Lease, Journal: st, Begun: b, Now: now,
				Clock: func(context.Context) (time.Time, error) { return at, nil }})
			if _, err := st.Settle(bg, b.Lease, res.Settlement("r", now)); err != nil {
				t.Fatal(err)
			}
		}
		v, _ := st.View(bg, "r")
		if v.Status != journal.RunFailed || try != 3 {
			t.Fatalf("job %v: %s after %d tries", asJob, v.Status, try)
		}
		if len(v.Stands()) == 0 {
			t.Errorf("job %v: the first try may have acted and nothing says so: end %v, records %+v", asJob, v.BodyEnd, v.Records)
		}
	}
}

// A job charges under its key and loses the reply. Then it finds the customer closed
// and says a definite no before it reads the key: in the next try, or in the attempt
// after a reset. The charge may stand, so the next one goes out under the same key.
func TestANoBeforeTheKeyIsNoAnswerToTheCharge(t *testing.T) {
	for name, tries := range map[string]int{"in the next try": 3, "after a reset": 1} {
		st, n := journal.NewMemoryJournal(), 0
		var sent []string
		job := workflow.Define("bill", func(ctx workflow.Ctx, _ string) (string, error) {
			if n++; n == 2 {
				return "", workflow.Permanent(errors.New("the customer is closed"))
			}
			key, _ := workflow.CallKey(ctx)
			if sent = append(sent, key); n == 1 {
				return "", errors.New("the reply was lost")
			}
			return "charged", nil
		}, workflow.JobRetry(workflow.RetryPolicy{Attempts: tries, Initial: time.Nanosecond}))
		run := func(more ...workflow.InlineOption) (string, error) {
			return workflow.RunInline(bg, job, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...)
		}
		again := workflow.ResetFrom(journal.FromBody)
		_, err := run()
		if n == 1 {
			_, err = run(again)
		}
		if n != 2 || err == nil {
			t.Fatalf("%s: %d tries, %v", name, n, err)
		}
		v, err := st.View(bg, "r")
		if err != nil {
			t.Fatal(err)
		}
		if len(v.Stands()) != 1 {
			t.Errorf("%s: the charge may stand, and the run says %+v", name, v.Stands())
		}
		if out, err := run(again); err != nil || out != "charged" {
			t.Fatalf("%s: %q, %v", name, out, err)
		}
		if len(sent) != 2 || sent[0] != sent[1] {
			t.Errorf("%s: the charges went out under %q, want one key", name, sent)
		}
	}
}

type readAct struct{ funcAct[string, string] }

func (readAct) ReadOnly() bool { return true }

// A call that only reads may be lost and asked again: its last answer is the
// whole truth, and a child that only read says so to its parent's record.
func TestACallThatOnlyReadsIsNeverUnsure(t *testing.T) {
	st, try := journal.NewMemoryJournal(), 0
	look := readAct{tryAct(false, func(context.Context) (string, error) {
		if try++; try == 1 {
			return "", errors.New("lost")
		}
		return "", workflow.Permanent(errors.New("no such order"))
	})}
	child := workflow.Define("reader", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "look", look, in, workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Nanosecond}))
	})
	fl := workflow.Define("asks", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "reader", child, in) })
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
	v, err := st.View(bg, "r")
	if err != nil {
		t.Fatal(err)
	}
	call := v.Records[0]
	if try != 2 || !call.NoEffect || !call.Declined() {
		t.Errorf("after %d tries the call to a child that only read: no effect %v, a definite no %v", try, call.NoEffect, call.Declined())
	}
	c, err := st.View(bg, v.Children[0].Run)
	if err != nil {
		t.Fatal(err)
	}
	if look := c.Records[0]; look.Unsure || !look.Declined() {
		t.Errorf("the lookup is unsure %v, a definite no %v", look.Unsure, look.Declined())
	}
}

// A snoozed try is no failed one: its saved error carries the built-in code
// snooze, live and rebuilt alike, an After sees Snoozed, and an Observer sees
// the record's status snooze. A failed try has neither.
func TestSnoozeIsNoFailure(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if got := codes.Code(workflow.Snooze(time.Minute)); got != "snooze" {
		t.Fatalf("a live Snooze reads %q", got)
	}
	n := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "a", keyedAct("a", func(context.Context, string) (string, error) {
			n++
			switch n {
			case 1:
				return "", workflow.Snooze(time.Minute)
			case 2:
				return "", errors.New("down")
			}
			return in, nil
		}), "x", workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second}))
	})
	type seen struct {
		snoozed bool
		code    string
	}
	var afters []seen
	var statuses []string
	h := workflow.Hooks{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
		afters = append(afters, seen{r.Snoozed, codes.Code(r.Err)})
		if s, ok := r.Err.(savedForm); ok && s.SavedCode() != codes.Code(r.Err) {
			t.Errorf("saved %q, rebuilt %q", s.SavedCode(), codes.Code(r.Err))
		}
	}}
	watch := func(o workflow.Observed) {
		if o.Record.Key == "a#0" {
			statuses = append(statuses, string(o.Record.Status))
		}
	}
	out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(h), workflow.WithErrors(codes), workflow.Clock(clock.NewFake(startOf2026)), workflow.Observe(watch))
	if out != "x" || err != nil {
		t.Fatalf("%q %v", out, err)
	}
	want := []seen{{true, "snooze"}, {false, ""}, {false, ""}}
	if len(afters) != len(want) {
		t.Fatalf("Afters %v, want %v", afters, want)
	}
	for i := range want {
		if afters[i] != want[i] {
			t.Errorf("try %d: %+v, want %+v", i, afters[i], want[i])
		}
	}
	if !strings.Contains(strings.Join(statuses, ","), string(journal.StatusSnooze)) ||
		!strings.Contains(strings.Join(statuses, ","), string(journal.StatusRetry)) {
		t.Errorf("record statuses %v", statuses)
	}
}

// A policy that cannot be meant is refused where it is given, before anything
// runs: at Define, and by the call that has it. The zero policy is no retry.
func TestAPolicyThatNeverRetriesIsRefused(t *testing.T) {
	for name, p := range map[string]workflow.RetryPolicy{
		"only delays":       {Initial: time.Second, Max: time.Minute},
		"only a jitter":     {Jitter: 0.2},
		"only DelayFor":     {DelayFor: func(error) (time.Duration, bool) { return time.Second, true }},
		"Attempts below 0":  {Attempts: -1},
		"a delay below 0":   {Attempts: 3, Initial: -time.Second},
		"a longest below 0": {Attempts: 3, Max: -time.Second},
		"a jitter below 0":  {Attempts: 3, Initial: time.Second, Jitter: -0.2},
		"a jitter of 20":    {Attempts: 3, Initial: time.Second, Jitter: 20}, // for 20%
		"a jitter of NaN":   {Attempts: 3, Initial: time.Second, Jitter: math.NaN()},
	} {
		body := func(workflow.Ctx, string) (string, error) { return "", nil }
		for where, opt := range map[string]workflow.DefineOption{"Retry": workflow.Retry(p), "JobRetry": workflow.JobRetry(p)} {
			if err := workflow.Define("f", body, opt).Err(); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), where) {
				t.Errorf("%s, %s on Define: %v, want ErrMisuse", name, where, err)
			}
		}
		did := 0
		work := func(context.Context) (int, error) { did++; return 1, nil }
		calls := map[string]func(workflow.Ctx) error{
			"Run": func(ctx workflow.Ctx) error { _, err := workflow.Run(ctx, "a", work, workflow.Retry(p)); return err },
			"Do": func(ctx workflow.Ctx) error {
				_, err := workflow.Do(ctx, "a", keyedAct("e", func(ctx context.Context, _ string) (int, error) { return work(ctx) }), "1", workflow.Retry(p))
				return err
			},
		}
		for where, call := range calls {
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { _ = call(ctx); return "went on", nil })
			if _, err := workflow.RunInline(bg, fl, ""); !errors.Is(err, workflow.ErrMisuse) || did != 0 {
				t.Errorf("%s on %s: %v after %d calls, want ErrMisuse and none", name, where, err, did)
			}
		}
	}
	for name, p := range map[string]workflow.RetryPolicy{"none": {}, "one try": {Attempts: 1, Initial: time.Second}, "a time": {Until: time.Minute}, "a whole jitter": {Attempts: 2, Initial: time.Second, Jitter: 1}} {
		if err := workflow.Define("f", func(workflow.Ctx, string) (string, error) { return "", nil }, workflow.Retry(p)).Err(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The rest of a time may be over when the call is reached. The call then fails at once, as with a
// Timeout below 0, and the flow goes on, so that it can give back what it did. The record is a
// definite no, for nothing was sent. A flow's own policy is not computed: Define refuses it.
func TestAnUntilBelowZeroIsOver(t *testing.T) {
	over := workflow.RetryPolicy{Initial: time.Second, Until: -time.Minute}
	if err := workflow.Define("f", func(workflow.Ctx, int) (int, error) { return 0, nil }, workflow.Retry(over)).Err(); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("on Define: %v, want ErrMisuse", err)
	}
	for name, opts := range map[string][]workflow.CallOption{
		"alone": {workflow.Retry(over)}, "with a Timeout": {workflow.Timeout(time.Hour), workflow.Retry(over)},
	} {
		called, back := 0, 0
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			_, err := workflow.Run(ctx, "pay", func(context.Context) (int, error) { called++; return 1, nil }, opts...)
			if !errors.Is(err, workflow.ErrTimeout) {
				return 0, fmt.Errorf("the call: %w, want ErrTimeout", err)
			}
			return workflow.Run(ctx, "give-back", func(context.Context) (int, error) { back++; return 7, nil })
		})
		st := journal.NewMemoryJournal()
		out, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"))
		if err != nil || out != 7 || called != 0 || back != 1 {
			t.Errorf("%s: %d, %v; %d calls and %d given back, want 7, none and 1", name, out, err, called, back)
		}
		v, err := st.View(bg, "r")
		if err != nil || len(v.Records) != 2 || v.Records[0].Status != journal.StatusFailed || !v.Records[0].Definite {
			t.Errorf("%s: the records are %+v, %v; want the first a definite no", name, v.Records, err)
		}
	}
}

// The policy of a call that failed once is computed anew for the next pass and says that the time
// is over: no other try is made, and the call fails with what its try said.
func TestAnUntilThatIsOverAfterATry(t *testing.T) {
	down, tries := errors.New("down"), 0
	until := time.Hour
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "pay", func(context.Context) (int, error) {
			tries++
			until = -time.Minute
			return 0, down
		}, workflow.Retry(workflow.RetryPolicy{Initial: time.Second, Until: until}))
	})
	_, err := workflow.RunInline(bg, fl, 0, workflow.Clock(clock.NewFake(startOf2026)))
	if err == nil || !strings.Contains(err.Error(), "down") || errors.Is(err, workflow.ErrMisuse) || tries != 1 {
		t.Errorf("%v after %d tries, want down after 1", err, tries)
	}
}

// The rows of the table at Snooze: what Permanent, RetryAfter and Snooze mean together.
func TestWhatTheAnswersOfAnActionMeanTogether(t *testing.T) {
	const d, e = 2 * time.Millisecond, 3 * time.Millisecond
	no, busy := errors.New("declined"), errors.New("busy")
	perm, after, snooze, join := workflow.Permanent, workflow.RetryAfter, workflow.Snooze, errors.Join
	const fails, retries, snoozes = "fails", "is tried again", "snoozes"
	for name, c := range map[string]struct {
		err  error
		then string
		wait time.Duration
	}{
		"permanent snooze":              {perm(snooze(d)), fails, 0},
		"wrapped permanent snooze":      {fmt.Errorf("pay: %w", perm(fmt.Errorf("bank: %w", snooze(d)))), fails, 0},
		"an app's no around a snooze":   {saysPermanent{snooze(d), true}, fails, 0},
		"an app's doubt around it":      {saysPermanent{snooze(d), false}, snoozes, d},
		"permanent retry after":         {perm(after(d, busy)), fails, 0},
		"retry after permanent":         {after(d, perm(no)), fails, 0},
		"a no and a retry after":        {join(perm(no), after(d, busy)), fails, 0},
		"a retry after and a no":        {join(after(d, busy), perm(no)), fails, 0},
		"a no and a snooze":             {join(perm(no), snooze(d)), snoozes, d},
		"a snooze and a no":             {join(snooze(d), perm(no)), snoozes, d},
		"a covered snooze and a snooze": {join(perm(snooze(d)), snooze(e)), snoozes, e},
		"a retry after a snooze":        {after(d, snooze(e)), snoozes, e},
		"two snoozes":                   {join(snooze(d), snooze(e)), snoozes, d},
		"two retry afters":              {join(after(d, busy), after(e, busy)), retries, d},
		"a wrapped snooze":              {fmt.Errorf("closed: %w", snooze(d)), snoozes, d},
	} {
		for _, job := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, job %v", name, job), func(t *testing.T) {
				ran := 0
				pay := func(context.Context) (string, error) {
					if ran++; ran == 1 {
						return "", c.err
					}
					return "paid", nil
				}
				policy := workflow.RetryPolicy{Attempts: 2, Initial: time.Hour}
				fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
					return workflow.Do(ctx, "pay", tryAct(true, pay), "x", workflow.Retry(policy))
				})
				if job {
					fl = workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { return pay(ctx) }, workflow.JobRetry(policy))
				}
				st, begun := journal.NewMemoryJournal(), time.Now()
				out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
				if took := time.Since(begun); took < c.wait || took > time.Minute {
					t.Errorf("it waited %v, want %v and not the hour of the policy", took, c.wait)
				}
				if c.then == fails {
					if err == nil || ran != 1 || !workflow.IsPermanent(err) {
						t.Fatalf("%q, %v after %d tries, permanent %v; want one try and a no", out, err, ran, workflow.IsPermanent(err))
					}
					return
				}
				if err != nil || out != "paid" || ran != 2 {
					t.Fatalf("%q, %v after %d tries, want paid at the second", out, err, ran)
				}
				if job {
					return
				}
				v, err := st.View(bg, "r")
				if err != nil {
					t.Fatal(err)
				}
				if r := v.Records[0]; (r.Snoozes == 1) != (c.then == snoozes) {
					t.Errorf("it snoozed %d times, want: it %s", r.Snoozes, c.then)
				}
			})
		}
	}
}

// saysPermanent is an error of an app with an answer of its own.
type saysPermanent struct {
	error
	no bool
}

func (e saysPermanent) Permanent() bool { return e.no }
func (e saysPermanent) Unwrap() error   { return e.error }
