package workflow_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// tryAct is an action whose tries end as how says.
type tryAct struct {
	keyed bool
	run   func(ctx context.Context) (string, error)
}

func (tryAct) Name() string                                        { return "try.act" }
func (a tryAct) Keyed() bool                                       { return a.keyed }
func (a tryAct) Run(ctx context.Context, _ string) (string, error) { return a.run(ctx) }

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
// a plain job's body, with a key and without, against the rule of 4.7 and 4.8.
func TestReviewEveryWayTriesEnd(t *testing.T) {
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
			for _, keyed := range []bool{false, true} {
				n++
				st := journal.NewMemoryJournal()
				try := 0
				dead := false
				var stop context.CancelFunc
				act := func(ctx context.Context) (string, error) {
					if keyed {
						workflow.CallKey(ctx)
					}
					try++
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
					return workflow.Do(ctx, "a", tryAct{keyed, act}, in)
				}, workflow.Retry(retry), workflow.JobRetry(retry))
				now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
				var v journal.View
				for i := 0; i < 12; i++ {
					now = now.Add(time.Hour)
					b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), InputFP: "x", KeyHash: "sha256", Codec: "json", Now: now})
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
					t.Fatalf("%v job %v keyed %v: %s after %d tries: %+v", seq, asJob, keyed, v.Status, try, v.Err)
				}
				crashed := false
				for _, w := range seq {
					crashed = crashed || w == "crash" || w == "crash-late"
				}
				unknown := len(seq) > 0 && !keyed || asJob && crashed
				got := v.BodyEnd != journal.BodyNo
				if !asJob {
					got = v.Records[0].Unknown()
					if v.Records[0].Declined() == got {
						t.Errorf("%v: neither or both", seq)
					}
				}
				if got != unknown || (len(v.Stands()) > 0) != unknown {
					t.Errorf("tries %v, job %v, keyed %v: unknown %v, stands %d; want unknown %v", seq, asJob, keyed, got, len(v.Stands()), unknown)
				}
			}
		}
	}
	t.Logf("%d histories", n)
}

// A Do or a job whose first try sent no key and got no answer, whose second read
// its key and got none either, and whose third said no: the first may have acted.
func TestReviewKeyReadFromTheSecondTry(t *testing.T) {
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
			return workflow.Do(ctx, "a", tryAct{false, act}, in)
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

type readAct struct{ tryAct }

func (readAct) ReadOnly() bool { return true }

// A call that only reads may be lost and asked again: its last answer is the
// whole truth, and a child that only read says so to its parent's record.
func TestACallThatOnlyReadsIsNeverUnsure(t *testing.T) {
	st, try := journal.NewMemoryJournal(), 0
	look := readAct{tryAct{false, func(context.Context) (string, error) {
		if try++; try == 1 {
			return "", errors.New("lost")
		}
		return "", workflow.Permanent(errors.New("no such order"))
	}}}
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
