package contracttest

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// A run waits for a yes that has to come after the question. The yes comes, and before any
// pass reads it an operator starts the run again from a call before the wait. Had a pass taken
// the yes, the reset would offer it again. It must not be lost because nobody was that fast.
func TestAYesThatNoPassTookYetOutlivesAReset(t *testing.T) {
	ok := workflow.NewSignal[string]("ok")
	look := plainAct("look", func(_ context.Context, in string) (string, error) { return in, nil })
	for name, opts := range map[string][]workflow.WaitOption{"a plain wait": nil, "SinceReached": {workflow.SinceReached()}} {
		for _, isTaken := range []bool{true, false} {
			t.Run(name+map[bool]string{true: ", taken before", false: ", not taken yet"}[isTaken], func(t *testing.T) {
				fl := workflow.Define("ask", func(ctx workflow.Ctx, in string) (string, error) {
					if _, err := workflow.Do(ctx, "look", look, in); err != nil {
						return "", err
					}
					return workflow.Wait(ctx, "answer", ok, opts...)
				}, workflow.Accepts(ok))
				st := journal.NewMemoryJournal()
				run := func(more ...workflow.InlineOption) (string, error) {
					return workflow.RunInline(bg, fl, "x", append(more, workflow.Store(st), workflow.RunIDOf("r"))...)
				}
				if _, err := run(); !errors.Is(err, workflow.ErrWaiting) {
					t.Fatalf("setting: the run waits for its answer, and ended with %v", err)
				}
				if _, err := st.Deliver(bg, "r", journal.Record{ID: "ok", Output: []byte(`"yes"`), Codec: journal.JSONCodec, DeliveryID: "d1"}); err != nil {
					t.Fatal(err)
				}
				if isTaken {
					if out, err := run(); out != "yes" || err != nil {
						t.Fatalf("setting: the wait takes the yes: %q, %v", out, err)
					}
				}
				if out, err := run(workflow.ResetFrom("look#0")); out != "yes" || err != nil {
					t.Errorf("after the reset the run has %q, %v: the yes that came after the question is passed over", out, err)
				}
			})
		}
	}
}

// A reset offers again what the open wait would have taken, and nothing else: of two answers the
// first, none to another question, none after the deadline, and none when the reset drops them.
func TestAResetOffersOnlyWhatTheOpenWaitWouldHaveTaken(t *testing.T) {
	ok, no := workflow.NewSignal[string]("ok"), workflow.NewSignal[string]("no")
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	look := plainAct("look", func(_ context.Context, in string) (string, error) { return in, nil })
	// What is kept already passes the second wait only when it was offered.
	fl := workflow.Define("ask", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "look", look, in); err != nil {
			return "", err
		}
		first, err := workflow.Wait(ctx, "first", ok, workflow.SinceReached(), workflow.Timeout(time.Hour))
		if err != nil && !errors.Is(err, workflow.ErrTimeout) {
			return "", err
		}
		out := "first " + first
		for _, s := range []workflow.Signal[string]{ok, no} {
			v, err := workflow.Wait(ctx, "then-"+s.Name(), s, workflow.SinceReached(), workflow.Timeout(-1))
			if err != nil && !errors.Is(err, workflow.ErrTimeout) {
				return "", err
			}
			out += ", " + s.Name() + " " + v
		}
		return out, nil
	}, workflow.Accepts(ok, no))
	type letter struct {
		name, says string
		after      time.Duration
	}
	for name, c := range map[string]struct {
		sent  []letter
		drops bool
		want  string // "" when the run waits anew
	}{
		"two answers":          {sent: []letter{{"ok", "yes", time.Minute}, {"ok", "yes again", 2 * time.Minute}}, want: "first yes, ok , no "},
		"beside another one":   {sent: []letter{{"no", "never", time.Minute}, {"ok", "yes", 2 * time.Minute}}, want: "first yes, ok , no "},
		"after the deadline":   {sent: []letter{{"ok", "late", 2 * time.Hour}}},
		"dropped by the reset": {sent: []letter{{"ok", "yes", time.Minute}}, drops: true},
	} {
		t.Run(name, func(t *testing.T) {
			still := struct{ clock.Clock }{clock.NewFake(start)} // RunInline would move a Fake to the deadline
			st := journal.NewMemoryJournal()
			run := func() (string, error) {
				return workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(still))
			}
			if _, err := run(); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatalf("setting: the run waits for its answer, and ended with %v", err)
			}
			for _, l := range c.sent {
				sig := journal.Record{ID: l.name, Output: []byte(strconv.Quote(l.says)), Codec: journal.JSONCodec, DeliveryID: l.says, At: start.Add(l.after)}
				if _, err := st.Deliver(bg, "r", sig); err != nil {
					t.Fatal(err)
				}
			}
			b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Operator: true, Now: start})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.Reset(bg, "r", b.Lease, journal.ResetRequest{From: "look#0", DropSignals: c.drops, Now: start, Inline: true}); err != nil {
				t.Fatal(err)
			}
			out, err := run()
			if c.want == "" && !errors.Is(err, workflow.ErrWaiting) {
				t.Errorf("after the reset the run has %q, %v, and has to wait for a new answer", out, err)
			}
			if c.want != "" && (out != c.want || err != nil) {
				t.Errorf("after the reset the run has %q, %v, want %q", out, err, c.want)
			}
		})
	}
}

// Two waits for one signal: the first has its answer, and the second one came and was not read.
// A reset from before both, or from between them, offers the second wait its own answer.
func TestASecondAnswerThatNobodyReadOutlivesAReset(t *testing.T) {
	ok := workflow.NewSignal[string]("ok")
	look := plainAct("look", func(_ context.Context, in string) (string, error) { return in, nil })
	fl := workflow.Define("ask", func(ctx workflow.Ctx, in string) (string, error) {
		var heard []string
		for _, n := range []string{"1", "2"} {
			if _, err := workflow.Do(ctx, "look-"+n, look, in); err != nil {
				return "", err
			}
			v, err := workflow.Wait(ctx, "wait-"+n, ok, workflow.SinceReached())
			if err != nil {
				return "", err
			}
			heard = append(heard, v)
		}
		return strings.Join(heard, ", "), nil
	}, workflow.Accepts(ok))
	for name, resets := range map[string][]string{
		"from before both":          {"look-1#0"},
		"from between them":         {"look-2#0"},
		"both, one after the other": {"look-1#0", "look-2#0"},
	} {
		t.Run(name, func(t *testing.T) {
			st := journal.NewMemoryJournal()
			run := func(more ...workflow.InlineOption) (string, error) {
				return workflow.RunInline(bg, fl, "x", append(more, workflow.Store(st), workflow.RunIDOf("r"))...)
			}
			send := func(says string) {
				if _, err := st.Deliver(bg, "r", journal.Record{ID: "ok", Output: []byte(strconv.Quote(says)), Codec: journal.JSONCodec, DeliveryID: says}); err != nil {
					t.Fatal(err)
				}
			}
			waits := func(more ...workflow.InlineOption) {
				if out, err := run(more...); !errors.Is(err, workflow.ErrWaiting) {
					t.Fatalf("setting: the run waits, and ended with %q, %v", out, err)
				}
			}
			waits()
			send("one")
			waits()
			for _, from := range resets[:len(resets)-1] { // the first answer is offered from then on
				waits(workflow.ResetFrom(from))
			}
			send("two")
			if out, err := run(workflow.ResetFrom(resets[len(resets)-1])); out != "one, two" || err != nil {
				t.Errorf("after the reset the run has %q, %v: an answer is lost", out, err)
			}
		})
	}
}

// A reset with DropSignals asks anew. An answer that was offered already and that nobody read
// yet doesn't count either: one to this very question, and one that an earlier reset offered.
func TestAResetThatDropsSignalsTakesBackAnUnreadOffer(t *testing.T) {
	ok := workflow.NewSignal[string]("ok")
	look := plainAct("look", func(_ context.Context, in string) (string, error) { return in, nil })
	fl := workflow.Define("ask", func(ctx workflow.Ctx, in string) (string, error) {
		for _, id := range []string{"look", "again"} { // so a reset from the second leaves a call for the next reset
			if _, err := workflow.Do(ctx, id, look, in); err != nil {
				return "", err
			}
		}
		return workflow.Wait(ctx, "answer", ok, workflow.SinceReached())
	}, workflow.Accepts(ok))
	keeps, drops := journal.ResetRequest{From: "again#0"}, journal.ResetRequest{From: "look#0", DropSignals: true}
	for name, c := range map[string]struct {
		toThisWait bool // the answer names the wait
		resets     []journal.ResetRequest
		isHeard    bool
	}{
		"an answer to this wait":                {toThisWait: true, resets: []journal.ResetRequest{drops}},
		"an answer to this wait, not dropped":   {toThisWait: true, resets: []journal.ResetRequest{keeps}, isHeard: true},
		"offered by a reset before":             {resets: []journal.ResetRequest{keeps, drops}},
		"offered by a reset before, and by now": {resets: []journal.ResetRequest{keeps, {From: "look#0"}}, isHeard: true},
	} {
		t.Run(name, func(t *testing.T) {
			st := journal.NewMemoryJournal()
			run := func() (string, error) {
				return workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
			}
			if _, err := run(); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatalf("setting: the run waits for its answer, and ended with %v", err)
			}
			v, err := st.View(bg, "r")
			if err != nil {
				t.Fatal(err)
			}
			send := func(says, id string) {
				t.Helper()
				if _, err := st.Deliver(bg, "r", journal.Record{ID: "ok", Output: []byte(strconv.Quote(says)), Codec: journal.JSONCodec, DeliveryID: id}); err != nil {
					t.Fatal(err)
				}
			}
			id := "d1"
			if c.toThisWait {
				id = journal.AnswerID(v.Instance, v.Attempt, "answer#0")
			}
			send("old", id)
			for _, req := range c.resets {
				b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Operator: true, Now: time.Now()})
				if err != nil {
					t.Fatal(err)
				}
				req.Now, req.Inline = time.Now(), true
				if _, err := st.Reset(bg, "r", b.Lease, req); err != nil {
					t.Fatal(err)
				}
			}
			out, err := run()
			if c.isHeard {
				if out != "old" || err != nil {
					t.Errorf("after the resets the run has %q, %v, want the answer that came after the question", out, err)
				}
				return
			}
			if !errors.Is(err, workflow.ErrWaiting) {
				t.Fatalf("after a reset that drops the signals the run has %q, %v, and has to wait for a new answer", out, err)
			}
			send("new", "d2")
			if out, err = run(); out != "new" || err != nil {
				t.Errorf("the run has %q, %v, want the new answer", out, err)
			}
		})
	}
}

// The reset that drops signals comes after the wait that took the yes, and the wait stays. So the
// yes is still its own, and a later reset from before that wait offers it again.
func TestAResetThatDropsSignalsLeavesATakenOneItsOffer(t *testing.T) {
	ok := workflow.NewSignal[string]("ok")
	look := plainAct("look", func(_ context.Context, in string) (string, error) { return in, nil })
	fl := workflow.Define("ask", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "look", look, in); err != nil {
			return "", err
		}
		says, err := workflow.Wait(ctx, "answer", ok, workflow.SinceReached())
		if err != nil {
			return "", err
		}
		return workflow.Do(ctx, "after", look, says)
	}, workflow.Accepts(ok))
	st := journal.NewMemoryJournal()
	run := func() (string, error) {
		return workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
	}
	if _, err := run(); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("setting: the run waits for its answer, and ended with %v", err)
	}
	if _, err := st.Deliver(bg, "r", journal.Record{ID: "ok", Output: []byte(`"yes"`), Codec: journal.JSONCodec, DeliveryID: "d1"}); err != nil {
		t.Fatal(err)
	}
	if out, err := run(); out != "yes" || err != nil {
		t.Fatalf("setting: the wait takes the yes: %q, %v", out, err)
	}
	for _, req := range []journal.ResetRequest{{From: "look#0"}, {From: "after#0", DropSignals: true}, {From: "look#0"}} {
		b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Operator: true, Now: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		req.Now, req.Inline = time.Now(), true
		if _, err := st.Reset(bg, "r", b.Lease, req); err != nil {
			t.Fatal(err)
		}
		if out, err := run(); out != "yes" || err != nil {
			t.Errorf("after the reset from %s, drop signals %v, the run has %q, %v, want the yes that it took", req.From, req.DropSignals, out, err)
		}
	}
}
