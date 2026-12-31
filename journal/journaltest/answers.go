package journaltest

import (
	"context"
	"errors"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// answerCases are answers to one wait (journal.AnswerID): each counts for the wait it was
// given to, and is never kept for the next one of the same signal.
var answerCases = []suiteCase{
	{"an answer to a wait that is over is refused", answerToAWaitThatIsOver},
	{"a second answer to one wait is dropped", secondAnswerIsDropped},
	{"an answer after the deadline is refused, one before it counts", answerAfterTheDeadline},
	{"an answer from a clock that is behind passes SinceReached", answerFromAClockBehind},
	{"a wait that a reset makes again takes a new answer and no old one", answerAfterAReset},
	{"an answer to a wait of the generation before is refused", answerAfterContinueAsNew},
	{"of two answers to one Select the first counts", twoAnswersToASelect},
	{"a signal that answers no wait is kept for the next one", plainSignalIsKept},
}

// asksTwice waits twice for one signal, as a flow that asks once for each bill, and
// returns what it heard.
func asksTwice() workflow.Flow[string, string] {
	return workflow.Define("asks", func(ctx workflow.Ctx, _ string) (string, error) {
		heard := ""
		for range 2 {
			v, err := workflow.Wait(ctx, "ok", approve)
			if err != nil {
				return "", err
			}
			heard += v
		}
		return heard, nil
	}, workflow.Accepts(approve))
}

// answer sends what a person says to the wait at key, who saw the run as v shows it.
func (s *suite) answer(v journal.View, key, signal, payload string) error {
	return s.send(string(v.Run), signal, payload, journal.AnswerID(v.Instance, v.Attempt, key))
}

func (s *suite) mustAnswer(v journal.View, key, signal, payload string) {
	s.Helper()
	if err := s.answer(v, key, signal, payload); err != nil {
		s.Fatalf("the answer %s to %s: %v", payload, key, err)
	}
}

// refusesAnswer fails the case unless the answer is refused and changes nothing.
func (s *suite) refusesAnswer(v journal.View, key, signal, payload string) {
	s.Helper()
	before := s.dump(string(v.Run))
	if err := s.answer(v, key, signal, payload); !errors.Is(err, journal.ErrNotWaiting) {
		s.Fatalf("the answer %s to %s: %v, want ErrNotWaiting", payload, key, err)
	}
	s.equal("the run after a refused answer", s.dump(string(v.Run)), before)
}

func answerToAWaitThatIsOver(s *suite) {
	fl := asksTwice()
	stops(s, fl, "r", "", workflow.StatusWaiting)
	shown := s.view("r")
	s.mustSend("r", "approve", `"a"`)
	s.refusesAnswer(shown, "ok#0", "approve", `"late"`) // a signal is there, and no pass took it yet
	stops(s, fl, "r", "", workflow.StatusWaiting)
	s.refusesAnswer(shown, "ok#0", "approve", `"late"`)
	s.refusesAnswer(shown, "ok#7", "approve", `"never asked"`)
	s.mustAnswer(s.view("r"), "ok#1", "approve", `"b"`)
	s.equal("output", done(s, fl, "r", ""), "ab")
	if err := s.answer(shown, "ok#0", "approve", `"late"`); !errors.Is(err, workflow.ErrRunEnded) {
		s.Fatalf("a late answer to a done run: %v, want ErrRunEnded", err)
	}
}

func secondAnswerIsDropped(s *suite) {
	fl := asksTwice()
	stops(s, fl, "r", "", workflow.StatusWaiting)
	shown := s.view("r")
	s.mustAnswer(shown, "ok#0", "approve", `"a"`)
	s.mustAnswer(shown, "ok#0", "approve", `"second"`) // before a pass took the first
	stops(s, fl, "r", "", workflow.StatusWaiting)
	s.mustAnswer(shown, "ok#0", "approve", `"third"`) // and after it
	s.equal("kept", len(s.view("r").Untaken()), 0)
	stops(s, fl, "r", "", workflow.StatusWaiting)
	s.mustAnswer(s.view("r"), "ok#1", "approve", `"b"`)
	s.equal("output", done(s, fl, "r", ""), "ab")
	s.mustAnswer(shown, "ok#0", "approve", `"fourth"`)
}

func answerAfterTheDeadline(s *suite) {
	fl := workflow.Define("offer", func(ctx workflow.Ctx, _ string) (string, error) {
		v, err := workflow.Wait(ctx, "ok", approve, workflow.Timeout(time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			v, err = workflow.Wait(ctx, "dearer", approve)
			return "dearer: " + v, err
		}
		return v, err
	}, workflow.Accepts(approve))
	parks := func(run string) journal.View { // the clock stands still, so the wait does not run out
		if _, err := inline(s, fl, run, "", s.still()); !errors.Is(err, workflow.ErrWaiting) {
			s.Fatalf("run %s: %v, want it waiting", run, err)
		}
		return s.view(run)
	}
	inTime, late := parks("in-time"), parks("late")
	s.clock.Advance(59 * time.Minute)
	s.mustAnswer(inTime, "ok#0", "approve", `"yes"`)
	s.clock.Advance(time.Minute) // to the deadline itself, which is too late
	s.refusesAnswer(late, "ok#0", "approve", `"yes"`)
	s.equal("the one in time", done(s, fl, "in-time", ""), "yes")
	next := parks("late")
	s.equal("the next question has no answer", len(next.Untaken()), 0)
	s.refusesAnswer(late, "ok#0", "approve", `"yes"`)
	s.mustAnswer(next, "dearer#0", "approve", `"no"`)
	s.equal("the late one", done(s, fl, "late", ""), "dearer: no")
}

// answerFromAClockBehind: the machine that reached the wait has a clock ahead of the one
// that sends the answer. By the clocks the answer is older than its question, and the run
// waits there, so it is none. Kept and passed over, it would block every later answer.
func answerFromAClockBehind(s *suite) {
	fl := workflow.Define("asks-now", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Wait(ctx, "ok", approve, workflow.SinceReached(), workflow.Timeout(time.Hour))
	}, workflow.Accepts(approve))
	stops(s, fl, "r", "", workflow.StatusWaiting)
	shown := s.view("r")
	if err := only(s.store.Deliver(context.Background(), "r", journal.Record{
		ID: "approve", Output: []byte(`"yes"`), At: s.clock.Now().Add(-time.Minute),
		DeliveryID: journal.AnswerID(shown.Instance, shown.Attempt, "ok#0"),
	})); err != nil {
		s.Fatal(err)
	}
	s.equal("output", done(s, fl, "r", ""), "yes")
}

func answerAfterAReset(s *suite) {
	fl := asksTwice()
	for _, run := range []string{"by-name", "by-answer"} {
		stops(s, fl, run, "", workflow.StatusWaiting)
		first := s.view(run)
		if run == "by-name" {
			s.mustSend(run, "approve", `"a"`)
		} else {
			s.mustAnswer(first, "ok#0", "approve", `"a"`)
		}
		stops(s, fl, run, "", workflow.StatusWaiting)
		s.mustReset(run, journal.ResetRequest{From: "ok#0", DropSignals: true})
		stops(s, fl, run, "", workflow.StatusWaiting)
		again := s.view(run)
		s.equal("attempt", again.Attempt, 2)
		if run == "by-name" {
			s.refusesAnswer(first, "ok#0", "approve", `"old"`)
		} else {
			s.mustAnswer(first, "ok#0", "approve", `"old"`) // the run knows it: a repeat, dropped
		}
		s.refusesAnswer(first, "ok#1", "approve", `"old"`)
		s.equal("kept", len(s.view(run).Untaken()), 0)
		s.mustAnswer(again, "ok#0", "approve", `"new"`)
		stops(s, fl, run, "", workflow.StatusWaiting)
		s.mustAnswer(s.view(run), "ok#1", "approve", `"b"`)
		s.equal("output of "+run, done(s, fl, run, ""), "newb")
	}
}

func answerAfterContinueAsNew(s *suite) {
	fl := s.ticketFlow()
	in := ticket{ID: "t"}
	stops(s, fl, "t", in, workflow.StatusWaiting)
	shown := s.view("t")
	s.mustSend("t", "event", `"a"`)
	s.mustSend("t", "event", `"b"`)
	stops(s, fl, "t", in, workflow.StatusWaiting)
	next := s.view("t")
	s.equal("generation and attempt", []int{next.Generation, next.Attempt}, []int{2, 1})
	s.refusesAnswer(shown, "event#0", "event", `"late"`) // the same key, and the same attempt
	s.mustAnswer(next, "event#0", "event", `"."`)
	s.equal("output", done(s, fl, "t", in), "ab. g2 v1 p1")
}

func twoAnswersToASelect(s *suite) {
	fl := workflow.Define("decides", func(ctx workflow.Ctx, _ string) (string, error) {
		out, err := workflow.Select(ctx, "decide",
			workflow.On(approve, func(_ workflow.Ctx, v string) (string, error) { return "yes " + v, nil }),
			workflow.On(reject, func(_ workflow.Ctx, v string) (string, error) { return "no " + v, nil }))
		if err != nil {
			return "", err
		}
		why, err := workflow.Wait(ctx, "why", reject)
		return out + ", " + why, err
	}, workflow.Accepts(approve, reject))
	stops(s, fl, "r", "", workflow.StatusWaiting)
	shown := s.view("r")
	s.mustAnswer(shown, "decide#0", "approve", `"ann"`)
	s.mustAnswer(shown, "decide#0", "reject", `"bob"`) // another signal, and the same question
	stops(s, fl, "r", "", workflow.StatusWaiting)
	next := s.view("r")
	s.equal("kept", len(next.Untaken()), 0)
	s.refusesAnswer(next, "why#0", "approve", `"ann"`) // the wait takes no such signal
	s.mustAnswer(next, "why#0", "reject", `"too dear"`)
	s.equal("output", done(s, fl, "r", ""), "yes ann, too dear")
}

func plainSignalIsKept(s *suite) {
	fl := asksTwice()
	stops(s, fl, "r", "", workflow.StatusWaiting)
	s.mustSend("r", "approve", `"a"`)
	s.mustSend("r", "approve", `"b"`, "evt-2")
	s.equal("kept", len(s.view("r").Untaken()), 2)
	s.equal("output", done(s, fl, "r", ""), "ab")
}
