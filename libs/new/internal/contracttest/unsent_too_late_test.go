package contracttest

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// The input of a call could not be sealed, so nothing was sent. The call ends on the same
// definite no whether its policy allows no other try, or the worker comes back for that try
// only after the policy's Until.
func TestAnUnsentCallThatComesTooLateSentNothing(t *testing.T) {
	end := func(p workflow.RetryPolicy, late bool) (journal.Record, error) {
		ck, ran, waited := clock.NewFake(startOf2026), 0, false
		act := keyedAct("a", func(context.Context, string) (string, error) { ran++; return "", nil })
		fl := bodyFlow(func(c workflow.Ctx) (string, error) { return workflow.Do(c, "d", act, "x", workflow.Retry(p)) })
		r := runOn(journal.WithCodec(journal.NewMemoryJournal(), unsealable{}), fl, workflow.Clock(ck), workflow.Observe(func(e workflow.Observed) {
			if e.Record.Status == journal.StatusRetry && !waited {
				waited = true
				ck.Advance(time.Hour)
			}
		}))
		if waited != late || ran != 0 || len(r.view.Records) != 1 || r.view.Records[0].Status != journal.StatusFailed {
			t.Fatalf("setting: waited %v, ran %d times, %+v, %v", waited, ran, r.view.Records, r.err)
		}
		return r.view.Records[0], r.err
	}
	once, onceErr := end(workflow.RetryPolicy{Attempts: 1}, false)
	late, lateErr := end(workflow.RetryPolicy{Until: time.Minute, Initial: time.Second}, true)
	if !once.Definite || once.Unknown() {
		t.Fatalf("setting: with one try it is a definite no: %+v", once)
	}
	if !late.Definite || late.Unknown() {
		t.Errorf("nothing was sent, and the record says that it may have happened: definite %v, unknown %v, %v", late.Definite, late.Unknown(), lateErr)
	}
	if got, want := workflow.IsPermanent(lateErr), workflow.IsPermanent(onceErr); got != want {
		t.Errorf("the run that came too late ends permanent %v, and with one try %v: %v", got, want, lateErr)
	}
}

// sealsLater is a codec that cannot take d's input the first time.
type sealsLater struct {
	unsealable
	tried *bool
}

func (c sealsLater) Marshal(ctx context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if i.Key == "d#0" && i.Payload == journal.PayloadInput && !*c.tried {
		*c.tried = true
		return c.unsealable.Marshal(ctx, i, v)
	}
	return json.Marshal(v)
}

// The first try could not be sealed, and a deploy makes the action Keyed. The second try is
// sealed, and a hook holds it until its policy's Until is over. Nothing was sent, so the
// record must not speak for the key, which an earlier attempt may have sent.
func TestAnUnsentCallThatBecameKeyedDoesNotSpeakForItsKey(t *testing.T) {
	ck, tried, ran := clock.NewFake(startOf2026), false, 0
	fl := bodyFlow(func(c workflow.Ctx) (string, error) {
		act := tryAct(tried, func(context.Context) (string, error) { ran++; return "", nil })
		return workflow.Do(c, "d", act, "x", workflow.Retry(workflow.RetryPolicy{Until: time.Minute, Initial: time.Second}))
	})
	hold := workflow.Hook(workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { ck.Advance(time.Hour); return ctx }})
	r := runOn(journal.WithCodec(journal.NewMemoryJournal(), sealsLater{tried: &tried}), fl, workflow.Clock(ck), hold, workflow.Observe(func(e workflow.Observed) {
		if e.Record.Status == journal.StatusRetry {
			ck.Advance(2 * time.Second)
		}
	}))
	if ran != 0 || len(r.view.Records) != 1 || r.view.Records[0].Status != journal.StatusFailed {
		t.Fatalf("setting: ran %d times, %+v, %v", ran, r.view.Records, r.err)
	}
	rec := r.view.Records[0]
	if !rec.Keyed || rec.Request == "" {
		t.Fatalf("setting: the second try was sealed, and its action is Keyed: %+v", rec)
	}
	if !rec.Definite || rec.SpeaksForKey() {
		t.Errorf("nothing was sent: definite %v, and it speaks for its key: %v", rec.Definite, rec.SpeaksForKey())
	}
}

// sealsWhile is a codec that can take a call's input only while open is set.
type sealsWhile struct {
	unsealable
	open *bool
}

func (c sealsWhile) Marshal(ctx context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if i.Payload == journal.PayloadInput && !*c.open {
		return c.unsealable.Marshal(ctx, i, v)
	}
	return json.Marshal(v)
}

// An attempt did the call. After a reset its input cannot be sealed until the policy's Until
// is over. The error says once what the earlier attempt did, and a record that waits for its
// next try says nothing of it yet.
func TestAnUnsentCallSaysOnceWhatAnEarlierAttemptDid(t *testing.T) {
	const says = "but an earlier attempt"
	ck, open, ran, waited := clock.NewFake(startOf2026), true, 0, 0
	act := tryAct(false, func(context.Context) (string, error) { ran++; return "", nil })
	fl := bodyFlow(func(c workflow.Ctx) (string, error) {
		_, err := workflow.Do(c, "d", act, "x", workflow.Retry(workflow.RetryPolicy{Until: time.Minute, Initial: time.Second}))
		if err != nil {
			return "", err
		}
		return workflow.Run(c, "ship", func(context.Context) (string, error) { return "", errLost })
	})
	st := journal.WithCodec(journal.NewMemoryJournal(), sealsWhile{open: &open})
	run := func(opts ...workflow.InlineOption) flowEnd {
		return runOn(st, fl, append(opts, workflow.RunIDOf("r"), workflow.Clock(ck), workflow.Observe(func(e workflow.Observed) {
			if e.Record.Status == journal.StatusRetry {
				waited++
				if strings.Contains(e.Record.Err.Msg, says) {
					t.Errorf("between two tries the record says: %s", e.Record.Err.Msg)
				}
				ck.Advance(time.Hour)
			}
		}))...)
	}
	run()
	open = false
	r := run(workflow.ResetFrom("d#0"))
	if ran != 1 || waited != 1 || r.err == nil {
		t.Fatalf("setting: ran %d times, waited %d times, %v", ran, waited, r.err)
	}
	if n := strings.Count(r.err.Error(), says); n != 1 || workflow.IsPermanent(r.err) {
		t.Errorf("the words about the earlier attempt are there %d times, want once, and permanent is %v: %v", n, workflow.IsPermanent(r.err), r.err)
	}
}
