package contracttest

import (
	"context"
	"errors"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
)

// latin1 is the answer of a provider that does not write UTF-8: of its bytes two in a row
// are none.
const latin1 = "carte refus\xe9\xe9e"

// told is an action that takes the text of an error.
type told[T any] struct{ got *[]T }

func (told[T]) Name() string { return "tell" }
func (a told[T]) Run(_ context.Context, why T) (string, error) {
	*a.got = append(*a.got, why)
	return "sent", nil
}

// eachStore runs fn on a store in memory and on one that writes files.
func eachStore(t *testing.T, fn func(*testing.T, journal.InlineStore)) {
	t.Helper()
	if utf8.ValidString(latin1) {
		t.Fatal("setting: the text is UTF-8")
	}
	t.Run("memory", func(t *testing.T) { fn(t, journal.NewMemoryJournal()) })
	t.Run("files", func(t *testing.T) { fn(t, filestore.Dir(t.TempDir())) })
}

// declines is a flow's first call: the provider says no, in its own letters.
func declines(ctx workflow.Ctx) error {
	_, err := workflow.Run(ctx, "charge", func(context.Context) (string, error) {
		return "", workflow.Permanent(errors.New(latin1))
	})
	return err
}

// The text of a failed call is one text on every pass, also of one that was tried twice and
// of a child.
func TestTheTextOfAnErrorIsOneTextOnEveryPass(t *testing.T) {
	goOn := workflow.NewSignal[bool]("go-on")
	kid := workflow.Define("kid", func(ctx workflow.Ctx, _ int) (int, error) { return 0, declines(ctx) })
	for name, call := range map[string]func(workflow.Ctx) error{
		"a call": declines,
		"a call after two tries": func(ctx workflow.Ctx) error {
			_, err := workflow.Run(ctx, "charge", func(context.Context) (int, error) { return 0, errors.New(latin1) },
				workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}))
			return err
		},
		"a child": func(ctx workflow.Ctx) error { _, err := workflow.Call(ctx, "kid", kid, 1); return err },
	} {
		t.Run(name, func(t *testing.T) {
			eachStore(t, func(t *testing.T, st journal.InlineStore) {
				var texts []string
				fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
					err := call(ctx)
					if err == nil {
						return 0, errors.New("setting: the call did not fail")
					}
					texts = append(texts, err.Error())
					_, err = workflow.Wait(ctx, "w", goOn)
					return 0, err
				}, workflow.Accepts(goOn))
				for range 2 {
					if _, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r")); !errors.Is(err, workflow.ErrWaiting) {
						t.Fatalf("setting: %v, want ErrWaiting", err)
					}
				}
				if len(texts) < 2 {
					t.Fatalf("setting: %d passes read the error, want 2", len(texts))
				}
				for _, s := range texts {
					if s != texts[0] || !utf8.ValidString(s) {
						t.Errorf("the passes read %q, want one text in UTF-8", texts)
						break
					}
				}
			})
		})
	}
}

// A flow that handles a failure may hand its text on, as text and as bytes: the next pass
// makes the same call of it.
func TestTheTextOfAnErrorCanBeHandedOn(t *testing.T) {
	goOn := workflow.NewSignal[bool]("go-on")
	eachStore(t, func(t *testing.T, st journal.InlineStore) {
		var texts []string
		var bytes [][]byte
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			no := declines(ctx)
			if no == nil {
				return 0, errors.New("setting: the charge did not fail")
			}
			if _, err := workflow.Do(ctx, "text", told[string]{&texts}, no.Error()); err != nil {
				return 0, err
			}
			if _, err := workflow.Do(ctx, "bytes", told[[]byte]{&bytes}, []byte(no.Error())); err != nil {
				return 0, err
			}
			_, err := workflow.Wait(ctx, "w", goOn)
			return 0, err
		}, workflow.Accepts(goOn))
		for pass := range 2 {
			if _, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r")); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatalf("pass %d: %v, want ErrWaiting", pass+1, err)
			}
		}
		if len(texts) != 1 || len(bytes) != 1 {
			t.Errorf("the text was sent %d times and its bytes %d times, want each once", len(texts), len(bytes))
		}
	})
}

// A code that a store would give back as another one is refused when it is registered.
func TestACodeThatIsNotUTF8IsRefused(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := codes.Register("bank/refus\xe9", errors.New("no")); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a sentinel: %v, want ErrMisuse", err)
	}
	if err := workflow.RegisterErrorType[*timeoutNo](codes, "bank/refus\xe9"); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a type: %v, want ErrMisuse", err)
	}
	if err := codes.Register("bank/refusé", errors.New("no")); err != nil {
		t.Errorf("a code in UTF-8: %v", err)
	}
}

type timeoutNo struct{}

func (*timeoutNo) Error() string { return "no" }

// A rehearsal ends at a wait that nobody answers, with a store and without: it does not
// sleep until the wait, or the whole run, times out. Nor does it move a clock that is set by
// hand, which would tell the flow of a timeout that nobody waited for.
func TestARehearsalWaitsForNobody(t *testing.T) {
	yes := workflow.NewSignal[bool]("yes")
	long := workflow.Timeout(48 * time.Hour)
	wait := func(ctx workflow.Ctx, _ int) (bool, error) { return workflow.Wait(ctx, "w", yes, long) }
	kid := workflow.Define("kid", wait, workflow.Accepts(yes))
	for name, fl := range map[string]workflow.Flow[int, bool]{
		"a wait with a Timeout": workflow.Define("f", wait, workflow.Accepts(yes)),
		"a run with a Timeout": workflow.Define("f", func(ctx workflow.Ctx, _ int) (bool, error) {
			return workflow.Wait(ctx, "w", yes)
		}, workflow.Accepts(yes), long),
		"a child that waits": workflow.Define("f", func(ctx workflow.Ctx, _ int) (bool, error) {
			return workflow.Call(ctx, "kid", kid, 1)
		}),
	} {
		start := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
		for where, opts := range map[string][]workflow.InlineOption{"no store": nil, "a store": {workflow.Store(journal.NewMemoryJournal())}} {
			t.Run(name+", "+where, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(bg, 10*time.Second)
				defer cancel()
				if _, err := workflow.RunInline(ctx, fl, 1, append(opts, workflow.DryRun())...); !errors.Is(err, workflow.ErrWaiting) {
					t.Errorf("%v, want ErrWaiting at once", err)
				}
				byHand := clock.NewFake(start)
				if _, err := workflow.RunInline(ctx, fl, 1, append(opts, workflow.DryRun(), workflow.Clock(byHand))...); !errors.Is(err, workflow.ErrWaiting) {
					t.Errorf("with a clock set by hand: %v, want ErrWaiting at once", err)
				}
				if moved := byHand.Now().Sub(start); moved != 0 {
					t.Errorf("the clock was moved by %v; want it left alone", moved)
				}
			})
		}
	}
	got, err := workflow.RunInline(bg, workflow.Define("f", wait, workflow.Accepts(yes)), 1, workflow.DryRun(),
		workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte("true"), nil }))
	if err != nil || !got {
		t.Errorf("with an answer: %v, %v; want it to go on", got, err)
	}
}
