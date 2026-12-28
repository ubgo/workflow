package workflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// Observers and hooks get errors only in their saved form (design 4.2): an
// Observer or a hook may send what it gets on (an error reporter), and the
// live error may quote a payload the save leaves out.

const plantedSecret = "4111 1111 1111 1111"

func sealingStore(t *testing.T) journal.InlineStore {
	t.Helper()
	key := func(id string, b byte) codec.Key {
		return codec.Key{ID: id, Secret: []byte(strings.Repeat(string(b), 32))}
	}
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: []codec.Key{key("s1", 1)}, Hash: []codec.Key{key("h1", 9)}})
	if err != nil {
		t.Fatal(err)
	}
	return journal.WithCodec(journal.NewMemoryJournal(), c)
}

// The twin of the engine's TestObserverSeesNoPayloadText on RunInline: a
// saved result that no longer decodes stops the run as changed, and the
// decoder's text, which quotes the value, never reaches an Observer.
func TestRunInlineObserverSeesNoPayloadText(t *testing.T) {
	st := sealingStore(t)
	sig := workflow.NewSignal[string]("go")
	was := workflow.Define("sec", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Do(ctx, "card", rvAct{"card", func(context.Context, string) (string, error) { return plantedSecret, nil }}, "x"); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "w", sig)
	}, workflow.Accepts(sig))
	now := workflow.Define("sec", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Do(ctx, "card", numberAct{}, "x"); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "w", sig)
	}, workflow.Accepts(sig))
	var mu sync.Mutex
	var seen []workflow.Observed
	obs := workflow.Observe(func(o workflow.Observed) { mu.Lock(); seen = append(seen, o); mu.Unlock() })
	if _, err := workflow.RunInline(bg, was, "x", workflow.Store(st), workflow.RunIDOf("r"), obs); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("the first pass: %v", err)
	}
	if _, err := workflow.RunInline(bg, now, "x", workflow.Store(st), workflow.RunIDOf("r"), obs); err == nil {
		t.Fatal("a result that no longer decodes did not stop the run")
	}
	mu.Lock()
	defer mu.Unlock()
	withErr := 0
	for _, o := range seen {
		if o.Generation < 1 || o.Attempt < 1 {
			t.Errorf("a %s notice without its generation and attempt: %d, %d", o.Status, o.Generation, o.Attempt)
		}
		if o.Err != nil {
			withErr++
			if o.Status == journal.RunChanged && !errors.Is(o.Err, workflow.ErrChanged) {
				t.Errorf("the saved form lost its code: %v", o.Err)
			}
			if strings.Contains(o.Err.Error(), plantedSecret) {
				t.Errorf("an Observer got the payload in a %s notice: %v", o.Status, o.Err)
			}
		}
		b, _ := json.Marshal(o.Record)
		if strings.Contains(string(b), plantedSecret) {
			t.Errorf("an Observer got the payload in a record: %s", b)
		}
	}
	if withErr == 0 {
		t.Fatalf("no notice carried an error: %+v", seen)
	}
}

type cardError struct{ Number string }

func (cardError) Error() string { return "the card was declined" }

var errCardDeclined = errors.New("declined")

// A hook's CallResult.Err is the try's error as it is saved: its codes work,
// and the live error, whose fields may hold a payload, is out of reach.
func TestAfterSeesTheSavedError(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("shop/declined", errCardDeclined)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
			return "", workflow.Permanent(fmt.Errorf("%w: %w", errCardDeclined, cardError{Number: plantedSecret}))
		}}, "x")
	})
	var got []error
	h := workflow.Hooks{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) { got = append(got, r.Err) }}
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Hook(h), workflow.WithErrors(codes)); err == nil {
		t.Fatal("the charge did not fail")
	}
	if len(got) != 1 || got[0] == nil {
		t.Fatalf("Afters saw %v", got)
	}
	var ce cardError
	if errors.As(got[0], &ce) || strings.Contains(fmt.Sprintf("%+v", got[0]), plantedSecret) {
		t.Fatalf("an After reached the live error: %#v", got[0])
	}
	if !errors.Is(got[0], errCardDeclined) {
		t.Fatalf("the saved form lost its code: %v", got[0])
	}
}

// numberAct is the card action after its result type changed to a time,
// whose decoder quotes the value it cannot parse.
type numberAct struct{}

func (numberAct) Name() string                                   { return "card" }
func (numberAct) Keyed() bool                                    { return true }
func (numberAct) Run(context.Context, string) (time.Time, error) { return time.Time{}, nil }
