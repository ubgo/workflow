package contracttest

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

// The texts and names a person reads first.

// The error for a secret says which type holds it, and in which field.
func TestSecretErrorNamesTheField(t *testing.T) {
	type inner struct{ Token apiToken }
	type outer struct{ In []inner }
	for want, v := range map[string]any{
		"saved: a workflow_test.inner holds one in Token: ":              inner{"x"},
		"saved: a workflow_test.outer holds one in In[0].Token: ":        outer{[]inner{{"x"}}},
		"saved: a []workflow_test.inner holds one in [0].Token: ":        []inner{{"x"}},
		"saved: a workflow_test.apiToken is one: pass a reference ":      apiToken("x"),
		"saved: a map[workflow_test.apiToken]int holds one in (a key): ": map[apiToken]int{"x": 1},
	} {
		_, err := workflow.RunInline(bg, workflow.Define("f", func(workflow.Ctx, any) (string, error) { return "", nil }), v)
		if !errors.Is(err, workflow.ErrSecret) || !strings.Contains(err.Error(), want) {
			t.Errorf("%v, want %q", err, want)
		}
	}
}

type taggedSecrets struct {
	TwinA
	Other string `json:"Name" workflow:"required"`
}

type TagA struct {
	X string `json:"Name" workflow:"required"`
}

type shallow struct {
	TagA
	Name string `json:",omitempty"`
}

// savedValue runs a call that returns v and decodes it from its saved bytes.
func savedValue[T any](v T) error {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "load", func(context.Context) (T, error) { return v, nil })
		return 0, err
	})
	_, err := workflow.RunInline(bg, fl, 1)
	return err
}

type secretKey string

func (secretKey) WorkflowSecret() {}

type linkedToItself struct {
	Next  *linkedToItself
	Value any
}

// A secret is found, and a broken string refused, however deep it sits; a
// value that holds itself is an error and no endless walk.
func TestSecretsAreFoundHoweverDeep(t *testing.T) {
	list := func(v any) *linkedToItself {
		n := &linkedToItself{Value: v}
		for range 300 {
			n = &linkedToItself{Next: n}
		}
		return n
	}
	if err := savedValue(list(secretKey("x"))); !errors.Is(err, workflow.ErrSecret) {
		t.Errorf("a deep secret was saved: %v", err)
	}
	if err := savedValue(list("fine")); err != nil {
		t.Error(err)
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, in *linkedToItself) (int, error) { return 0, nil })
	if _, err := workflow.RunInline(bg, fl, list("\xff")); err == nil {
		t.Error("a deep string that is not UTF-8 was taken as an input")
	}
	self := &linkedToItself{}
	self.Next = self
	if err := savedValue(self); err == nil {
		t.Error("a value that holds itself was saved")
	}
}

// redacted holds a secret and writes a redacted form of itself.
type redacted struct {
	Token apiToken
	Last4 string
}

func (r redacted) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"last4": r.Last4})
}

// openCard holds a secret in an exported field and writes it the default way.
type openCard struct {
	Token apiToken
}

// A type with its own MarshalJSON decides what it writes: a redacting one is
// accepted; a type json writes field by field is still refused when a field
// holds a secret (design 4.10).
func TestACustomMarshalerDecides(t *testing.T) {
	echo := func(name string) funcAct {
		return funcAct{name, func(_ context.Context, in string) (string, error) { return in, nil }}
	}
	var saved string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		out, err := workflow.Run(ctx, "card", func(context.Context) (redacted, error) {
			return redacted{Token: "tok_PLANTED", Last4: "4242"}, nil
		})
		if err != nil {
			return "", err
		}
		b, _ := json.Marshal(out)
		saved = string(b)
		return workflow.Do(ctx, "echo", echo("echo"), "x")
	})
	if out, err := workflow.RunInline(bg, fl, "x"); out != "x" || err != nil || strings.Contains(saved, "PLANTED") {
		t.Fatalf("%q %v, saved %s", out, err, saved)
	}
	refused := workflow.Define("g", func(ctx workflow.Ctx, _ string) (openCard, error) {
		return workflow.Run(ctx, "card", func(context.Context) (openCard, error) { return openCard{Token: "tok_PLANTED"}, nil })
	})
	if _, err := workflow.RunInline(bg, refused, "x"); !errors.Is(err, workflow.ErrSecret) {
		t.Fatalf("a default-encoded secret: %v", err)
	}
}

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
		if _, err := workflow.Do(ctx, "card", funcAct{"card", func(context.Context, string) (string, error) { return plantedSecret, nil }}, "x"); err != nil {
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
		return workflow.Do(ctx, "charge", funcAct{"charge", func(context.Context, string) (string, error) {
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
