package workflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
)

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
// holds a secret (design 4.10; M1 blind review 11, B1).
func TestACustomMarshalerDecides(t *testing.T) {
	echo := func(name string) rvAct {
		return rvAct{name, func(_ context.Context, in string) (string, error) { return in, nil }}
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

// A run that returns another run's end has no failed call of its own: the
// keys inside a RunError are that run's (design 4.6; M1 blind review 11, m1).
func TestAnotherRunsCallIsNotThisRunsCall(t *testing.T) {
	inner := workflow.Define("inner", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
			return "", workflow.Permanent(errors.New("declined"))
		}}, "x")
	})
	outer := workflow.Define("outer", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.RunInline(context.Background(), inner, in)
		return "", err
	})
	_, err := workflow.RunInline(bg, outer, "x")
	var re *workflow.RunError
	if !errors.As(err, &re) || re.Call != "" || re.FromCall() {
		t.Fatalf("%v: call %q", err, re.Call)
	}
}

// A snooze that does not fit fails the call for good, and its After sees that
// failure, not a snooze, with the real count (M1 blind review 11, I2).
func TestASnoozeThatDoesNotFitIsAFailure(t *testing.T) {
	codes := workflow.NewErrorCodes()
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
			return "", workflow.Snooze(time.Hour)
		}}, "x", workflow.Retry(workflow.RetryPolicy{Until: time.Minute}))
	})
	var seen []workflow.CallResult
	_, err := workflow.RunInline(bg, fl, "x", workflow.WithErrors(codes), workflow.Hook(workflow.Hooks{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
		seen = append(seen, r)
	}}))
	if err == nil || !strings.Contains(err.Error(), "past its policy's Until after 0 snoozes") {
		t.Fatalf("run: %v", err)
	}
	if len(seen) != 1 || seen[0].Snoozed || seen[0].Err == nil || codes.Code(seen[0].Err) == "snooze" || !strings.Contains(seen[0].Err.Error(), "past its policy") {
		t.Fatalf("After %+v", seen)
	}
}
