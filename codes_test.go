package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
)

// revA and revB read the same JSON, so an error saved as one must never be
// decoded as the other.
type revA struct{ N int }
type revB struct{ N int }

func (revA) Error() string { return "rev a" }
func (revB) Error() string { return "rev b" }

type savedForm interface {
	SavedCode() string
	CallKey() string
}

// The live error and the error rebuilt from the journal carry the same codes,
// across joins and wraps (design 4.6).
func TestLiveAndRebuiltCodesMatch(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	if err := workflow.RegisterErrorType[revB](codes, "rev/b"); err != nil {
		t.Fatal(err)
	}
	fails := func(e error) rvAct {
		return rvAct{"fails", func(context.Context, string) (string, error) { return "", workflow.Permanent(e) }}
	}
	for name, shape := range map[string]func(a, b error) error{
		"a join":         func(a, b error) error { return errors.Join(a, b) },
		"a wrapped join": func(a, b error) error { return fmt.Errorf("both: %w", errors.Join(a, b)) },
		"two wraps":      func(a, b error) error { return fmt.Errorf("%w and %w", a, b) },
		"a join in a join": func(a, b error) error {
			return errors.Join(fmt.Errorf("first: %w", a), errors.Join(b))
		},
	} {
		t.Run(name, func(t *testing.T) {
			var live string
			var seen []error
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
				_, a := workflow.Do(ctx, "a", fails(revA{1}), "x")
				_, b := workflow.Do(ctx, "b", fails(revB{2}), "x")
				err := shape(a, b)
				live = codes.Code(err)
				return 0, err
			})
			_, err := workflow.RunInline(context.Background(), fl, 0, workflow.WithErrors(codes), workflow.Observe(func(o workflow.Observed) {
				if o.Status == workflow.StatusFailed && o.Err != nil {
					seen = append(seen, o.Err)
				}
			}))
			var re *workflow.RunError
			if !errors.As(err, &re) {
				t.Fatal(err)
			}
			if want := "permanent+rev/a+rev/b"; live != want {
				t.Fatalf("live %q, want %q", live, want)
			}
			for _, rebuilt := range append(seen, re.Err) {
				s, ok := rebuilt.(savedForm)
				if !ok {
					t.Fatalf("%T has no saved form", rebuilt)
				}
				if got := codes.Code(rebuilt); got != live || s.SavedCode() != live {
					t.Errorf("rebuilt %q, saved %q, live %q", got, s.SavedCode(), live)
				}
				if s.CallKey() != "a#0" {
					t.Errorf("call key %q", s.CallKey())
				}
				var a revA
				var b revB
				if !errors.As(rebuilt, &a) || a.N != 1 || errors.As(rebuilt, &b) {
					t.Errorf("as a %v (%d), as b %v", errors.As(rebuilt, &a), a.N, errors.As(rebuilt, &b))
				}
				if got := codes.Code(fmt.Errorf("again: %w", rebuilt)); got != live {
					t.Errorf("a rebuilt error wrapped again reads %q", got)
				}
			}
			if len(seen) == 0 {
				t.Fatal("no observer saw the failure")
			}
		})
	}
}

// The table lists every code it reads back.
func TestErrorCodesList(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("pay/declined", errors.New("declined"))
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	got := codes.Codes()
	for _, want := range []string{"abandoned", "permanent", "timeout", "cancelled", "pay/declined", "rev/a"} {
		if !slices.Contains(got, want) {
			t.Errorf("%v lacks %q", got, want)
		}
	}
	if !slices.IsSorted(got) {
		t.Errorf("%v is not sorted", got)
	}
}

// A saved abandoned code reads back on the rebuilt error, with the call key.
func TestAbandonedReadsBack(t *testing.T) {
	h := newHost()
	codes := workflow.NewErrorCodes()
	h.outcome = workflow.Outcome{Status: workflow.StatusFailed, Error: "charge#0: abandoned", Code: "abandoned+permanent", Call: "charge#0", Codes: codes}
	_, err := order.Attach(h, order.Key("k")).Result(bg)
	var re *workflow.RunError
	if !errors.As(err, &re) {
		t.Fatal(err)
	}
	s, ok := re.Err.(savedForm)
	if !ok || s.CallKey() != "charge#0" || s.SavedCode() != "abandoned+permanent" || codes.Code(re.Err) != "abandoned+permanent" {
		t.Fatalf("%T %v: code %q", re.Err, ok, codes.Code(re.Err))
	}
}

// One action error that is of two registered types keeps both codes, and
// the call's error reads back the same codes.
func TestOneErrorOfTwoTypes(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	if err := workflow.RegisterErrorType[revB](codes, "rev/b"); err != nil {
		t.Fatal(err)
	}
	var live, rebuilt, saved string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Do(ctx, "a", rvAct{"both", func(context.Context, string) (string, error) {
			err := workflow.Permanent(errors.Join(revA{1}, revB{2}))
			live = codes.Code(err)
			return "", err
		}}, "x")
		var ce *workflow.CallError
		if errors.As(err, &ce) {
			rebuilt, saved = codes.Code(err), ce.Code()
		}
		return 0, err
	})
	if _, err := workflow.RunInline(context.Background(), fl, 0, workflow.WithErrors(codes)); err == nil {
		t.Fatal("the run did not fail")
	}
	if want := "permanent+rev/a+rev/b"; live != want || rebuilt != want || saved != want {
		t.Fatalf("live %q, rebuilt %q, saved %q, want %q", live, rebuilt, saved, want)
	}
}

// claims says it was saved under a code, but it is the app's own error, not
// one the library rebuilt.
type claims struct{}

func (claims) Error() string     { return "claims" }
func (claims) SavedCode() string { return "rev/a" }

// Only an error the library rebuilt hands its saved codes on.
func TestAClaimedCodeIsNotTaken(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	if got := codes.Code(fmt.Errorf("x: %w", claims{})); got != "" {
		t.Fatalf("code %q", got)
	}
}
