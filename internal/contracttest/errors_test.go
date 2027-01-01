package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

var errDeclined = errors.New("card declined")

type quotaError struct{ Left int }

func (e *quotaError) Error() string { return fmt.Sprintf("quota: %d left", e.Left) }

// A run that failed on a permanent error is continued once the
// cause is fixed, and what succeeded stays.
func TestAPermanentFailureIsContinuedOnceFixed(t *testing.T) {
	st := journal.NewMemoryJournal()
	fixed, envs, builds := false, 0, 0
	fl := workflow.Define("preview", func(ctx workflow.Ctx, _ int) (string, error) {
		env, err := workflow.Run(ctx, "create-env", func(context.Context) (string, error) { envs++; return "env-1", nil })
		if err != nil {
			return "", err
		}
		img, err := workflow.Run(ctx, "build", func(context.Context) (string, error) {
			builds++
			if !fixed {
				return "", workflow.Permanent(errors.New("registry login expired"))
			}
			return "image", nil
		})
		return env + " " + img, err
	})
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
	_, err := workflow.RunInline(bg, fl, 0, opts...)
	if err == nil || workflow.IsPermanent(err) || !strings.Contains(err.Error(), "may still stand: create-env#0") { // the environment stands
		t.Fatal(err)
	}
	fixed = true
	v, err := st.View(bg, "r")
	if err != nil {
		t.Fatal(err)
	}
	out, err := workflow.RunInline(bg, fl, 0, append(opts, workflow.ResetFrom(v.Anchor))...)
	if err != nil || out != "env-1 image" || envs != 1 || builds != 2 {
		t.Fatal(out, err, envs, builds)
	}
}

// A failed call is one error on every pass: its text, its codes and its
// registered types, never what only the live error knew.
func TestCallErrorIsTheSameOnEveryPass(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("pay/declined", errDeclined)
	if err := workflow.RegisterErrorType[*quotaError](codes, "api/quota"); err != nil {
		t.Fatal(err)
	}
	unregistered := errors.New("unregistered")
	var seen []string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		fail := func(id string, err error) error {
			_, got := workflow.Run(ctx, id, func(context.Context) (int, error) { return 0, err })
			return got
		}
		a := fail("a", workflow.Permanent(fmt.Errorf("charge: %w", errDeclined)))
		b := fail("b", fmt.Errorf("call: %w", &quotaError{3}))
		c := fail("c", unregistered)
		var q *quotaError
		var ce *workflow.CallError
		seen = append(seen, fmt.Sprintf("%v|%v %v|%v %v %v|%v %v|%v",
			a, errors.Is(a, errDeclined), workflow.IsPermanent(a),
			b, errors.As(b, &q) && q.Left == 3, errors.Is(b, errDeclined),
			c, errors.Is(c, unregistered), errors.As(c, &ce) && ce.Code() == ""))
		if err := workflow.Sleep(ctx, "z", time.Second); err != nil { // the errors are read back in the next pass
			return 0, err
		}
		return 0, a
	})
	_, err := workflow.RunInline(bg, fl, 0, workflow.WithErrors(codes), workflow.Clock(clock.NewFake(startOf2026)))
	if len(seen) < 2 || seen[len(seen)-1] != seen[0] ||
		seen[0] != "a#0: charge: card declined|true true|b#0: call: quota: 3 left true false|c#0: unregistered false|true" {
		t.Fatalf("%q", seen)
	}
	if !errors.Is(err, errDeclined) || workflow.IsPermanent(err) || !strings.Contains(err.Error(), "may still stand: b#0") {
		t.Fatalf("the run's error lost its codes, or speaks for b and c too: %v", err)
	}
	// Another host's table reads the code as plain text, never as its own.
	other := workflow.NewErrorCodes().MustRegister("ship/declined", errors.New("shipping declined"))
	if other.Code(errDeclined) != "" || codes.Code(errDeclined) != "pay/declined" {
		t.Fatal("codes leak between tables")
	}
}

func TestErrorCodeRefusals(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("a/b", errDeclined)
	for _, code := range []string{"", "declined", "permanent", "/x", "x/", "a/b", "a/b+c"} {
		if err := codes.Register(code, errors.New("x")); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("code %q: %v", code, err)
		}
	}
	if !errors.Is(codes.Register("a/c", nil), workflow.ErrMisuse) || !errors.Is(workflow.RegisterErrorType[*quotaError](codes, "a/b"), workflow.ErrMisuse) {
		t.Error("a nil sentinel or a taken code was accepted")
	}
	defer func() {
		if recover() == nil {
			t.Error("MustRegister did not panic")
		}
	}()
	codes.MustRegister("bare", errDeclined)
}

type selfPermanent struct{}

func (selfPermanent) Error() string   { return "no" }
func (selfPermanent) Permanent() bool { return true }

func TestPermanent(t *testing.T) {
	if workflow.Permanent(nil) != nil || workflow.IsPermanent(nil) || workflow.IsPermanent(errDeclined) {
		t.Fatal("permanent without a mark")
	}
	if !workflow.IsPermanent(fmt.Errorf("x: %w", workflow.Permanent(errDeclined))) || !workflow.IsPermanent(selfPermanent{}) ||
		!errors.Is(workflow.Permanent(errDeclined), errDeclined) {
		t.Fatal("a mark was lost")
	}
}

// saysOf is an error that says of itself, and of what it wraps, whether it is permanent.
type saysOf struct {
	no   bool
	says error
}

func (e saysOf) Error() string   { return fmt.Sprintf("permanent %v: %v", e.no, e.says) }
func (e saysOf) Permanent() bool { return e.no }
func (e saysOf) Unwrap() error   { return e.says }

// Of joined errors each is asked whether it is permanent, in whatever order they stand, and
// one that says it is not wins: it may be a charge with no answer beside a no. The saved
// error says the same, and only a no ends the tries.
func TestEachOfJoinedErrorsIsAskedIfItIsPermanent(t *testing.T) {
	yes, not := saysOf{true, errDeclined}, saysOf{false, errDeclined}
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"not, then yes":           {errors.Join(not, yes), false},
		"yes, then not":           {errors.Join(yes, not), false},
		"yes, twice":              {errors.Join(yes, yes), true},
		"in one text":             {fmt.Errorf("%w and %w", yes, not), false},
		"a join in a join":        {errors.Join(yes, fmt.Errorf("x: %w", errors.Join(errDeclined, not))), false},
		"not, then marked":        {errors.Join(not, workflow.Permanent(errDeclined)), false},
		"not, twice":              {errors.Join(not, not), false},
		"not, for what it wraps":  {saysOf{false, yes}, false},
		"yes, around both":        {saysOf{true, errors.Join(not, yes)}, true},
		"yes beside a plain one":  {errors.Join(errDeclined, yes), true},
		"not beside a plain one":  {errors.Join(errDeclined, not), false},
		"yes beside unsaved work": {errors.Join(yes, workflow.ErrUnsaved), false},
	} {
		t.Run(name, func(t *testing.T) {
			if got := workflow.IsPermanent(c.err); got != c.want {
				t.Fatalf("IsPermanent is %v, want %v", got, c.want)
			}
			if errors.Is(c.err, workflow.ErrUnsaved) {
				return // no other try follows it either
			}
			tries := 0
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
				_, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { tries++; return 0, c.err }, workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
				if got := workflow.IsPermanent(err); got != c.want {
					t.Errorf("the saved error is permanent: %v, want %v", got, c.want)
				}
				return 0, err
			})
			_, err := workflow.RunInline(bg, fl, 0)
			if want := map[bool]int{true: 1, false: 3}[c.want]; tries != want || err == nil {
				t.Errorf("%d tries, want %d; the run ends with %v", tries, want, err)
			}
		})
	}
}

// A charge whose reply is lost, joined to the no of another card, is not permanent: the next try,
// in the call or after a reset, sends the same key, and the bank charges once.
func TestALostChargeBesideANoKeepsItsKey(t *testing.T) {
	lost, no := saysOf{false, errors.New("no reply")}, workflow.Permanent(errDeclined)
	for name, joined := range map[string]error{"lost, then a no": errors.Join(lost, no), "a no, then lost": errors.Join(no, lost)} {
		for _, attempts := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s, %d tries", name, attempts), func(t *testing.T) {
				var keys []string
				fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (string, error) {
					return workflow.Do(ctx, "pay", tryAct(true, func(ctx context.Context) (string, error) {
						if keys = append(keys, callKey(ctx)); len(keys) == 1 {
							return "", joined
						}
						return "paid", nil
					}), "", workflow.Retry(workflow.RetryPolicy{Attempts: attempts}))
				})
				st := journal.NewMemoryJournal()
				out, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"))
				if attempts == 1 {
					if err == nil || workflow.IsPermanent(err) {
						t.Fatalf("setting: the run ends with %v, permanent %v", err, workflow.IsPermanent(err))
					}
					out, err = workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("pay#0"))
				}
				if err != nil || out != "paid" || len(keys) != 2 || keys[0] != keys[1] {
					t.Fatalf("%q, %v, under the keys %q: want one key, twice", out, err, keys)
				}
			})
		}
	}
}

// A run's error that wraps no failed call says where a reset will start.
func TestErrorThatWrapsNoCall(t *testing.T) {
	st := journal.NewMemoryJournal()
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, errDeclined })
		return 0, fmt.Errorf("shop: %v", err) // the mistake: %v
	})
	_, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"))
	v, _ := st.View(bg, "r")
	if v.Anchor != "a#0" || err == nil || !strings.Contains(err.Error(), "a reset starts from the last one that failed, a#0") {
		t.Fatalf("anchor %q, error %v", v.Anchor, err)
	}
}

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
// across joins and wraps.
func TestLiveAndRebuiltCodesMatch(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	if err := workflow.RegisterErrorType[revB](codes, "rev/b"); err != nil {
		t.Fatal(err)
	}
	fails := func(e error) funcAct[string, string] {
		return keyedAct("fails", func(context.Context, string) (string, error) { return "", workflow.Permanent(e) })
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
		_, err := workflow.Do(ctx, "a", keyedAct("both", func(context.Context, string) (string, error) {
			err := workflow.Permanent(errors.Join(revA{1}, revB{2}))
			live = codes.Code(err)
			return "", err
		}), "x")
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

// failed is what a reader of a failed run gets: the key of the failed call
// that ended it, its codes, and whether a call ended it at all.
type failed struct {
	call, code string
	fromCall   bool
}

func (f failed) String() string {
	return fmt.Sprintf("call %q code %q from call %v", f.call, f.code, f.fromCall)
}

// One failure reads the same on the live error, the RunError rebuilt from the
// journal and the Observer's status notice, through %w wraps, and never from
// the error's text.
func TestFailureFieldsMatch(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	fails := keyedAct("fails", func(context.Context, string) (string, error) { return "", workflow.Permanent(revA{1}) })
	for name, tc := range map[string]struct {
		body func(ctx workflow.Ctx) error
		want failed
	}{
		"a failed call": {func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "charge", fails, "x")
			return err
		}, failed{"charge#0", "permanent+rev/a", true}},
		"a wrapped call error": {func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "charge", fails, "x")
			return fmt.Errorf("billing: %w", fmt.Errorf("charging: %w", err))
		}, failed{"charge#0", "permanent+rev/a", true}},
		"two calls joined": {func(ctx workflow.Ctx) error {
			_, a := workflow.Do(ctx, "charge", fails, "x")
			_, b := workflow.Do(ctx, "refund", fails, "x")
			return errors.Join(a, b)
		}, failed{"charge#0", "permanent+rev/a", true}},
		"the flow's own error that reads like a call": {func(workflow.Ctx) error {
			return errors.New("invoice#4411: declined")
		}, failed{"", "", false}},
		"the flow's own error after a call": {func(ctx workflow.Ctx) error {
			if _, err := workflow.Do(ctx, "charge", fails, "x"); err != nil {
				return workflow.Permanent(errors.New("charge#0: gave up"))
			}
			return nil
		}, failed{"", "permanent", false}},
		"a panic": {func(workflow.Ctx) error {
			panic("invoice#4411: boom")
		}, failed{"", "", false}},
	} {
		t.Run(name, func(t *testing.T) {
			var live failed
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
				err := tc.body(ctx)
				var ce *workflow.CallError
				live = failed{code: codes.Code(err), fromCall: errors.As(err, &ce)}
				if live.fromCall {
					live.call = ce.Call()
				}
				return 0, err
			})
			var seen []failed
			_, err := workflow.RunInline(context.Background(), fl, 0, workflow.WithErrors(codes), workflow.Observe(func(o workflow.Observed) {
				if o.Status == workflow.StatusFailed {
					seen = append(seen, failed{o.Call, o.Code, o.FromCall()})
				}
			}))
			var re *workflow.RunError
			if !errors.As(err, &re) {
				t.Fatalf("%v", err)
			}
			if name != "a panic" && live != tc.want {
				t.Errorf("live: %v, want %v", live, tc.want)
			}
			rebuilt := failed{re.Call, re.Code, re.FromCall()}
			if name == "a panic" { // a panic has a built-in code of its own; it is no call
				tc.want.code = re.Code
			}
			if rebuilt != tc.want {
				t.Errorf("RunError: %v, want %v", rebuilt, tc.want)
			}
			if len(seen) != 1 || seen[0] != rebuilt {
				t.Errorf("observed %v, RunError %v", seen, rebuilt)
			}
			if s, ok := re.Err.(savedForm); !ok || s.CallKey() != re.Call || s.SavedCode() != re.Code {
				t.Errorf("the rebuilt error says call %q code %q", s.CallKey(), s.SavedCode())
			}
			if got := codes.Code(fmt.Errorf("again: %w", re.Err)); got != re.Code {
				t.Errorf("the rebuilt error wrapped again reads %q", got)
			}
		})
	}
}

// A child that a failed call ended keeps that key: the child's RunError under
// the parent's CallError reads the same as the child's own end.
func TestChildFailureFieldsMatch(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	fails := keyedAct("fails", func(context.Context, string) (string, error) { return "", workflow.Permanent(revA{1}) })
	child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Do(ctx, "charge", fails, "x")
		return 0, fmt.Errorf("child: %w", err)
	})
	var under *workflow.RunError
	parent := workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Call(ctx, "pay", child, 1)
		errors.As(err, &under)
		if !workflow.IsPermanent(err) {
			t.Errorf("the child's permanent failure is not permanent for its parent: %v", err)
		}
		return 0, err
	})
	var own []failed
	_, err := workflow.RunInline(context.Background(), parent, 0, workflow.WithErrors(codes), workflow.Observe(func(o workflow.Observed) {
		if o.Status == workflow.StatusFailed && o.Flow == "child" {
			own = append(own, failed{o.Call, o.Code, o.FromCall()})
		}
	}))
	var re *workflow.RunError
	if !errors.As(err, &re) || re.Call != "pay#0" || !re.FromCall() {
		t.Fatalf("parent: %v (%+v)", err, re)
	}
	if under == nil {
		t.Fatal("no child RunError under the CallError")
	}
	got := failed{under.Call, under.Code, under.FromCall()}
	if want := (failed{"charge#0", "permanent+rev/a", true}); got != want {
		t.Errorf("child under the call: %v, want %v", got, want)
	}
	if len(own) != 1 || own[0] != got {
		t.Errorf("child's own ends %v, under the call %v", own, got)
	}
}

// An abandoned call's code and key are fields too.
func TestAbandonedFields(t *testing.T) {
	h := newHost()
	h.outcome = workflow.Outcome{
		Status: workflow.StatusFailed,
		Error:  "charge#0: abandoned",
		Code:   "abandoned+permanent",
		Call:   "charge#0",
		Codes:  workflow.NewErrorCodes(),
	}
	_, err := order.Attach(h, order.Key("k")).Result(bg)
	var re *workflow.RunError
	if !errors.As(err, &re) || re.Call != "charge#0" || re.Code != "abandoned+permanent" || !re.FromCall() {
		t.Fatalf("%v (%+v)", err, re)
	}
}

// An author recognises a run of another version without the seam package.
func TestErrPinned(t *testing.T) {
	st := journal.NewMemoryJournal()
	v := func(n int) workflow.Flow[string, string] {
		return workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Run(ctx, "a", func(context.Context) (string, error) { return "", errors.New("no") })
		}, workflow.Version(n))
	}
	run := func(n int) error {
		_, err := workflow.RunInline(bg, v(n), "x", workflow.Store(st), workflow.RunIDOf("r"))
		return err
	}
	if err := run(1); err == nil || errors.Is(err, workflow.ErrPinned) {
		t.Fatal(err)
	}
	if err := run(2); !errors.Is(err, workflow.ErrPinned) || !errors.Is(err, journal.ErrPinned) {
		t.Fatal(err)
	}
}

// A child that waits and that this program has in another version is no failure of the store:
// the error sends nobody there.
func TestAChildOfAnotherVersionIsNoFailureOfTheStore(t *testing.T) {
	st := journal.NewMemoryJournal()
	never := workflow.NewSignal[string]("never")
	run := func(version int) error {
		kid := workflow.Define("kid", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Wait(ctx, "never", never)
		}, workflow.Version(version), workflow.Accepts(never))
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "kid", kid, in) })
		_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
		return err
	}
	if err := run(1); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("setting: the run waits for its child, and ended with %v", err)
	}
	if err := run(2); !errors.Is(err, workflow.ErrPinned) || strings.Contains(err.Error(), "the store") {
		t.Errorf("the child is pinned to version 1, and the error is: %v", err)
	}
}

// A run stopped by bytes that do not decode says "workflow: " once, and still
// matches both errors.
func TestADecodeErrorHasOnePrefix(t *testing.T) {
	kid := workflow.Define("kid", func(workflow.Ctx, string) (needsPay, error) { return needsPay{}, nil })
	for name, body := range map[string]func(workflow.Ctx) error{
		"a call's result": func(c workflow.Ctx) error {
			_, err := workflow.Run(c, "a", func(context.Context) (needsPay, error) { return needsPay{}, nil })
			return err
		},
		"a child's result": func(c workflow.Ctx) error { _, err := workflow.Call(c, "k", kid, "x"); return err },
	} {
		_, err := workflow.RunInline(bg, workflow.Define("f", func(c workflow.Ctx, _ string) (string, error) { return "", body(c) }), "x")
		if !errors.Is(err, workflow.ErrChanged) || !errors.Is(err, workflow.ErrDecode) || strings.Count(err.Error(), "workflow: ") != 1 ||
			!strings.Contains(err.Error(), "history: saved bytes do not decode into this type: the result of ") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// needsPay is written as null, which its required field may not be.
type needsPay struct {
	Pay *int `json:"pay" workflow:"required"`
}

// The action charges under its key, and then runs another flow whose own call
// was refused for good: the charge was not.
func TestPermanentFailureOfAnotherRun(t *testing.T) {
	receipt := workflow.Define("receipt", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "mail", keyedAct("mail", func(context.Context, string) (string, error) {
			return "", workflow.Permanent(errors.New("bad address"))
		}), "x")
	})
	charges := map[string]bool{} // the provider dedupes by the key
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "pay", keyedAct("pay", func(c context.Context, _ string) (string, error) {
			k, _ := workflow.CallKey(c)
			charges[k] = true
			return workflow.RunInline(c, receipt, "x")
		}), "x")
	})
	st := journal.NewMemoryJournal()
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
	v, _ := st.View(bg, "r")
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("pay#0"))
	if v.Records[0].Definite || len(charges) != 1 {
		t.Fatalf("one order was charged %d times: %v", len(charges), charges)
	}
}

// An action that passes on the no of a run it started said nothing of its own work: it may
// have charged before. The flow hears why it was refused, and not that nothing was done,
// or it would pay another way. Only Permanent of the action itself says that, or that the
// action has no effect.
func TestANoOfAnotherRunIsNoneOfTheAction(t *testing.T) {
	receipt := workflow.Define("receipt", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "mail", keyedAct("mail", func(context.Context, string) (string, error) {
			return "", workflow.Permanent(errDeclined)
		}), "x")
	})
	for name, c := range map[string]struct {
		opts []workflow.CallOption
		says func(error) error
		perm bool
	}{
		"passed on":              {nil, func(err error) error { return err }, false},
		"passed on with a text":  {nil, func(err error) error { return fmt.Errorf("receipt: %w", err) }, false},
		"its own no around it":   {nil, workflow.Permanent, true},
		"a call that only reads": {[]workflow.CallOption{workflow.ReadOnly()}, func(err error) error { return err }, true},
	} {
		t.Run(name, func(t *testing.T) {
			codes := workflow.NewErrorCodes()
			if err := codes.Register("card/declined", errDeclined); err != nil {
				t.Fatal(err)
			}
			act := keyedAct("pay", func(ctx context.Context, _ string) (string, error) {
				_, err := workflow.RunInline(ctx, receipt, "x", workflow.WithErrors(codes))
				if !workflow.IsPermanent(err) {
					t.Errorf("setting: the receipt ended %v", err)
				}
				return "", c.says(err)
			})
			var heard []error
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				_, err := workflow.Do(ctx, "pay", act, "x", c.opts...)
				heard = append(heard, err)
				return workflow.Run(ctx, "ask", func(context.Context) (string, error) { return "", errors.New("later") })
			})
			st := journal.NewMemoryJournal()
			run := func(more ...workflow.InlineOption) {
				_, _ = workflow.RunInline(bg, fl, "x", append(more, workflow.Store(st), workflow.RunIDOf("r"), workflow.WithErrors(codes))...)
			}
			run()
			run(workflow.ResetFrom("ask#0")) // a later pass reads it from the history
			if len(heard) != 2 {
				t.Fatalf("setting: the flow heard %v", heard)
			}
			for _, err := range heard {
				if !errors.Is(err, errDeclined) || workflow.IsPermanent(err) != c.perm {
					t.Errorf("the flow hears %v, declined %v, permanent %v, want %v", err, errors.Is(err, errDeclined), workflow.IsPermanent(err), c.perm)
				}
			}
		})
	}
}

// A failure that wraps two calls has a reset point, and it is the same in every run.
func TestAFailureOfTwoCallsHasOneResetPoint(t *testing.T) {
	seen := map[string]int{}
	for range 60 {
		st := journal.NewMemoryJournal()
		boom := func(context.Context) (int, error) { return 0, errors.New("x") }
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			_, e1 := workflow.Run(ctx, "a", boom)
			_, e2 := workflow.Run(ctx, "b", boom)
			return 0, errors.Join(e1, e2)
		})
		_, _ = workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r"))
		v, _ := st.View(bg, "r")
		seen[v.Anchor]++
	}
	if len(seen) != 1 || seen[""] > 0 {
		t.Fatalf("one failure, want one reset point: %v", seen)
	}
}

type slowIs struct {
	codes *workflow.ErrorCodes
	once  *sync.Once
}

func (slowIs) Error() string { return "slow" }
func (s slowIs) Is(target error) bool {
	if strings.HasPrefix(target.Error(), "mine") {
		s.once.Do(func() {
			registered := make(chan struct{})
			go func() { defer close(registered); _ = s.codes.Register("a/late", errors.New("late")) }()
			<-registered // which it never is while the reader holds the lock
		})
	}
	return false
}

func TestReadingACodeWhileARegisterWaits(t *testing.T) {
	mine := errors.New("mine")
	codes := workflow.NewErrorCodes().MustRegister("a/mine", mine)
	var call error
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, call = workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, mine })
		return 0, nil
	})
	_, _ = workflow.RunInline(bg, fl, 1, workflow.WithErrors(codes))
	done := make(chan string)
	go func() { done <- codes.Code(errors.Join(slowIs{codes, &sync.Once{}}, call)) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ErrorCodes.Code of a *CallError deadlocks with a Register that waits for the lock")
	}
}

type secretErr struct{ Token apiToken }

type apiToken string

func (apiToken) WorkflowSecret() {}

type statusErr struct{ Status int }

func (secretErr) Error() string { return "secret" }
func (statusErr) Error() string { return "status" }

// When the first registered type that matches cannot keep its value (it
// holds a secret), the next one keeps its own.
func TestTheNextTypeKeepsItsValue(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[secretErr](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	if err := workflow.RegisterErrorType[statusErr](codes, "rev/b"); err != nil {
		t.Fatal(err)
	}
	var inBody statusErr
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (int, error) {
		_, err := workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) {
			return "", workflow.Permanent(errors.Join(secretErr{}, statusErr{402}))
		}), "x")
		errors.As(err, &inBody)
		return 0, err
	})
	_, err := workflow.RunInline(bg, fl, "x", workflow.WithErrors(codes))
	var got statusErr
	if inBody.Status != 402 || !errors.As(err, &got) || got.Status != 402 {
		t.Fatalf("in body %d, result %v %d", inBody.Status, errors.As(err, &got), got.Status)
	}
}

// A run that returns another run's end has no failed call of its own: the keys
// inside a RunError are that run's.
func TestAnotherRunsCallIsNotThisRunsCall(t *testing.T) {
	inner := workflow.Define("inner", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) {
			return "", workflow.Permanent(errors.New("declined"))
		}), "x")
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

// Whatever stops a run under RunInline, the error names the run, so whoever reads
// it can go on with that run.
func TestAnInlineErrorNamesItsRun(t *testing.T) {
	ok := workflow.NewSignal[string]("ok")
	for status, body := range map[workflow.RunStatus]func(workflow.Ctx) error{
		workflow.StatusFailed:    func(workflow.Ctx) error { return errors.New("down") },
		workflow.StatusWaiting:   func(ctx workflow.Ctx) error { _, err := workflow.Wait(ctx, "w", ok); return err },
		workflow.StatusCancelled: func(ctx workflow.Ctx) error { return workflow.Sleep(ctx, "z", time.Hour) },
	} {
		opts := []workflow.DefineOption{workflow.Accepts(ok)}
		if status == workflow.StatusCancelled {
			opts = append(opts, workflow.Timeout(time.Minute))
		}
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { return 0, body(ctx) }, opts...)
		_, err := workflow.RunInline(bg, fl, 0, workflow.RunIDOf("r"), workflow.Clock(clock.NewFake(startOf2026)))
		var re *workflow.RunError
		if !errors.As(err, &re) || re.Status != status || re.Ref.ID != "r" || re.Ref.Flow != "f" {
			t.Errorf("%s: %#v", status, err)
		}
	}
	id := "before"
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Wait(ctx, id, workflow.NewSignal[int]("n"))
	}, workflow.Accepts(workflow.NewSignal[int]("n")))
	st := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r")); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal("setting:", err)
	}
	id = "after"
	_, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"))
	var re *workflow.RunError
	if !errors.As(err, &re) || re.Status != workflow.StatusChanged || re.Ref.ID != "r" || re.Ref.Flow != "f" {
		t.Errorf("changed: %#v", err)
	}
}

// A CallError an app builds is the flow's own error: its key and codes are
// never trusted, on the live error or the rebuilt one, so app text such as an
// email never reaches RunError.Call, Observed.Call or a child's end.
func TestACallErrorOfAnAppIsNotTrusted(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[revA](codes, "rev/a"); err != nil {
		t.Fatal(err)
	}
	const email = "customer-4411" // app text, as an email would be
	spoof := func(in string) error {
		return fmt.Errorf("charging: %w", &workflow.CallError{Msg: in + "#0: declined"}) // the most an app can build: no key, no codes
	}
	if got := codes.Code(spoof(email)); got != "" {
		t.Fatalf("the live spoof reads code %q", got)
	}
	if errors.Is(spoof(email), workflow.ErrTimeout) {
		t.Fatal("the live spoof matches a built-in code")
	}
	child := workflow.Define("child", func(ctx workflow.Ctx, in string) (int, error) { return 0, spoof(in) })
	var under *workflow.RunError
	parent := workflow.Define("parent", func(ctx workflow.Ctx, in string) (int, error) {
		_, err := workflow.Call(ctx, "pay", child, in)
		errors.As(err, &under)
		return 0, err
	})
	for _, fl := range []workflow.Flow[string, int]{child, parent} {
		var seen []failed
		_, err := workflow.RunInline(bg, fl, email, workflow.WithErrors(codes), workflow.Observe(func(o workflow.Observed) {
			if o.Status == workflow.StatusFailed && o.Flow == "child" {
				seen = append(seen, failed{o.Call, o.Code, o.FromCall()})
			}
		}))
		var re *workflow.RunError
		if !errors.As(err, &re) {
			t.Fatalf("%s: %v", fl.Name(), err)
		}
		own := re
		if fl.Name() == "parent" {
			if re.Call != "pay#0" || !re.FromCall() {
				t.Errorf("parent: call %q", re.Call)
			}
			if under == nil {
				t.Fatal("no child RunError under the parent's call")
			}
			own = under
		}
		got := failed{own.Call, own.Code, own.FromCall()}
		if (got != failed{}) {
			t.Errorf("%s: the child reads %v, want the flow's own error", fl.Name(), got)
		}
		if len(seen) != 1 || seen[0] != (failed{}) {
			t.Errorf("%s: observed %v", fl.Name(), seen)
		}
		if s, ok := own.Err.(savedForm); !ok || s.CallKey() != "" || s.SavedCode() != "" {
			t.Errorf("%s: the rebuilt error carries %v", fl.Name(), own.Err)
		}
		var a revA
		if errors.As(own, &a) || codes.Code(fmt.Errorf("again: %w", own)) != "" {
			t.Errorf("%s: the rebuilt spoof matches a code", fl.Name())
		}
	}
}

// Every error the package exports is found again with errors.Is in the error of a
// saved call. A new one needs its built-in code, or this list fails.
func TestEveryExportedErrorSurvivesACall(t *testing.T) {
	exported := map[string]error{
		"ErrChanged": workflow.ErrChanged, "ErrMisuse": workflow.ErrMisuse, "ErrUnknownSignal": workflow.ErrUnknownSignal, "ErrCancelled": workflow.ErrCancelled,
		"ErrTimeout": workflow.ErrTimeout, "ErrNoDryRun": workflow.ErrNoDryRun, "ErrUnsaved": workflow.ErrUnsaved, "ErrNotFound": workflow.ErrNotFound, "ErrRunEnded": workflow.ErrRunEnded,
		"ErrPinned": workflow.ErrPinned, "ErrExists": workflow.ErrExists, "ErrKeyConflict": workflow.ErrKeyConflict, "ErrSkipped": workflow.ErrSkipped,
		"ErrSecret": workflow.ErrSecret, "ErrDecode": workflow.ErrDecode, "ErrWaiting": workflow.ErrWaiting, "ErrUnsupported": workflow.ErrUnsupported,
	}
	src, err := os.ReadFile("../../errors.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range regexp.MustCompile(`(?m)^\t(Err[A-Z]\w*) += `).FindAllSubmatch(src, -1) {
		if exported[string(m[1])] == nil {
			t.Errorf("%s is not in this test", m[1])
		}
	}
	for name, sentinel := range exported {
		t.Run(name, func(t *testing.T) {
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (bool, error) {
				_, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, fmt.Errorf("asked: %w", sentinel) })
				return errors.Is(err, sentinel), nil
			})
			if found, err := workflow.RunInline(bg, fl, 0); err != nil || !found {
				t.Errorf("errors.Is in the body: %v, %v", found, err)
			}
		})
	}
}

// An event keeps the text of an error and of a duration.
func TestAnEventKeepsErrorsAndDurationsAsText(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		var none error
		return 0, workflow.Event(ctx, "note", "refused", workflow.Attrs(slog.Any("err", errors.New("card refused")), slog.Any("none", none),
			slog.Duration("after", 90*time.Second), slog.Group("in", slog.Any("err", errors.New("no answer"))), slog.Int("n", 3)))
	})
	st := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	v, err := st.View(bg, "r")
	if err != nil {
		t.Fatal(err)
	}
	var line journal.EventLine
	if err := json.Unmarshal(v.Records[0].Output, &line); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"err": "card refused", "none": nil, "after": "1m30s", "in": map[string]any{"err": "no answer"}, "n": 3.0}
	if !reflect.DeepEqual(line.Attrs, want) {
		t.Errorf("saved %v, want %v", line.Attrs, want)
	}
}
