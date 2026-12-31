package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// receipt is a result whose marshaler may fail.
type receipt struct {
	Rate float64
	Err  error `json:"-"`
}

func (r receipt) MarshalJSON() ([]byte, error) {
	if r.Err != nil {
		return nil, r.Err
	}
	return []byte(`{}`), nil
}

// Work that was done and whose result cannot be saved is no refusal: not for the
// body, on no pass, and not for who reads the run's end. It is done once.
func TestAResultThatCannotBeSavedIsNoRefusal(t *testing.T) {
	marked := workflow.Permanent(errors.New("no rate"))
	charged := 0
	charge := func(v any) workflow.Flow[int, string] {
		return workflow.Define("order", func(ctx workflow.Ctx, _ int) (string, error) {
			_, err := workflow.Run(ctx, "charge", func(context.Context) (any, error) { charged++; return v, nil }, workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
			for range 2 { // the error of the pass that made the call, and of one that reads it
				if err == nil || !errors.Is(err, workflow.ErrUnsaved) || workflow.IsPermanent(err) {
					t.Errorf("in the body: %v, ErrUnsaved %v, permanent %v; want true and false", err, errors.Is(err, workflow.ErrUnsaved), workflow.IsPermanent(err))
				}
				if serr := workflow.Sleep(ctx, "nap", time.Second); serr != nil {
					return "", serr
				}
			}
			return "", err
		})
	}
	output := func(v any) workflow.Flow[int, any] {
		return workflow.Define("job", func(workflow.Ctx, int) (any, error) { charged++; return v, nil }, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3}))
	}
	ends := map[string]func(...workflow.InlineOption) error{}
	for name, v := range map[string]any{
		"a NaN":                              math.NaN(),
		"a marshaler with a permanent error": receipt{Err: marked},
		"a marshaler that says it of itself": receipt{Err: selfPermanent{}},
		"an id that is not UTF-8":            "ch_caf\xe9",
		"such an id deep inside":             []any{map[string]string{"id": "ch_caf\xe9"}},
		"raw JSON that is not UTF-8":         json.RawMessage("\"\xe9\""),
	} {
		ends["a call with "+name] = func(o ...workflow.InlineOption) error {
			_, err := workflow.RunInline(bg, charge(v), 0, o...)
			return err
		}
		ends["a job with "+name] = func(o ...workflow.InlineOption) error {
			_, err := workflow.RunInline(bg, output(v), 0, o...)
			return err
		}
	}
	for name, run := range ends {
		t.Run(name, func(t *testing.T) {
			charged = 0
			err := run(workflow.Clock(clock.NewFake(startOf2026)))
			if err == nil || !errors.Is(err, workflow.ErrUnsaved) || workflow.IsPermanent(err) || charged != 1 {
				t.Errorf("%v: ErrUnsaved %v, permanent %v, done %d times; want true, false, 1", err, errors.Is(err, workflow.ErrUnsaved), workflow.IsPermanent(err), charged)
			}
		})
	}
}

// A result that the codec refuses for good is the same error once the tries are used
// up, whatever the codec says of itself.
func TestAResultTheCodecRefusesIsNoRefusal(t *testing.T) {
	c := cannotSeal{Codec: &xorCodec{key: 3, hash: "k"}, what: journal.PayloadOutput, key: "a#0", why: workflow.Permanent(errors.New("too long"))}
	for name, x := range map[string]struct {
		key  string
		runs int
	}{"of a call": {"a#0", 2}, "of the flow": {"", 1}} {
		t.Run(name, func(t *testing.T) {
			c.key = x.key
			runs := 0
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
				return workflow.Run(ctx, "a", func(context.Context) (int, error) { runs++; return 1, nil }, workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
			})
			_, err := workflow.RunInline(bg, fl, 0, workflow.Store(journal.WithCodec(journal.NewMemoryJournal(), c)), workflow.Clock(clock.NewFake(startOf2026)))
			if err == nil || !errors.Is(err, workflow.ErrUnsaved) || workflow.IsPermanent(err) || runs != x.runs {
				t.Errorf("%v: ErrUnsaved %v, permanent %v, done %d times; want true, false, %d", err, errors.Is(err, workflow.ErrUnsaved), workflow.IsPermanent(err), runs, x.runs)
			}
		})
	}
}
