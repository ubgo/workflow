package contracttest

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// refusing is a codec that refuses some payloads for good, with an error that is marked permanent.
// It knows nothing of what the run did.
type refusing struct {
	workflow.Codec
	seal func(journal.CodecInfo) bool
	open func(journal.CodecInfo) bool
}

var errSealed = errors.New("the key service refuses this payload")

func (c *refusing) Marshal(ctx context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if c.seal != nil && c.seal(i) {
		return nil, workflow.Permanent(errSealed)
	}
	return c.Codec.Marshal(ctx, i, v)
}

func (c *refusing) Unmarshal(ctx context.Context, i workflow.CodecInfo, b []byte, v any) error {
	if c.open != nil && c.open(i) {
		return workflow.Permanent(errSealed)
	}
	return c.Codec.Unmarshal(ctx, i, b, v)
}

// A permanent error of a run says that nothing it did stands. The order charged, and then the codec
// refuses a payload: whoever trusts such an error gives nothing back.
func TestAPermanentErrorOfTheCodecIsNoWordOnTheRun(t *testing.T) {
	ctx, price := context.Background(), workflow.NewSignal[string]("price")
	kid := workflow.Define("kid", func(workflow.Ctx, int) (int, error) { return 1, nil })
	type step = func(ctx workflow.Ctx) error
	for name, x := range map[string]struct {
		next  step // after the charge
		first bool // the codec works in the first pass
		seal  func(journal.CodecInfo) bool
		open  func(journal.CodecInfo) bool
		more  []workflow.InlineOption // of the pass in which it does not
	}{
		"the input of a child": {
			next: func(ctx workflow.Ctx) error { _, err := workflow.Call(ctx, "kid", kid, 1); return err },
			seal: func(i journal.CodecInfo) bool { return i.Run != "r" && i.Payload == journal.PayloadInput },
		},
		"the input of the run, as it is started again": {
			next:  func(workflow.Ctx) error { return errors.New("no courier") },
			first: true,
			seal:  func(i journal.CodecInfo) bool { return i.Key == "" && i.Payload == journal.PayloadInput },
			more:  []workflow.InlineOption{workflow.ResetFrom("charge#0")},
		},
		"a signal": {
			next: func(ctx workflow.Ctx) error { _, err := workflow.Wait(ctx, "price", price); return err },
			seal: func(i journal.CodecInfo) bool { return i.Payload == journal.PayloadSignal },
			more: []workflow.InlineOption{workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"10"`), nil })},
		},
		"the output of a run that is done, as it is read": {
			next:  func(workflow.Ctx) error { return nil },
			first: true,
			open:  func(i journal.CodecInfo) bool { return i.Key == "" && i.Payload == journal.PayloadOutput },
		},
	} {
		t.Run(name, func(t *testing.T) {
			charges := 0
			order := workflow.Define("order", func(ctx workflow.Ctx, _ int) (int, error) {
				if _, err := workflow.Do(ctx, "charge", testAction[int, int]{"charge", func(context.Context, int) (int, error) { charges++; return 1, nil }}, 10); err != nil {
					return 0, err
				}
				return 1, x.next(ctx)
			}, workflow.Accepts(price))
			c := &refusing{Codec: &xorCodec{key: 3, hash: "k"}}
			st := journal.WithCodec(journal.NewMemoryJournal(), c)
			if x.first {
				_, _ = workflow.RunInline(ctx, order, 0, workflow.Store(st), workflow.RunIDOf("r"))
				if charges != 1 {
					t.Fatalf("the order made %d charges before the codec refuses anything, want 1", charges)
				}
			}
			c.seal, c.open = x.seal, x.open
			_, err := workflow.RunInline(ctx, order, 0, append(x.more, workflow.Store(st), workflow.RunIDOf("r"))...)
			if !errors.Is(err, errSealed) {
				t.Fatalf("the error is not that of the codec: %v", err)
			}
			if charges != 1 {
				t.Errorf("the order made %d charges, want 1", charges)
			}
			if workflow.IsPermanent(err) {
				t.Errorf("the error says that nothing stands, and a charge does: %v", err)
			}
		})
	}
}
