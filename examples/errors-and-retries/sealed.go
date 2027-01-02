package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
)

// keyService is a codec whose key service is away when the first result of a call is sealed.
type keyService struct {
	journal.Codec
	away bool
}

// Marshal implements journal.Codec.
func (k *keyService) Marshal(ctx context.Context, info journal.CodecInfo, v any) ([]byte, error) {
	if k.away && info.Key != "" && info.Payload == journal.PayloadOutput {
		k.away = false
		return nil, errors.New("the key service is away")
	}
	return k.Codec.Marshal(ctx, info, v)
}

// unsealed pays once while the key service is away for a moment. The provider keeps one
// payment for each key it was sent.
func unsealed(ctx context.Context, w io.Writer, dir string, sendKey bool, opts ...workflow.CallOption) (payments int, err error) {
	taken := map[string]bool{}
	flow := workflow.Define("pay", func(ctx workflow.Ctx, p Payment) (string, error) {
		return workflow.Run(ctx, "charge", func(ctx context.Context) (string, error) {
			key := fmt.Sprint("request ", len(taken)+1)
			if sendKey {
				key, _ = workflow.CallKey(ctx)
			}
			fmt.Fprintln(w, "  the action runs")
			taken[key] = true
			return "ch_1", nil
		}, opts...)
	})
	store := journal.WithCodec(filestore.Dir(dir), &keyService{Codec: codec.JSON(), away: true})
	clk := clock.NewFake(time.Date(2026, 5, 4, 9, 0, 0, 0, time.UTC))
	_, err = workflow.RunInline(ctx, flow, Payment{Order: "o-9", Cents: 2500}, workflow.Store(store), workflow.Clock(clk))
	return len(taken), err
}

// keyServiceAway shows the three things that can happen then.
func keyServiceAway(ctx context.Context, w io.Writer) error {
	again := workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second})
	for _, c := range []struct {
		title   string
		sendKey bool
		opts    []workflow.CallOption
	}{
		{"a Retry, and the key is sent:", true, []workflow.CallOption{again}},
		{"a Retry, and no key is sent:", false, []workflow.CallOption{again}},
		{"no Retry:", false, nil},
	} {
		dir, err := os.MkdirTemp("", "unsealed")
		if err != nil {
			return err
		}
		fmt.Fprintln(w, c.title)
		payments, err := unsealed(ctx, w, dir, c.sendKey, c.opts...)
		fmt.Fprintln(w, "  payments:", payments, "unsaved:", errors.Is(err, workflow.ErrUnsaved))
		if err := os.RemoveAll(dir); err != nil {
			return err
		}
	}
	return nil
}
