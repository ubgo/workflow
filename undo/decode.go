package undo

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// decoder opens one effect's saved payloads with the target run's codec info
// (its run id, key, flow and labels), never the undo run's.
type decoder struct {
	store  journal.InlineStore
	effect effect
}

func (d decoder) input(ctx context.Context, b []byte, v any) error {
	return d.open(ctx, d.effect.Codec, journal.PayloadInput, b, v)
}

func (d decoder) output(ctx context.Context, b []byte, v any) error {
	return d.open(ctx, d.effect.OutCodec, journal.PayloadOutput, b, v)
}

func (d decoder) open(ctx context.Context, name string, what journal.Payload, b []byte, v any) error {
	if name == "" {
		name = journal.JSONCodec
	}
	if len(b) == 0 {
		return workflow.Permanent(fmt.Errorf("%w: %s of %s was not kept", workflow.ErrDecode, what, d.effect.Path))
	}
	info := journal.CodecInfo{Run: d.effect.Run, RunKey: d.effect.RunKey, Flow: d.effect.Flow, Key: d.effect.Key, Payload: what, Labels: d.effect.Labels}
	c := journal.CodecOf(d.store)
	switch {
	case c != nil && c.Name() == name:
		if err := c.Unmarshal(ctx, info, b, v); err != nil { // nothing was sent: a definite no
			return workflow.Permanent(fmt.Errorf("%w: %s of %s: %v", workflow.ErrDecode, what, d.effect.Path, err))
		}
	case name == journal.JSONCodec:
		if err := json.Unmarshal(b, v); err != nil {
			return workflow.Permanent(fmt.Errorf("%w: %s of %s: %v", workflow.ErrDecode, what, d.effect.Path, err))
		}
	default:
		return workflow.Permanent(&journal.MissingKeyError{Need: journal.NeedCodec(name)})
	}
	return nil
}
