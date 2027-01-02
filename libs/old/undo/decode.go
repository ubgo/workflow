package undo

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// opened is the effect with its two payloads as plain JSON, which the undo of its action can
// read. The codec is asked here alone, so none can fail once Run has begun to give back. It is
// told of the run that made the effect, never of the undo run.
func (e effect) opened(ctx context.Context, c journal.Codec, action Action) (effect, error) {
	input, err := e.open(ctx, c, e.Codec, journal.PayloadInput, e.Input)
	if err != nil {
		return e, err
	}
	output, err := e.open(ctx, c, e.OutCodec, journal.PayloadOutput, e.Output)
	if err != nil {
		return e, err
	}
	e.Input, e.Output = input, output
	return e, action.check(e)
}

func (e effect) open(ctx context.Context, c journal.Codec, name string, what journal.Payload, b []byte) ([]byte, error) {
	name = cmp.Or(name, journal.JSONCodec)
	if c == nil || c.Name() != name {
		if name == journal.JSONCodec {
			return b, nil
		}
		return nil, &journal.MissingKeyError{Need: journal.NeedCodec(name)}
	}
	info := journal.CodecInfo{Run: e.Run, RunKey: e.RunKey, Flow: e.Flow, Key: e.Key, Payload: what, Labels: e.Labels}
	var plain json.RawMessage
	if err := c.Unmarshal(ctx, info, b, &plain); err != nil {
		return nil, fmt.Errorf("the %s: %w", what, err)
	}
	return plain, nil
}

// decode reads the plain JSON of a payload into v.
func (e effect) decode(what journal.Payload, plain []byte, v any) error {
	if err := hostkit.Decode(plain, v); err != nil { // nothing was sent: a definite no
		return workflow.Permanent(fmt.Errorf("%w: %s of %s: %v", workflow.ErrDecode, what, e.Path, err))
	}
	return nil
}

// isLocked reports whether the codec could not open a payload now, or not on this host, as
// journal.Codec tells it from an error that is final: a later call, or one on another host, may.
func isLocked(err error) bool {
	return journal.Temporary(err) || errors.As(err, new(*journal.MissingKeyError))
}
