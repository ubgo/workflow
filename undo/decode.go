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

// notNow is the error of a plan whose codec cannot open a payload of the effect at this
// moment, or was cut off by the end of ctx; nil when waiting does not help. Nobody has to
// give anything back by hand for it, so it is no ErrNotCovered.
func (e effect) notNow(ctx context.Context, err error) error {
	const text = "undo: nothing was given back now"
	switch {
	case ctx.Err() != nil:
		return hostkit.Untold(fmt.Errorf("%s: ctx ended while the codec opened a payload of %s: %w", text, e.Path, errors.Join(context.Cause(ctx), err)))
	case journal.Temporary(err):
		return hostkit.Untold(fmt.Errorf("%s: the codec cannot open a payload of %s at this moment: ask again later, and give back nothing by hand for it: %w",
			text, e.Path, err))
	}
	return nil
}

// unopened is why an effect whose payloads cannot be opened is not covered, and the way out.
// A key that is not here may be on another host, where undo does all of it.
func (e effect) unopened(err error) (why, out string) {
	why = e.Action + ": its payloads cannot be opened (" + err.Error() + ")"
	if missing := (*journal.MissingKeyError)(nil); errors.As(err, &missing) {
		return why, "call undo where that key is held, which gives this one back. Only when the key is gone for good: " + byHand
	}
	return why, byHand
}
