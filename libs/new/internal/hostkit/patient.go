package hostkit

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow/journal"
)

// Patience is how long a call of the store or the codec of RunInline may still take once
// the caller's ctx has ended.
const Patience = 10 * time.Second

var errSilent = fmt.Errorf("no answer within %v after the caller stopped: %w", Patience, context.DeadlineExceeded)

// patient is ctx for one call, which ends when Patience is over after caller has ended and
// the call has begun. ctx itself may be one that no cancel reaches.
func patient(ctx, caller context.Context) (context.Context, context.CancelFunc) {
	if caller.Done() == nil {
		return ctx, func() {}
	}
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(caller, func() {
		t := time.NewTimer(Patience)
		defer t.Stop()
		select {
		case <-t.C:
			cancel(errSilent)
		case <-ctx.Done():
		}
	})
	return ctx, func() { stop(); cancel(nil) }
}

// ask is one call that is given up in this way.
func ask[T any](ctx, caller context.Context, fn func(context.Context) (T, error)) (T, error) {
	ctx, cancel := patient(ctx, caller)
	defer cancel()
	out, err := fn(ctx)
	if err != nil && context.Cause(ctx) == errSilent {
		err = fmt.Errorf("%w: %w", errSilent, err)
	}
	return out, err
}

// PatientStore is s for a RunInline that was called with caller: a store that does not
// answer holds it no longer than Patience after caller has ended, if it obeys its ctx.
func PatientStore(caller context.Context, s journal.InlineStore) journal.InlineStore {
	p := patientStore{s, caller}
	if j, ok := s.(journal.LeaseJudge); ok {
		return struct {
			patientStore
			journal.LeaseJudge
		}{p, j}
	}
	return p
}

type patientStore struct {
	s      journal.InlineStore
	caller context.Context
}

func (p patientStore) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	return ask(ctx, p.caller, func(ctx context.Context) (journal.Snapshot, error) { return p.s.Snapshot(ctx, run) })
}

func (p patientStore) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	_, err := ask(ctx, p.caller, func(ctx context.Context) (struct{}, error) { return struct{}{}, p.s.Put(ctx, run, l, recs...) })
	return err
}

func (p patientStore) Reset(ctx context.Context, run journal.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	return ask(ctx, p.caller, func(ctx context.Context) ([]journal.Change, error) { return p.s.Reset(ctx, run, l, req) })
}

func (p patientStore) Deliver(ctx context.Context, run journal.RunID, sig journal.Record) ([]journal.Change, error) {
	return ask(ctx, p.caller, func(ctx context.Context) ([]journal.Change, error) { return p.s.Deliver(ctx, run, sig) })
}

func (p patientStore) Input(ctx context.Context, run journal.RunID, key string) ([]byte, error) {
	return ask(ctx, p.caller, func(ctx context.Context) ([]byte, error) { return p.s.Input(ctx, run, key) })
}

func (p patientStore) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	return ask(ctx, p.caller, func(ctx context.Context) (journal.Begun, error) { return p.s.Begin(ctx, req) })
}

func (p patientStore) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	return ask(ctx, p.caller, func(ctx context.Context) ([]journal.Change, error) { return p.s.Settle(ctx, l, set) })
}

func (p patientStore) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	return ask(ctx, p.caller, func(ctx context.Context) (journal.View, error) { return p.s.View(ctx, run) })
}

// PatientCodec is c with the same limit: a codec may ask a key service. The JSON of every
// host asks nobody and stays as it is.
func PatientCodec(caller context.Context, c journal.Codec) journal.Codec {
	if c == JSON {
		return c
	}
	p := patientCodec{c, caller}
	if h, ok := c.(journal.KeyHasher); ok {
		return patientHasher{p, h}
	}
	return p
}

type patientCodec struct {
	c      journal.Codec
	caller context.Context
}

func (p patientCodec) Name() string { return p.c.Name() }

func (p patientCodec) Marshal(ctx context.Context, info journal.CodecInfo, v any) ([]byte, error) {
	return ask(ctx, p.caller, func(ctx context.Context) ([]byte, error) { return p.c.Marshal(ctx, info, v) })
}

func (p patientCodec) Unmarshal(ctx context.Context, info journal.CodecInfo, b []byte, v any) error {
	_, err := ask(ctx, p.caller, func(ctx context.Context) (struct{}, error) { return struct{}{}, p.c.Unmarshal(ctx, info, b, v) })
	return err
}

type patientHasher struct {
	patientCodec
	h journal.KeyHasher
}

func (p patientHasher) KeyHashID() string { return p.h.KeyHashID() }

func (p patientHasher) KeyHash(ctx context.Context, keyID string, b []byte) ([]byte, error) {
	return ask(ctx, p.caller, func(ctx context.Context) ([]byte, error) { return p.h.KeyHash(ctx, keyID, b) })
}
