package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Deliver sends a signal to a run. Most programs call Send of the signal
// instead. The run keeps the signal until a wait takes it, so it may come before
// the wait. A second delivery with the same id to the same run changes nothing
// and is no error.
//
// It returns ErrNotFound when there is no such run, ErrRunEnded when it has
// ended, ErrUnknownSignal when the body registered here for the run does not
// accept the signal, and ErrMisuse for a name of the library's own or a ref by a
// key that is not kept.
func (e *Engine) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	row, err := e.target(ctx, to, "send")
	if err != nil {
		return err
	}
	def, _ := e.bodies.serving(row.Flow, row.Pin) // never the newest: a kept run takes the names its own body knows
	rec, err := e.signalRecord(ctx, def, journal.CodecInfo{Run: row.ID, RunKey: row.Key, Flow: row.Flow, Labels: row.Labels}, d)
	if err != nil {
		return err
	}
	cs, err := e.be.Deliver(ctx, row.ID, rec)
	if err != nil {
		return err
	}
	e.wrote(cs)
	return nil
}

// signalRecord is a delivery as the journal keeps it: checked against def, the
// body the run is for (nil: none is registered here), then sealed. It has no time: the
// signal arrives when the backend keeps it, so the backend stamps it in that
// write, and one that waited for a lock is not early.
//
// Names and delivery ids in the library's own form are refused whether or not a
// body is known: with one, a sender could end a wait for a child, or have the
// real end dropped as a redelivery.
func (e *Engine) signalRecord(ctx context.Context, def workflow.Definition, info journal.CodecInfo, d workflow.Delivery) (journal.Record, error) {
	if strings.HasPrefix(d.Signal, "~") {
		return journal.Record{}, fmt.Errorf("%w: signal %s is the library's own: only it sends it", workflow.ErrMisuse, d.Signal)
	}
	if a, ok := journal.ParseAddress(d.ID); ok && strings.LastIndexByte(a.Key, '~') > 0 { // an address, "~", and what sent it
		return journal.Record{}, fmt.Errorf("%w: delivery id %s has the form of the library's own", workflow.ErrMisuse, d.ID)
	}
	if def != nil {
		if err := def.CheckSignal(d.Signal, d.Payload); err != nil {
			return journal.Record{}, err
		}
	}
	info.Payload = journal.PayloadSignal
	out, err := hostkit.Seal(ctx, e.opt.codec, info, d.Payload)
	if err != nil {
		return journal.Record{}, err
	}
	return journal.Record{ID: d.Signal, Output: out, Codec: e.opt.codec.Name(), Writer: d.Writer, DeliveryID: d.ID}, nil
}
