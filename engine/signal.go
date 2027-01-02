package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Deliver sends a signal to a run. Most programs call [workflow.Send]
// instead. The run keeps the signal until a wait takes it, so it may come before
// the wait. A second delivery with the same id to the same run changes nothing
// and is no error.
//
// It returns ErrNotFound when there is no such run, ErrRunEnded when it has ended, ErrUnknownSignal
// when the body registered here for the run does not accept the signal, journal.ErrNotWaiting for
// an answer to one wait (journal.AnswerID) at which the run does not wait any more, and ErrMisuse
// for a name of the library's own or a ref by a key that is not kept.
//
// The payload may be JSON that a person typed: the order of the fields and spaces do not
// matter. One that the type of the signal cannot read is refused with ErrDecode, and nothing is
// kept: text where a number belongs, or no value for a field that is `workflow:"required"`. A
// field that the type does not have is dropped without a word, so a name with a typing error
// leaves a zero in its place: mark what may not be zero, such as an amount. Without the body
// (one not registered here) nobody checks: the payload is kept, and the run stops as
// changed when its wait reads it. workflow.Definition has CheckSignal to ask without sending.
func (e *Engine) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	if err := hostkit.HostCall(ctx, "Deliver"); err != nil {
		return err
	}
	row, err := e.target(ctx, to, "send")
	if err != nil {
		return err
	}
	return e.deliver(ctx, row, d)
}

// deliver seals d for the run of row and gives it to that run.
func (e *Engine) deliver(ctx context.Context, row backend.RunRow, d workflow.Delivery) error {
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
// real end dropped as a redelivery. The rest follows the rules of a send, since an
// interceptor, an admin page and a caller of Deliver set both without its options.
func (e *Engine) signalRecord(ctx context.Context, def workflow.Definition, info journal.CodecInfo, d workflow.Delivery) (journal.Record, error) {
	if strings.HasPrefix(d.Signal, "~") {
		return journal.Record{}, fmt.Errorf("%w: signal %s is the library's own: only it sends it", workflow.ErrMisuse, d.Signal)
	}
	if a, ok := journal.ParseAddress(d.ID); ok && strings.LastIndexByte(a.Key, '~') > 0 { // an address, "~", and what sent it
		return journal.Record{}, fmt.Errorf("%w: delivery id %s has the form of the library's own", workflow.ErrMisuse, d.ID)
	}
	if err := cmp.Or(hostkit.CheckSignalName(d.Signal), checkDeliveryID(d.ID), hostkit.CheckCodec(e.opt.codec)); err != nil {
		return journal.Record{}, err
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

// checkDeliveryID refuses a delivery id as the option DeliveryID does. The id of a send
// inside a call is made by the library, with a "#" that the option refuses, and so is
// that of an answer to one wait (journal.AnswerID), which the journal judges. So only
// what a backend could not keep is refused in one like them.
func checkDeliveryID(id string) error {
	switch {
	case id == "":
		return nil
	case strings.Contains(id, "#"):
		return hostkit.CheckText("the delivery id", id)
	}
	return hostkit.CheckDeliveryID(id)
}

// CheckSends asks at the start of a program whether the running workers accept
// the signals it sends. It is for a program that knows a flow only by a Ref,
// such as a web server: a signal that no version accepts would be kept with the
// run and never be read. Give it the Refs, each with the signals it sends in
// Accepts.
//
// It returns ErrUnknownSignal, once for each signal that no version accepts. One
// version that accepts it is enough; the others are named in the log, since
// their runs would lose the signal. A flow that no worker serves right now
// cannot be checked, nor a worker of an older release that does not say what it
// accepts: both are logged and are no error. So deploy the workers first. It
// compares names and not payload types. It returns ErrUnsupported when the
// backend keeps no versions (backend.CapFlowVersions).
func (e *Engine) CheckSends(ctx context.Context, refs ...workflow.Definition) error {
	if err := e.need(backend.CapFlowVersions); err != nil {
		return err
	}
	var refused []error
	for _, d := range refs {
		if err := d.Err(); err != nil {
			return err
		}
		sends := accepted(d)
		if len(sends) == 0 {
			continue
		}
		bodies, err := e.bodiesOf(ctx, d.Name())
		if err != nil {
			return err
		}
		if len(bodies) == 0 {
			e.logf(slog.LevelWarn, "signals not checked: no live worker serves the flow", "flow", d.Name(), "signals", sends)
			continue
		}
		served := versionsWhere(bodies, func(backend.ServedVersion) bool { return true })
		silent := versionsWhere(bodies, func(b backend.ServedVersion) bool { return b.Accepts == nil })
		for _, s := range sends {
			taken := slices.ContainsFunc(bodies, func(b backend.ServedVersion) bool { return slices.Contains(b.Accepts, s) })
			without := versionsWhere(bodies, func(b backend.ServedVersion) bool { return b.Accepts != nil && !slices.Contains(b.Accepts, s) })
			switch {
			case taken && without != nil:
				e.logf(slog.LevelWarn, "signal not accepted by every live version: a run of these keeps it and never takes it", "flow", d.Name(), "signal", s, "versions", without)
			case taken:
			case silent != nil:
				e.logf(slog.LevelWarn, "signal not checked: a live worker does not say what it accepts", "flow", d.Name(), "signal", s, "versions", silent)
			default:
				refused = append(refused, fmt.Errorf("%w: flow %s, signal %s: the versions live workers serve are %v", workflow.ErrUnknownSignal, d.Name(), s, served))
			}
		}
	}
	return errors.Join(refused...)
}

// versionsWhere are the versions of the bodies that match, sorted, each once.
func versionsWhere(bodies []backend.ServedVersion, match func(backend.ServedVersion) bool) (vs []int) {
	for _, b := range bodies {
		if match(b) {
			vs = append(vs, b.Version)
		}
	}
	slices.Sort(vs)
	return slices.Compact(vs)
}

// bodiesOf are the bodies of a flow that the live workers serve, and those
// registered here.
func (e *Engine) bodiesOf(ctx context.Context, flow string) ([]backend.ServedVersion, error) {
	fv, err := call(ctx, e, "FlowVersion", func(ctx context.Context) (backend.FlowVersions, error) { return versions.Read(ctx, e.be, flow) })
	if err != nil {
		return nil, err
	}
	var out []backend.ServedVersion
	for _, n := range fv.Nodes {
		out = append(out, n.Bodies[flow]...)
	}
	for v, d := range e.bodies.versions(flow) {
		out = append(out, backend.ServedVersion{Version: v, Accepts: accepted(d)})
	}
	return out, nil
}
