package history

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Host is an engine together with the histories of its runs. Package update
// needs one (update.Asker): it reads the reply to a question from the history.
// Make it with Of. It can be used in place of the engine.
type Host struct {
	workflow.Host
	be backend.Backend
}

// Of makes a Host of an engine.
//
//	reply, err := update.Ask(ctx, history.Of(eng), ref, sig, question)
func Of(eng interface {
	workflow.Host
	Backend() backend.Backend
}) Host {
	return Host{Host: eng, be: eng.Backend()}
}

// Export returns the whole history of a run, as Read does, with the same errors.
func (h Host) Export(ctx context.Context, ref workflow.RunRef) (journal.View, error) {
	return Read(ctx, h.be, ref)
}

// ExportAll returns every generation of a run that is still kept, as All does,
// with the same errors.
func (h Host) ExportAll(ctx context.Context, ref workflow.RunRef) ([]journal.View, error) {
	return All(ctx, h.be, ref)
}

// OpenPayload returns the plain JSON of a payload of a history, as
// engine.Engine.OpenPayload does. An engine without that method gives
// ErrUnsupported.
func (h Host) OpenPayload(ctx context.Context, codec string, info journal.CodecInfo, b []byte) ([]byte, error) {
	o, ok := h.Host.(interface {
		OpenPayload(ctx context.Context, codec string, info journal.CodecInfo, b []byte) ([]byte, error)
	})
	if !ok {
		return nil, fmt.Errorf("%w: this host does not open payloads", workflow.ErrUnsupported)
	}
	return o.OpenPayload(ctx, codec, info, b)
}
