package history

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Host is an engine whose runs' histories can be read through it. It is an
// update.Asker: package update stands on the contract alone, so it asks its
// host for a history and never knows a backend.
type Host struct {
	workflow.Host
	be backend.Backend
}

// Of makes a Host of an *engine.Engine: update.Ask(ctx, history.Of(eng), ref, sig, q).
func Of(eng interface {
	workflow.Host
	Backend() backend.Backend
}) Host {
	return Host{Host: eng, be: eng.Backend()}
}

// Export is Read.
func (h Host) Export(ctx context.Context, ref workflow.RunRef) (journal.View, error) {
	return Read(ctx, h.be, ref)
}

// ExportAll is All.
func (h Host) ExportAll(ctx context.Context, ref workflow.RunRef) ([]journal.View, error) {
	return All(ctx, h.be, ref)
}
