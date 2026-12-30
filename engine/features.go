package engine

import (
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Features is what the engine's backend offers the author of a flow
// (backend.Features).
func (e *Engine) Features() journal.Features { return backend.Features(e.be) }
