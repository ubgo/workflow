package backend

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Abilities is an optional interface: a backend that wraps another answers
// for the abilities of the one it wraps.
type Abilities interface {
	Has(c Capability) bool
}

// Capability names an optional ability of a backend.
type Capability string

// The abilities, each one optional interface.
const (
	CapLive         Capability = "live"          // Lister
	CapMove         Capability = "move"          // Mover
	CapView         Capability = "view"          // Viewer
	CapQuery        Capability = "query"         // Querier
	CapNodes        Capability = "nodes"         // NodeKeeper
	CapFlowVersions Capability = "flow-versions" // FlowVersioner
	CapMoveMatching Capability = "move-matching" // BulkMover
	CapLimits       Capability = "limits"        // Limiter: LimitBy, NewRun.Limits
	CapPause        Capability = "pause"         // Pauser
	CapPrune        Capability = "prune"         // Pruner
	CapSchedules    Capability = "schedules"     // Scheduler
	CapTx           Capability = "tx"            // TxBackend
	CapNotify       Capability = "notify"        // Notifier

	// Reserved for the designed start and claim fields: the backend keeps
	// NewRun.Queue, Priority and Labels, filters claims by queue and orders
	// them by priority. Declared through Abilities.
	CapQueue    Capability = "queue"
	CapPriority Capability = "priority"
	CapLabels   Capability = "labels"
)

// Has reports whether be has the ability c names: a backend with Abilities
// answers for itself (a wrapper for the one it wraps); any other is judged by
// a type assertion.
func Has(be Backend, c Capability) bool {
	if a, ok := be.(Abilities); ok {
		return a.Has(c)
	}
	return Implements(be, c)
}

// Implements reports whether be implements the interface c names. A reserved
// field capability is never implied: it must be declared through Abilities.
func Implements(be Backend, c Capability) bool {
	var ok bool
	switch c {
	case CapLive:
		_, ok = be.(Lister)
	case CapMove:
		_, ok = be.(Mover)
	case CapView:
		_, ok = be.(Viewer)
	case CapQuery:
		_, ok = be.(Querier)
	case CapNodes:
		_, ok = be.(NodeKeeper)
	case CapFlowVersions:
		_, ok = be.(FlowVersioner)
	case CapMoveMatching:
		_, ok = be.(BulkMover)
	case CapLimits:
		_, ok = be.(Limiter)
	case CapPause:
		_, ok = be.(Pauser)
	case CapPrune:
		_, ok = be.(Pruner)
	case CapSchedules:
		_, ok = be.(Scheduler)
	case CapTx:
		_, ok = be.(TxBackend)
	case CapNotify:
		_, ok = be.(Notifier)
	}
	return ok
}

// TxBackend is the optional ability CapTx names (SQL backends only).
type TxBackend interface {
	// GetTx is Get, read inside the app's transaction: the engine reads nothing
	// on another connection while it starts a run in tx, since a pool the
	// app's transactions have used up would never hand one out.
	GetTx(ctx context.Context, tx *sql.Tx, ref workflow.RunRef) (RunRow, error)
	StartTx(ctx context.Context, tx *sql.Tx, runs ...NewRun) ([]Created, error)
	// The changes both answer are not committed yet: the engine announces none.
	SettleTx(ctx context.Context, tx *sql.Tx, lease journal.Lease, s journal.Settlement) ([]journal.Change, error)
}

// Notifier is the optional ability CapNotify names: a backend that hears
// when another process may have made work due (Postgres LISTEN/NOTIFY, Redis
// pub/sub). Listen blocks until ctx ends and calls wake each time; an error
// before ctx ends is logged and Listen is called again after one poll.
// Polling stays the fallback, so a lost notification costs at most one poll.
type Notifier interface {
	Listen(ctx context.Context, wake func()) error
}

// Unsupported is the error of an operation that needs an ability the backend
// does not have. It matches workflow.ErrUnsupported and names the ability.
func Unsupported(c Capability) error {
	return fmt.Errorf("%w: the backend has no %q ability", workflow.ErrUnsupported, c)
}
