package backend

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Abilities is an optional interface: a backend that says itself which
// abilities it has. It can take away one whose methods it has, such as a store
// opened without a listener, and only here can it claim CapQueue, CapPriority
// and CapLabels, which have no methods. It cannot add an ability whose methods
// it lacks (Has): a wrapper that forwards this method to the backend inside
// must have that backend's methods too, best by embedding its own type.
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

// Has reports whether be has the ability c names. An ability with methods is
// there when be has the methods (Implements) and does not say otherwise in
// Abilities; one without methods only when Abilities claims it.
func Has(be Backend, c Capability) bool {
	a, says := be.(Abilities)
	if says && !a.Has(c) {
		return false
	}
	has, methods := implements(be, c)
	return has || !methods && says
}

// As is be as the interface T of the ability c, such as As[Limiter](be,
// CapLimits). It is ErrUnsupported when be does not have the ability (Has), also
// when it has the methods and says no.
func As[T any](be Backend, c Capability) (T, error) {
	a, ok := be.(T)
	if !ok || !Has(be, c) {
		var none T
		return none, Unsupported(c)
	}
	return a, nil
}

// Implements reports whether be has the methods of the interface c names. It
// is false for an ability without methods, such as CapQueue.
func Implements(be Backend, c Capability) bool {
	has, _ := implements(be, c)
	return has
}

// implements is Implements, and whether c names an interface at all.
func implements(be Backend, c Capability) (has, methods bool) {
	switch c {
	case CapLive:
		_, has = be.(Lister)
	case CapMove:
		_, has = be.(Mover)
	case CapView:
		_, has = be.(Viewer)
	case CapQuery:
		_, has = be.(Querier)
	case CapNodes:
		_, has = be.(NodeKeeper)
	case CapFlowVersions:
		_, has = be.(FlowVersioner)
	case CapMoveMatching:
		_, has = be.(BulkMover)
	case CapLimits:
		_, has = be.(Limiter)
	case CapPause:
		_, has = be.(Pauser)
	case CapPrune:
		_, has = be.(Pruner)
	case CapSchedules:
		_, has = be.(Scheduler)
	case CapTx:
		_, has = be.(TxBackend)
	case CapNotify:
		_, has = be.(Notifier)
	default:
		return false, false
	}
	return has, true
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
