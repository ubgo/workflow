package backend

import (
	"fmt"

	"github.com/ubgo/workflow"
)

// Abilities is an optional interface for a backend that says itself which
// abilities it has. Without it the methods of a backend decide. Implement it to
// say no to an ability whose methods are there but cannot work now, such as
// notifications in a store opened without a listener, and to say yes to
// CapQueue, CapPriority and CapLabels, which have no methods. Saying yes to an
// ability whose methods are missing has no effect. So a backend that wraps
// another one must have the methods of the inner one too; the simplest way is to
// embed its type.
type Abilities interface {
	// Has says whether the backend has the ability c.
	Has(c Capability) bool
}

// Capability names an optional ability of a backend. Engine.Has and Has say
// whether a backend has it.
type Capability string

// The abilities, each with the interface that has its methods.
const (
	CapLive         Capability = "live"          // Lister
	CapMove         Capability = "move"          // Mover
	CapView         Capability = "view"          // Viewer
	CapQuery        Capability = "query"         // Querier
	CapNodes        Capability = "nodes"         // NodeKeeper
	CapFlowVersions Capability = "flow-versions" // FlowVersioner
	CapMoveMatching Capability = "move-matching" // BulkMover
	CapNeeds        Capability = "needs"         // NeedLister
	CapLimits       Capability = "limits"        // Limiter: LimitBy, NewRun.Limits
	CapPause        Capability = "pause"         // Pauser
	CapPrune        Capability = "prune"         // Pruner
	CapSchedules    Capability = "schedules"     // Scheduler
	CapTx           Capability = "tx"            // TxBackend
	CapNotify       Capability = "notify"        // Notifier

	// These have no methods, so a backend declares them through Abilities: it
	// keeps NewRun.Queue, Priority and Labels, filters claims by queue and
	// orders them by priority.
	CapQueue    Capability = "queue"
	CapPriority Capability = "priority"
	CapLabels   Capability = "labels"
)

// Has reports whether a backend has an ability: it has the methods (Implements)
// and does not say no in Abilities. For an ability without methods it must say
// yes in Abilities.
func Has(be Backend, c Capability) bool {
	a, says := be.(Abilities)
	if says && !a.Has(c) {
		return false
	}
	has, methods := implements(be, c)
	return has || !methods && says
}

// As returns the backend as the interface T of the ability c.
//
//	lim, err := backend.As[backend.Limiter](be, backend.CapLimits)
//
// It returns ErrUnsupported when the backend does not have the ability (Has).
// Use it in place of a type assertion, which would not see a backend that has
// the methods and says no.
func As[T any](be Backend, c Capability) (T, error) {
	a, ok := be.(T)
	if !ok || !Has(be, c) {
		var none T
		return none, Unsupported(c)
	}
	return a, nil
}

// Implements reports whether a backend has the methods of an ability, whatever
// it says in Abilities. Has is what a program should ask. It is false for an
// ability without methods, such as CapQueue.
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
	case CapNeeds:
		_, has = be.(NeedLister)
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

// Unsupported makes the error for an operation that needs an ability the backend
// does not have. It matches workflow.ErrUnsupported, and its text names the
// ability.
func Unsupported(c Capability) error {
	return fmt.Errorf("%w: the backend has no %q ability", workflow.ErrUnsupported, c)
}
