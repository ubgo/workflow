// Package engine is the one engine every backend runs under (design part 6):
// workers claim due runs from a Backend, run one pass of the flow over the
// backend's journal, and settle. Every rule of a run's life is written here
// once: leases with renewal and the self-fence, wake-ups, timeouts, children,
// schedules, limits, the operator operations and the version tools. A
// backend only stores and claims (Backend, and its optional abilities).
//
// The engine is standard library only and imports nothing above the
// contract.
package engine
