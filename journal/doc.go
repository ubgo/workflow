// Package journal is the seam between the flow contract (the root package)
// and the hosts that run it: the saved records of a run, the Journal a pass
// reads and writes, leases, one pass's request and result, and the rules a
// store keeps, with an in-memory store.
//
// Flow authors never import it. Engines, backends, the inline runner, the
// file store and the test tools do. It is apart from the root package so the
// root holds the author API only, and it imports nothing of this module.
//
// The rules of a store (what a reset moves, which signal a wait may take
// again, when a child's end counts) are written once, in Store, over a small
// Table that only loads and saves runs. A store that keeps its rows in SQL
// writes the same rules as statements and proves them with the journal
// conformance suite in workflowtest.
package journal
