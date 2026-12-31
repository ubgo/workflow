// Package recordertest proves a recorder.Store.
//
// You need it when you keep the history of runs somewhere that recorder has no
// store for. StoreSuite writes and reads through your store as the Recorder
// and the Reconciler do, with writes that come late, twice, out of order and
// from clocks that disagree, and fails for each rule of recorder.Store that
// the store does not keep:
//
//	func TestMyStore(t *testing.T) {
//		recordertest.StoreSuite(t, func(t *testing.T) recorder.Store {
//			return newMyStore(t) // empty, for this case alone
//		})
//	}
//
// A store that merges its writes with recorder.MergeRun and recorder.MergeCall,
// while it holds the row, has most of the rules from them. What is left to it
// is that two writers do not overwrite each other, the queries with their
// pages, and Prune.
//
// The suite does not test what is special to your storage: how it fails, how
// long it waits, or how it changes its tables.
package recordertest
