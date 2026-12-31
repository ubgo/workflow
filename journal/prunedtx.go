package journal

import "fmt"

// PrunedTx is an optional ability of a Tx whose table deletes old runs: it tells what
// became of a run that is gone. A child has the same id each time its call starts it, so
// without this a Begin would take a pruned child for one that was never made. It would
// start as a new run, under new keys, and do a second time what the pruned one had done. A
// Tx that never deletes a run needs none. An engine's backend states the same in
// BeginRequest.Pruned, since it finds a child by its key.
type PrunedTx interface {
	// Pruned returns what is kept of a run that was deleted, and nil when the run is there,
	// or was never made. It has to be known of every child for as long as the run
	// whose call started it exists.
	Pruned(id RunID) (*PrunedChild, error)
}

// findPruned completes a request whose run is not there. A child that was pruned
// cannot start again, which is the answer to its parent's call; any other run that was
// pruned is an error here.
func findPruned(tx Tx, req *BeginRequest) error {
	pt, ok := tableTx(tx).(PrunedTx)
	if !ok || req.Pruned != nil {
		return nil
	}
	gone, err := pt.Pruned(req.Run)
	if err != nil || gone == nil {
		return err
	}
	if req.Parent == nil {
		return fmt.Errorf("%w: run %s was pruned after it ended %s, so it cannot start again", ErrNotFound, gone.Run, gone.Status)
	}
	req.Pruned = gone
	return nil
}
