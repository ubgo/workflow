package journal

import "time"

// ClockTx is an optional ability of a Tx: it tells the store's own time. When a pass of a
// run ended is compared with when refunds were made, which the store times too
// (Record.Kept), so the Store asks for it in the same write. Without it the Store reads
// StoreOptions.Now, and without that it takes the time the host sent.
type ClockTx interface {
	// Now is the time of this transaction by the store's clock. An error ends the write.
	Now() (time.Time, error)
}

// passEnd is when a pass that this write ends was over: by the store's clock where it has
// one, and else host, the time the write came with.
func passEnd(tx Tx, host time.Time) (time.Time, error) {
	if ct, ok := tableTx(tx).(ClockTx); ok {
		return ct.Now()
	}
	if w, ok := tx.(*watchTx); ok && w.now != nil {
		return w.now(), nil
	}
	return host, nil
}
