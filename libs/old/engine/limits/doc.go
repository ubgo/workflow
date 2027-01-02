// Package limits says who holds a full limit: WaitOf names the key a queued
// run waits for, the runs that hold it, and whether the wait can ever end by
// itself. It only reads. Engine.SetLimit changes a limit, and the engine lets
// runs in under it.
package limits
