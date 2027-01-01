// Package ratelimit limits calls to an outside API with a leaky bucket per
// key, counted by cost the way the upstream counts them.
//
// # In the flow or in the action
//
// Hold is flow code before the limited call. It reserves the next slot of the
// bucket in a saved call and holds the run until that slot is due: a burst of
// runs queues in slot order, each waits once, and no worker is held meanwhile.
// It pays for one request. The limited call's own retries, and a reset from
// that call or from anything after the Hold, ask the bucket nothing again: a
// mass reset after an outage would reach the upstream unthrottled.
//
// A call that is retried or may be reset asks inside its action, where every
// try passes, with one of three methods of Limit. They differ in what happens
// when the bucket is full: TakeOrSnooze puts the call off without spending a
// try, Take fails the try with ErrThrottled, and TryTake only says how long it
// would take. The action is also the place for a cost that only it knows, such
// as the price of a query.
//
// # What goes wrong
//
// Take returns [ErrThrottled] for a full bucket. A cost that the bucket can never
// hold (below 0, above Capacity, not a number) is workflow.ErrMisuse and is not
// tried again; [New] refuses a bad [BucketSpec] with the same error. An error of
// the store comes back as it is. Hold tries its draw three times ([WithDrawRetry]).
//
// # What the bucket may get wrong
//
// It counts too much, never too little: no slot is given twice. But a slot of Hold is a
// time, and it passes while no worker runs. After an hour's stop all runs whose slots
// fell into it send at once. A call for which that is too much asks inside its action.
//
// A worker that dies after the draw and
// before its result is saved draws again when the run is taken back, a run
// cancelled while it waits keeps its slot, and a reset to before the Hold draws
// again. Give the Limit the clock of the engine (WithClock): with another one a
// run may wake early and be put off again, and a call may be put off only 100
// times.
//
// # Where the levels are
//
// The levels live in a BucketStore: MemoryBuckets in this process, or a shared
// store so that several workers draw from one bucket. sqlstore.Buckets is one,
// on the app's database, behind a small adapter the app writes: its methods
// take plain numbers, since sqlstore does not import this package. Copy it:
//
//	type shared struct{ b *sqlstore.Buckets } // ratelimit.New(shared{store.Buckets()}, spec)
//
//	func (s shared) Take(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
//		return s.b.Take(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
//	}
//
//	func (s shared) Reserve(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
//		return s.b.Reserve(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
//	}
//
//	func (s shared) Observe(ctx context.Context, key string, spec ratelimit.BucketSpec, level float64, _ time.Time) error {
//		return s.b.Observe(ctx, key, spec.Capacity, spec.LeakPerSecond, level)
//	}
//
// The table has a clock of its own, so the time is not handed on. A Buckets
// saves the key of a bucket as readable text. The key stays until a prune after the
// bucket has drained, up to an hour later, and for ever with no Retention: use an id,
// never an email address.
package ratelimit
