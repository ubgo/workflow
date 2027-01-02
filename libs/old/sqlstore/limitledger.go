package sqlstore

import (
	"iter"
	"maps"
	"slices"
)

// limitLedger is what one write did to limit keys, by their hashes, until its save
// settles it: the save lowers the counts and offers free slots (wakeBlocked).
type limitLedger struct {
	wake  map[string]wakeKind // the keys to offer, and what may have happened to each
	given map[string]int64    // slots given back that the key's count still has in it
}

func newLimitLedger() limitLedger {
	return limitLedger{wake: map[string]wakeKind{}, given: map[string]int64{}}
}

// freed notes that a key may have a slot for one more waiter than before, and for no
// fewer: the save offers it, and takes no offer back.
func (l *limitLedger) freed(hash string) {
	if l.wake[hash] != mayBeFewer {
		l.wake[hash] = moreFree
	}
}

// changed notes that a key's cap, slots or waiters are not as they were, in any
// way: the save offers what is free and takes back what is offered too many.
func (l *limitLedger) changed(hash string) { l.wake[hash] = mayBeFewer }

// unchanged forgets what was noted of a key: its other waiters are as they were.
func (l *limitLedger) unchanged(hash string) { delete(l.wake, hash) }

// gaveBack counts a slot that a run let go and the key's count still has in it.
func (l *limitLedger) gaveBack(hash string) { l.given[hash]++ }

// takeGiven answers how much to lower a key's count by, and forgets it.
func (l *limitLedger) takeGiven(hash string) int64 {
	n := l.given[hash]
	delete(l.given, hash)
	return n
}

// toOffer goes over the noted keys in the order of their hashes, the order in which
// every write locks them.
func (l *limitLedger) toOffer() iter.Seq2[string, wakeKind] {
	return func(yield func(string, wakeKind) bool) {
		for _, h := range slices.Sorted(maps.Keys(l.wake)) {
			if !yield(h, l.wake[h]) {
				return
			}
		}
	}
}
