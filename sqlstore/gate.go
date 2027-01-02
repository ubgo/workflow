package sqlstore

import (
	"context"
	"math"
	"slices"
	"sync"
	"time"
)

// lane is how a transaction waits at the gate.
type lane int

const (
	// laneWork is every transaction but the two below.
	laneWork lane = iota
	// laneClaim is a claim: it may use the reserve but its last connection,
	// since a claim that waits long starts its passes with leases that are half
	// gone. It has no precedence over work where there is no reserve.
	laneClaim
	// laneRenew is a lease renewal: it may use the reserve, and it goes
	// before everything else that waits. A late renewal stops its pass, any
	// other late transaction only takes longer.
	laneRenew
)

// gate lets a store's transactions at the database a bounded number at a
// time, so that however many passes end at once, a lease renewal is never
// behind them.
//
// On Postgres the bound is the pool's: work holds at most three quarters of
// its connections, and the rest is a reserve only claims and renewals take, its last
// connection renewals alone: a claim may wait long for a row in other hands.
// Without it, thousands of passes that end together hold and wait for every
// connection, and the renewals of the passes still running wait in the same
// crowd until their leases run out.
//
// On SQLite the bound is one, for writes only: SQLite has one write lock per
// file and no queue for it. A connection that finds it taken sleeps, longer
// each time (up to 100 ms), and tries again, so the longer a write has waited
// the less likely it is to be next, and a renewal could miss its fence time
// after time.
//
// There the gate also rests now and then, so that a write from outside the store gets
// its turn (rest).
//
// A transaction waits here with no connection, until its ctx ends; within a
// lane the oldest goes first. A transaction of the app's own (StartTx,
// SettleTx) and other processes are not seen here.
type gate struct {
	// bounds is how many work transactions may be in at once, and how many in
	// all; read at each entry, since the app may change its pool's size.
	bounds func() (work, all int)
	rest   *rest // nil: it never rests

	mu    sync.Mutex
	in    int // transactions let in and not yet out
	seq   int64
	lines [laneRenew + 1][]*ticket // the waiting transactions of each lane, oldest first
	began time.Time                // with a rest: when the transaction that is in was let in
	again bool                     // the end of a rest is waited for already
}

// ticket is one waiting transaction: its turn closes when it is let in, and
// n is its place among all that came. An urgent one does not wait for the end of a rest.
type ticket struct {
	turn   chan struct{}
	n      int64
	urgent bool
}

// oneWrite is the bounds of SQLite's one write lock.
func oneWrite() (work, all int) { return 1, 1 }

// poolBounds is the bounds of a pool of open connections (0: no limit), taken
// of them held by listeners, a quarter of the rest kept for claims and
// renewals: two at least, one of them for renewals alone, in a pool of three or
// more. A pool of two keeps one, for renewals; a pool of one has no reserve.
func poolBounds(open, taken int) (work, all int) {
	if open <= 0 {
		return math.MaxInt, math.MaxInt
	}
	open = max(open-taken, 1)
	return max(open-max(open/4, 2), 1), open
}

// enter waits until a transaction of lane l may begin; it is in until leave.
// An error is ctx's, and the transaction is not in then.
func (g *gate) enter(ctx context.Context, l lane) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t := &ticket{turn: make(chan struct{}), urgent: l == laneRenew || endsSoon(ctx)}
	g.mu.Lock()
	g.seq++
	t.n = g.seq
	g.lines[l] = append(g.lines[l], t)
	g.admit()
	g.mu.Unlock()
	select {
	case <-t.turn:
		return nil
	case <-ctx.Done():
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if i := slices.Index(g.lines[l], t); i >= 0 {
		g.lines[l] = slices.Delete(g.lines[l], i, i+1)
	} else { // let in as ctx ended: the place goes to the next
		g.in--
	}
	g.admit()
	return ctx.Err()
}

// leave ends a transaction's stay and lets the next in.
func (g *gate) leave() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.in--
	if g.rest != nil {
		g.rest.busy += time.Since(g.began)
	}
	g.admit()
}

// endsSoon reports whether ctx has too little time left to wait for the end of a rest.
func endsSoon(ctx context.Context) bool {
	end, ok := ctx.Deadline()
	return ok && time.Until(end) < urgentWithin
}

// admit lets in every waiting transaction there is room for; mu is held.
func (g *gate) admit() {
	if g.rest != nil && g.in == 0 && g.isResting() {
		return
	}
	work, all := g.bounds()
	claims := max(all-1, 1)
	for g.in < all {
		l := laneRenew
		if len(g.lines[l]) == 0 {
			if g.in >= claims {
				return
			}
			l = g.next(g.in < work)
		}
		if len(g.lines[l]) == 0 {
			return
		}
		t := g.lines[l][0]
		g.lines[l] = slices.Delete(g.lines[l], 0, 1)
		g.letIn(t)
	}
}

// letIn lets t in, which is in no lane any more; mu is held.
func (g *gate) letIn(t *ticket) {
	g.in++
	if g.rest != nil {
		g.began = time.Now()
	}
	close(t.turn)
}

// isResting reports whether the gate rests now. It lets in the oldest urgent transaction
// then, and has admit called at the end of the rest; mu is held, and no transaction is in.
func (g *gate) isResting() bool {
	left := g.rest.left(time.Now())
	if left == 0 {
		return false
	}
	for l := laneRenew; l >= laneWork; l-- {
		if i := slices.IndexFunc(g.lines[l], func(t *ticket) bool { return t.urgent }); i >= 0 {
			t := g.lines[l][i]
			g.lines[l] = slices.Delete(g.lines[l], i, i+1)
			g.letIn(t)
			return true
		}
	}
	if !g.again {
		g.again = true
		time.AfterFunc(left, func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.again = false
			g.admit()
		})
	}
	return true
}

// next is the lane to let in after the renewals: the older of the oldest
// claim and the oldest work when work has room, else the claims.
func (g *gate) next(room bool) lane {
	work, claims := g.lines[laneWork], g.lines[laneClaim]
	if room && len(work) > 0 && (len(claims) == 0 || work[0].n < claims[0].n) {
		return laneWork
	}
	return laneClaim
}
