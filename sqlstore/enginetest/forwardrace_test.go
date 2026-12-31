package enginetest_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestForwardRace: an order (o) called two packers. The first (p) called two
// parcels that failed (k, l) and one that is held open (h), so that a failed one
// can be reset alone. The second (q) was reset and asks for its parcel (m) again,
// whose old attempt still runs. While the order gives its payment back, the packer
// its paper and m its van, workers of other processes reset and resume the parcels
// and the packer, start m again, cancel, and claim, renew and end what is due.
//
// A reset or a resume asked for after a refund above it was saved is refused, and
// so is a start of m after m gave its van back. A pass that still runs may make a
// parcel that was never there (n), also after a refund: that goes over nothing.
// Nobody sees a raw error of the database. WFTEST_RACE_ROUNDS sets the rounds.
func TestForwardRace(t *testing.T) {
	rounds := 40
	if n, err := strconv.Atoi(os.Getenv("WFTEST_RACE_ROUNDS")); err == nil {
		rounds = max(n, 16) // one of each kind
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		var bs []*sqlstore.Backend
		for range 7 {
			bs = append(bs, e.Open(t, loc).Backend())
		}
		if e.Name == "postgres" { // one lock order
			before := enginetest.Deadlocks()
			defer func() {
				if n := enginetest.Deadlocks() - before; n > 0 {
					t.Errorf("%d deadlocks: the writes do not take one lock order", n)
				}
			}()
		}
		count := &raceCount{n: map[string]int{}}
		for round := range rounds {
			r := &forwardRace{t: t, ctx: ctx, bs: bs, round: round, count: count, lease: map[workflow.RunID]journal.Lease{}, due: make(chan struct{}, 1)}
			r.prepare()
			r.race()
			if t.Failed() {
				return
			}
			r.askAtRest()
			if t.Failed() {
				return
			}
		}
		t.Logf("%s, %d rounds: %v", e.Name, rounds, count.n)
		for _, k := range []string{
			"parcel-reset let through", "parcel-reset asked after a refund", "parcel-reset refused by the rule",
			"parcel-resume let through", "parcel-resume asked after a refund", "parcel-resume refused by the rule",
			"packer-reset let through", "packer-reset asked after a refund", "packer-reset refused by the rule",
			"start has to wait", "start asked after a refund", "start refused by the rule",
			"refund before the resets", "refund while an operator holds the parcel", "refund among the resets", "refund after a reset",
			"new parcel made after a refund", "cancel let through", "renewed",
		} {
			least := 1
			if strings.HasSuffix(k, " asked after a refund") {
				least = 2 * rounds // each round asks so often for sure: fewer came by chance
			}
			if count.n[k] < least {
				t.Errorf("%d of %q, want %d or more: the test did not reach what it is for", count.n[k], k, least)
			}
		}
	})
}

// raceCount counts what was asked, and how it was answered.
type raceCount struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *raceCount) add(what string) { c.mu.Lock(); defer c.mu.Unlock(); c.n[what]++ }

// forwardRace is one round. Its kind says what the refund waits for, never for a
// time (place).
type forwardRace struct {
	t     *testing.T
	ctx   context.Context
	bs    []*sqlstore.Backend
	round int
	count *raceCount
	lease map[workflow.RunID]journal.Lease // of the runs whose pass goes on in the race; only read in it

	given                    atomic.Bool // a refund that forbids every reset and resume is saved
	reset, resumed, repacked atomic.Bool // one was let through
	answers                  atomic.Int64
	pays                     gate          // open: the refund may come
	saved                    gate          // open: the order's refund is saved
	due                      chan struct{} // a run may be due
}

// gate opens once.
type gate struct {
	once sync.Once
	made sync.Once
	ch   chan struct{}
}

func (g *gate) opened() chan struct{} { g.made.Do(func() { g.ch = make(chan struct{}) }); return g.ch }
func (g *gate) open()                 { ch := g.opened(); g.once.Do(func() { close(ch) }) }

func (g *gate) wait(ctx context.Context) {
	select {
	case <-g.opened():
	case <-ctx.Done():
	}
}

func (r *forwardRace) id(s string) workflow.RunID {
	return workflow.RunID(fmt.Sprintf("%s%04d", s, r.round))
}

// place is where the refund comes in a round.
type place string

const (
	beforeResets place = "before the resets"                  // nobody asks until it is saved
	whileHeld    place = "while an operator holds the parcel" // who holds it for a reset asks once it is saved
	amongResets  place = "among the resets"                   // after some answers, and the others go on
	afterReset   place = "after a reset"                      // after one was let through
)

func (r *forwardRace) place() place {
	switch {
	case r.round%4 != 1:
		return afterReset // of a parcel, with one resumed, or in every fourth round of the packer
	case r.round%16 == 1:
		return beforeResets
	case r.round%16 == 5:
		return whileHeld
	}
	return amongResets
}

// givesPaperBack says that this is a round whose packer gives its paper back, and
// so is never let through: nothing cancels its parcels.
func (r *forwardRace) givesPaperBack() bool { return r.round%2 == 0 }

func (r *forwardRace) must(err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatalf("round %d: %v", r.round, err)
	}
}

// want is must for a goroutine of the race.
func (r *forwardRace) want(what string, err error) {
	r.t.Helper()
	if err != nil {
		r.t.Errorf("round %d: %s: %v", r.round, what, err)
	}
}

func (r *forwardRace) claim(b *sqlstore.Backend) ([]backend.Claimed, error) {
	served := backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1, ContinueFrom: 1}}}
	got, _, err := b.Claim(r.ctx, backend.ClaimRequest{Node: "n", Max: 10, Lease: time.Minute, Flows: map[string]backend.ServedFlow{"a": served}})
	return got, err
}

// begin claims what is due, for passes that go on in the race.
func (r *forwardRace) begin() {
	r.t.Helper()
	got, err := r.claim(r.bs[0])
	r.must(err)
	for _, c := range got {
		r.lease[c.Row.ID] = c.Lease
	}
}

// call is a record of attempt n of run id: a keyed request that is done, or a call
// of children.
func (r *forwardRace) call(id workflow.RunID, n int, rec journal.Record) journal.Record {
	rec.Attempt, rec.Started, rec.Action, rec.Key = n, time.Now(), rec.ID, rec.ID+"#0"
	if rec.Kind == journal.KindDo {
		rec.Status, rec.Definite, rec.Keyed, rec.Request = journal.StatusDone, true, true, fmt.Sprintf("i%s/%s", id, rec.ID)
	} else {
		rec.Status, rec.Detached = journal.StatusRunning, true
	}
	return rec
}

func (r *forwardRace) put(id workflow.RunID, recs ...journal.Record) {
	r.t.Helper()
	r.must(r.bs[0].Put(r.ctx, id, r.lease[id], recs...))
}

// kids makes the runs that call#0 of attempt n of up asks for.
func (r *forwardRace) kids(b *sqlstore.Backend, up workflow.RunID, call string, n int, ids ...workflow.RunID) ([]backend.Created, error) {
	var runs []backend.NewRun
	for i, id := range ids {
		identity := fmt.Sprintf("i%s/%s/%d", up, call, i)
		at := journal.Address{Instance: "i" + string(up), Attempt: n, Key: call + "#0"}.String()
		run := r.root(id)
		run.Key, run.LibraryKey, run.MadeBy, run.ParentLease = identity, true, up, r.lease[up]
		run.Parent = &journal.Parent{Run: up, Identity: identity, Index: i, Size: len(ids), Detached: true, Address: at}
		runs = append(runs, run)
	}
	return b.Create(r.ctx, runs...)
}

func (r *forwardRace) root(id workflow.RunID) backend.NewRun {
	return backend.NewRun{ID: id, Instance: "i" + string(id), Flow: "a", Version: 1, Input: []byte(`1`), InputFP: "1", Codec: "json"}
}

func (r *forwardRace) fail(b *sqlstore.Backend, id workflow.RunID, l journal.Lease) error {
	_, err := b.Settle(r.ctx, l, journal.Settlement{Run: id, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no van"}})
	return err
}

// ship is a request nobody knows the end of.
func (r *forwardRace) ship(id workflow.RunID, n int) journal.Record {
	rec := r.call(id, n, journal.Record{ID: "ship", Kind: journal.KindDo})
	rec.Status, rec.Definite = journal.StatusFailed, false
	return rec
}

// prepare makes the family as it stands before the race.
func (r *forwardRace) prepare() {
	r.t.Helper()
	b := r.bs[0]
	o, p, q, k, l, h, m := r.id("o"), r.id("p"), r.id("q"), r.id("k"), r.id("l"), r.id("h"), r.id("m")
	do := func(id string) journal.Record { return journal.Record{ID: id, Kind: journal.KindDo} }
	spawn := func(id string) journal.Record { return journal.Record{ID: id, Kind: journal.KindSpawn} }
	_, err := b.Create(r.ctx, r.root(o))
	r.must(err)
	r.begin()
	r.put(o, r.call(o, 1, do("charge")), r.call(o, 1, spawn("sub")))
	_, err = r.kids(b, o, "sub", 1, p, q)
	r.must(err)
	r.begin()
	r.put(p, r.call(p, 1, do("paper")), r.call(p, 1, spawn("sub")), r.call(p, 1, spawn("more")))
	_, err = r.kids(b, p, "sub", 1, k, l, h)
	r.must(err)
	r.put(q, r.call(q, 1, spawn("sub")))
	_, err = r.kids(b, q, "sub", 1, m)
	r.must(err)
	r.begin()
	for _, id := range []workflow.RunID{k, l} {
		r.put(id, r.ship(id, 1))
		r.must(r.fail(b, id, r.lease[id]))
	}
	r.put(m, r.call(m, 1, do("van")))
	r.must(r.fail(b, q, r.lease[q])) // and its next attempt asks for m, which still runs
	again, err := b.AcquireForOperator(r.ctx, q)
	r.must(err)
	_, err = b.Reset(r.ctx, q, again, journal.ResetRequest{From: journal.FromStart})
	r.must(err)
	r.begin()
	r.put(q, r.call(q, 2, spawn("sub")))
}

// judge counts an answer and fails the test on one that is wrong. before says that
// the refund was saved before the question.
func (r *forwardRace) judge(what string, before bool, err error) (letThrough bool) {
	if before {
		r.count.add(what + " asked after a refund")
	}
	switch {
	case err == nil && before:
		r.t.Errorf("round %d: %s was asked for after the refund was saved, and was let through", r.round, what)
	case err == nil:
		r.count.add(what + " let through")
	case errors.As(err, new(*journal.ForwardError)):
		r.count.add(what + " refused by the rule")
	case errors.Is(err, journal.ErrMisuse), errors.Is(err, journal.ErrLeaseLost), errors.Is(err, workflow.ErrRunEnded):
		r.count.add(what + " refused")
	default:
		r.t.Errorf("round %d: %s: %v", r.round, what, err)
	}
	return err == nil
}

// answered lets the refund come once what it waits for in this round was answered.
func (r *forwardRace) answered() {
	n := r.answers.Add(1)
	switch {
	case r.givesPaperBack() && r.reset.Load() && r.resumed.Load(),
		r.place() == amongResets && n >= int64(r.round/4%5*2),
		r.round%4 == 3 && r.repacked.Load():
		r.pays.open()
	}
}

// early is how often somebody asks before the refund, once one was let through:
// more asks would keep the refund waiting for its turn to write.
const early = 6

// pause lets the refund come when enough was asked before it.
func (r *forwardRace) pause(asked int, through *atomic.Bool) {
	if asked >= early && through.Load() {
		r.saved.wait(r.ctx)
	}
}

// mayBeDue tells the worker to look; one look finds all that is due.
func (r *forwardRace) mayBeDue() {
	select {
	case r.due <- struct{}{}:
	default:
	}
}

// resetUntilLate resets the run, again and again, until it asked twice while it
// held the run and the refund was saved. A run that was cancelled is over.
func (r *forwardRace) resetUntilLate(b *sqlstore.Backend, what string, id workflow.RunID, through *atomic.Bool) {
	if r.place() == beforeResets || r.place() == whileHeld && what == "packer-reset" { // a reset of the packer cancels the parcel
		r.saved.wait(r.ctx)
	}
	asked := 0
	for late := 0; late < 2 && r.ctx.Err() == nil; r.answered() {
		r.pause(asked, through)
		l, err := b.AcquireForOperator(r.ctx, id)
		if err != nil {
			r.judge("hold", false, err)
			if errors.Is(err, workflow.ErrRunEnded) {
				return
			}
			continue
		}
		if r.place() == whileHeld && what == "parcel-reset" {
			r.pays.open()
			r.saved.wait(r.ctx)
		}
		asked++
		before := r.given.Load()
		if before {
			late++
		}
		_, err = b.Reset(r.ctx, id, l, journal.ResetRequest{From: journal.FromStart})
		if r.judge(what, before, err) {
			through.Store(true)
		} else {
			_, _ = b.Settle(r.ctx, l, journal.Settlement{Run: id, Abandon: true})
		}
		r.mayBeDue()
	}
}

func (r *forwardRace) resumeUntilLate(b *sqlstore.Backend) {
	if r.place() == beforeResets {
		r.saved.wait(r.ctx)
	}
	asked := 0
	for late := 0; late < 2 && r.ctx.Err() == nil; r.answered() {
		r.pause(asked, &r.resumed)
		asked++
		before := r.given.Load()
		if before {
			late++
		}
		_, err := b.Resume(r.ctx, r.id("l"))
		if r.judge("parcel-resume", before, err) {
			r.resumed.Store(true)
			r.mayBeDue()
		}
	}
}

// payBack is the pass of the order: it gives the payment back and fails.
func (r *forwardRace) payBack(b *sqlstore.Backend) {
	o := r.id("o")
	renew := func() {
		_, err := b.Renew(r.ctx, o, r.lease[o], time.Minute)
		r.want("the order's renewal", err)
	}
	renew()
	r.pays.wait(r.ctx)
	r.want("the refund", b.Put(r.ctx, o, r.lease[o], r.call(o, 1, journal.Record{ID: "refund", Kind: journal.KindDo, Compensates: "charge#0"})))
	r.given.Store(true)
	r.saved.open()
	r.count.add("refund " + string(r.place()))
	renew()
	r.want("the order's end", r.fail(b, o, r.lease[o]))
}

// pack is the pass of the packer, which asks for its parcels again and makes a new
// one, in every second round after it gave its paper back; and then its resets.
func (r *forwardRace) pack(b *sqlstore.Backend) {
	p, n := r.id("p"), r.id("n")
	for range 3 {
		_, err := r.kids(b, p, "sub", 1, r.id("k"), r.id("l"), r.id("h")) // they are there already
		r.want("the parcels asked for again", err)
	}
	made := "new parcel made"
	if r.givesPaperBack() {
		r.pays.wait(r.ctx)
		r.want("the paper", b.Put(r.ctx, p, r.lease[p], r.call(p, 1, journal.Record{ID: "back", Kind: journal.KindDo, Compensates: "paper#0"})))
		r.given.Store(true)
		made += " after a refund"
	}
	got, err := r.kids(b, p, "more", 1, n)
	r.want("the new parcel", err)
	if err == nil && (got[0].ID != n || got[0].Existing || got[0].Stopping) {
		r.t.Errorf("round %d: the new parcel is %+v", r.round, got[0])
	}
	r.count.add(made)
	r.mayBeDue()
	r.want("the packer's end", r.fail(b, p, r.lease[p]))
	r.resetUntilLate(b, "packer-reset", p, &r.repacked)
}

// startUntilLate is the pass of the second packer, which asks for its parcel until
// it asked twice after the parcel gave its van back and ended. No answer starts it:
// before that its old attempt still runs. starts opens after a few
// answers, over when the parcel has ended.
func (r *forwardRace) startUntilLate(b *sqlstore.Backend, starts, over *gate, ended *atomic.Bool) {
	defer starts.open()
	late := 0
	for n := 0; late < 2 && r.ctx.Err() == nil; n++ {
		switch n {
		case 1 + r.round%3:
			starts.open()
		case 2 * early:
			over.wait(r.ctx)
		}
		before := ended.Load()
		if before {
			late++
		}
		got, err := r.kids(b, r.id("q"), "sub", 2, r.id("m"))
		switch {
		case err == nil && !before && got[0].Stopping:
			r.count.add("start has to wait")
		case err == nil:
			r.t.Errorf("round %d: the start of a parcel that runs, or gave its van back, came to %+v (ended before: %v)", r.round, got[0], before)
		default:
			r.judge("start", before, err)
		}
	}
}

// giveVanBack is the pass of the second packer's parcel, which was asked to stop.
func (r *forwardRace) giveVanBack(b *sqlstore.Backend, starts, over *gate, ended *atomic.Bool) {
	m := r.id("m")
	starts.wait(r.ctx)
	r.want("the van", b.Put(r.ctx, m, r.lease[m], r.call(m, 1, journal.Record{ID: "void", Kind: journal.KindDo, Compensates: "van#0"})))
	r.want("the end of the parcel", r.fail(b, m, r.lease[m]))
	ended.Store(true)
	over.open()
}

// cancel cancels the order, whose pass may still be about to pay back, and in the
// rounds whose refund does not wait for it a parcel.
func (r *forwardRace) cancel(b *sqlstore.Backend) {
	if r.round%3 != 0 {
		r.pays.wait(r.ctx)
	}
	_, err := b.Cancel(r.ctx, r.id("o"))
	r.want("the cancel of the order", err)
	if !r.givesPaperBack() {
		_, err = b.Cancel(r.ctx, r.id("l"))
	}
	r.judge("cancel", false, err)
}

// work claims what is due, renews it and ends it failed, and says how many it had.
func (r *forwardRace) work(b *sqlstore.Backend) int {
	got, err := r.claim(b)
	r.want("the claim", err)
	for _, c := range got {
		id := c.Row.ID
		_, err := b.Renew(r.ctx, id, c.Lease, time.Minute)
		r.want("the renewal of "+string(id), err)
		r.count.add("renewed")
		if c.Begun.Count == 0 { // a resumed one goes on over what it saved
			r.want("the call of "+string(id), b.Put(r.ctx, id, c.Lease, r.ship(id, c.Row.Attempt)))
		}
		r.want("the end of "+string(id), r.fail(b, id, c.Lease))
	}
	return len(got)
}

func (r *forwardRace) race() {
	var wg sync.WaitGroup
	var starts, over gate
	var ended atomic.Bool
	if r.place() == beforeResets {
		r.pays.open()
	}
	bs := r.bs
	wg.Go(func() { r.payBack(bs[0]) })
	wg.Go(func() { r.resetUntilLate(bs[1], "parcel-reset", r.id("k"), &r.reset) })
	wg.Go(func() { r.resetUntilLate(bs[2], "parcel-reset", r.id("k"), &r.reset) })
	wg.Go(func() { r.resumeUntilLate(bs[3]) })
	wg.Go(func() { r.pack(bs[4]) })
	wg.Go(func() { r.startUntilLate(bs[5], &starts, &over, &ended) })
	wg.Go(func() { r.giveVanBack(bs[0], &starts, &over, &ended) })
	wg.Go(func() { r.cancel(bs[5]) })
	var worker sync.WaitGroup
	worker.Go(func() {
		for range r.due {
			r.work(bs[6])
		}
	})
	wg.Wait()
	close(r.due)
	worker.Wait()
}

// askAtRest asks for each thing once more when nothing else goes on, so that only
// the rule can refuse it, and then ends what still runs.
func (r *forwardRace) askAtRest() {
	r.t.Helper()
	b := r.bs[0]
	for r.work(b) > 0 && !r.t.Failed() {
	}
	reset := func(id workflow.RunID) error {
		l, err := b.AcquireForOperator(r.ctx, id)
		r.must(err)
		if _, err = b.Reset(r.ctx, id, l, journal.ResetRequest{From: journal.FromStart}); err != nil {
			_, gave := b.Settle(r.ctx, l, journal.Settlement{Run: id, Abandon: true})
			r.must(gave)
		}
		return err
	}
	for _, x := range []struct {
		what string
		id   workflow.RunID
		ask  func(id workflow.RunID) error
	}{
		{"parcel-reset", r.id("k"), reset},
		{"parcel-resume", r.id("l"), func(id workflow.RunID) error { _, err := b.Resume(r.ctx, id); return err }},
		{"packer-reset", r.id("p"), reset},
	} {
		v, err := b.View(r.ctx, x.id)
		r.must(err)
		if v.Status == journal.RunCancelled && !r.givesPaperBack() && x.what != "packer-reset" {
			continue // with a reset of the packer, or by itself
		}
		err = x.ask(x.id)
		r.judge(x.what, true, err)
		if err != nil && !errors.As(err, new(*journal.ForwardError)) {
			r.t.Errorf("round %d: %s of a %s run at rest after the refund: %v, want the rule to refuse it", r.round, x.what, v.Status, err)
		}
	}
	for _, id := range []workflow.RunID{r.id("h"), r.id("q")} {
		r.must(r.fail(b, id, r.lease[id]))
	}
}
