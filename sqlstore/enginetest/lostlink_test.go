package enginetest_test

import (
	"context"
	"errors"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// Design 13.4 point 2: worker A loses the database, worker B does not. A
// stops its pass by itself, by its own monotonic clock, before the database
// lets B take the run over (design 6.5 point 3).

const (
	// linkLease is the shortest lease whose margin is the full five seconds:
	// the margin is at most a third of the lease.
	linkLease = 15 * time.Second
	// slowLease leaves room for a margin of twice a slow round trip.
	slowLease = 24 * time.Second
	// slowTrip is how long a slow renewal is held on its way: twice that is more
	// than five seconds, and less than a third of slowLease.
	slowTrip = 2750 * time.Millisecond
	// renewStatement is in the statement of a renewal alone.
	renewStatement = "RETURNING cancel_asked, flow, holder"
	// fenceSlack is how late a loaded machine may see the fence. It is less
	// than the time between any two margins the cases tell apart.
	fenceSlack = 1200 * time.Millisecond
)

// TestLostLink cuts A's link in three ways after a renewal: its connections
// are closed and new ones refused; every packet is lost and the connections
// stay open; and closed again after a renewal so slow that twice its round
// trip is the margin.
func TestLostLink(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out real leases; not in -short")
	}
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	t.Run("cut", func(t *testing.T) { t.Parallel(); lostLink(t, dsn, linkLease, linkCut, 0) })
	t.Run("silent", func(t *testing.T) { t.Parallel(); lostLink(t, dsn, linkLease, linkSilent, 0) })
	t.Run("cut after a slow renewal", func(t *testing.T) { t.Parallel(); lostLink(t, dsn, slowLease, linkCut, slowTrip) })
}

// linkFlow is a run of three calls; the second is where A is when its link
// is lost.
type linkFlow struct {
	first, begun, charged, last atomic.Int32
	holding                     chan struct{} // A is in the second call

	mu     sync.Mutex
	fenced time.Time // when A's action saw its ctx end
	told   *bell     // of that
}

func (f *linkFlow) def() workflow.Flow[string, string] {
	return workflow.Define("lost-link", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Run(ctx, "first", func(context.Context) (int, error) { return int(f.first.Add(1)), nil }); err != nil {
			return "", err
		}
		out, err := workflow.Run(ctx, "charge", func(ctx context.Context) (string, error) {
			if f.begun.Add(1) == 1 {
				close(f.holding)
				select {
				case <-ctx.Done():
					f.mu.Lock()
					f.fenced = time.Now()
					f.mu.Unlock()
					f.told.ring()
					return "", ctx.Err()
				case <-time.After(3 * slowLease):
					return "", errors.New("the holder was never fenced")
				}
			}
			f.charged.Add(1)
			return "charged by B", nil
		})
		if err != nil {
			return "", err
		}
		_, err = workflow.Run(ctx, "last", func(context.Context) (int, error) { return int(f.last.Add(1)), nil })
		return out, err
	})
}

func (f *linkFlow) fencedAt() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fenced
}

// slowRenewal holds the next renewal on link. The answer waits for it, and lets it
// go on once trip is over by the database's clock. No trip holds nothing.
func slowRenewal(t *testing.T, ctx context.Context, link *proxy, direct enginetest.Engine, trip time.Duration) (slowed func()) {
	if trip == 0 {
		return func() {}
	}
	leases := newShortLeases(t, direct) // before the renewal waits: this takes its own time
	onItsWay, goOn := link.stopAt(renewStatement)
	t.Cleanup(goOn)
	return func() {
		t.Helper()
		arrives(t, ctx, onItsWay, "a renewal to be on its way")
		if err := leases.takenOver(ctx, trip); err != nil {
			t.Fatal(err)
		}
		goOn()
	}
}

func lostLink(t *testing.T, dsn string, lease time.Duration, how linkState, trip time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	defer cancel()
	direct := enginetest.Postgres(dsn)
	loc := direct.Loc(t)
	link, through := newProxy(t, dsn)
	defer func() {
		if t.Failed() { // nothing of A hangs on a silent link when the test gives up
			link.set(linkCut)
		}
	}()
	f := &linkFlow{holding: make(chan struct{}), told: &bell{}}
	fl := f.def()
	b := newClockWorker(t, direct.Open(t, loc), []workflow.Definition{fl}, engine.Lease(lease), engine.Node("b"))
	a := newClockWorker(t, through.Open(t, loc), []workflow.Definition{fl}, engine.Lease(lease), engine.Node("a"), engine.Logger(nil)) // its log is a line for every poll with no link
	a.be.told, b.be.told = f.told, f.told
	a.start(t, ctx)
	h, err := fl.Start(ctx, b.eng, "x")
	if err != nil {
		t.Fatal(err)
	}
	run := h.Ref().ID
	<-f.holding
	slowed := slowRenewal(t, ctx, link, direct, trip)
	bctx, stopB := context.WithCancel(ctx)
	defer stopB()
	b.start(t, bctx)
	if how == linkInside {
		link.swallowInside(renewStatement, "commit")
		link.told.until(t, ctx, "the first renewal to be cut off", func() bool { return link.now() == linkSilent })
	} else {
		slowed()
		f.told.until(t, ctx, "a renewal of A", func() bool { return a.be.renewals().good > 0 })
		link.set(how)
	}
	f.told.until(t, ctx, "A to stop its pass", func() bool { return !f.fencedAt().IsZero() || b.be.took() })
	fenced := f.fencedAt()
	if fenced.IsZero() {
		t.Fatal("B took the run while A's pass was still going on")
	}
	end := leaseEnd(t, ctx, direct, loc, run) // with no link A never moves it again
	out, err := h.Result(ctx)
	if err != nil || out != "charged by B" {
		t.Fatalf("%q %v", out, err)
	}

	// A's stop: the lease less the margin after its last good renewal was sent.
	r := a.be.renewals()
	margin := max(2*r.slowest, 5*time.Second)
	if trip > 0 && margin == 5*time.Second || margin > lease/3 {
		t.Fatalf("the slowest renewal took %s: the case does not show its margin", r.slowest)
	}
	if got, want := fenced.Sub(r.sent), lease-margin; got < want-20*time.Millisecond || got > want+fenceSlack {
		t.Errorf("A stopped its pass %s after its last good renewal was sent, want %s (slowest round trip %s)", got, want, r.slowest)
	}
	got, _ := b.be.claimed(run)
	if len(got) != 1 {
		t.Fatalf("B claimed the run %d times, want once", len(got))
	}
	if got[0].Before(end) {
		t.Errorf("B took the run at %s by the database's clock, before A's lease ended at %s", got[0], end)
	}
	f.effects(t)
	v := linkHistory(t, ctx, b, run)

	// The link is back: nothing A still had to say changes the run, and A works on.
	stopB()
	link.set(linkUp)
	next, err := fl.Start(ctx, b.eng, "y")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := next.Result(ctx); err != nil {
		t.Fatalf("A takes no run after its link is back: %v", err)
	}
	if again := linkHistory(t, ctx, b, run); !reflect.DeepEqual(v, again) {
		t.Errorf("the run changed after its end:\n%+v\n%+v", v, again)
	}
}

// leaseEnd is the end of a running run's lease by the database's clock.
func leaseEnd(t *testing.T, ctx context.Context, e enginetest.Engine, loc string, run journal.RunID) time.Time {
	t.Helper()
	var ns int64
	if err := e.Open(t, loc).DB().QueryRowContext(ctx, "SELECT lease_until FROM "+runsTable(e, loc)+" WHERE id = "+ph(e, 1), string(run)).Scan(&ns); err != nil {
		t.Fatal(err)
	}
	if ns == 0 {
		t.Fatal("the run has no lease any more: another worker took it and ended it")
	}
	return time.Unix(0, ns)
}

// effects: the calls before and after ran once; the one A was in began twice
// and charged once.
func (f *linkFlow) effects(t *testing.T) {
	t.Helper()
	got := [4]int32{f.first.Load(), f.begun.Load(), f.charged.Load(), f.last.Load()}
	if want := [4]int32{1, 2, 1, 1}; got != want {
		t.Errorf("first, begun, charged, last ran %v times, want %v", got, want)
	}
}

// linkHistory is the run's history: three done calls, the second found
// running once after a lost lease.
func linkHistory(t *testing.T, ctx context.Context, w *skewWorker, run journal.RunID) journal.View {
	t.Helper()
	v, err := w.be.View(ctx, run)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"first": 0, "charge": 1, "last": 0} // id: reclaims
	if v.Status != journal.RunDone || v.Attempt != 1 || len(v.Records) != len(want) {
		t.Fatalf("the run is %s in attempt %d with %d records", v.Status, v.Attempt, len(v.Records))
	}
	for _, r := range v.Records {
		if n, ok := want[r.ID]; !ok || r.Status != journal.StatusDone || r.Reclaims != n {
			t.Errorf("%s is %s after %d reclaims, want done after %d", r.Key, r.Status, r.Reclaims, n)
		}
	}
	return v
}

// TestLostLinkInsideARenewal: every packet is lost while A's renewal is
// between its write and its commit. The database still holds that open
// transaction, and its lock on the run's row; B takes the run over all the same
// (design 13.4 point 2).
func TestLostLinkInsideARenewal(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out real leases; not in -short")
	}
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	lostLink(t, dsn, linkLease, linkInside, 0)
}
