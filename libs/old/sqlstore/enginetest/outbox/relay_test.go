// Package outboxtest proves sqlstore/outbox on real databases, with a real
// engine on sqlstore as the relay's host: SQLite always, Postgres when
// WFTEST_PG_DSN is set.
package outboxtest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

type order struct {
	Test string
	ID   string
}

// tally counts the runs of one (test, id): the count is taken inside a
// saved call, so a pass run again never counts twice.
type tally struct {
	n     atomic.Int64
	first chan struct{} // closed by the first
}

var runs sync.Map // by test/id

func tallyOf(key string) *tally {
	v, _ := runs.LoadOrStore(key, &tally{first: make(chan struct{})})
	return v.(*tally)
}

func (c *tally) add() {
	if c.n.Add(1) == 1 {
		close(c.first)
	}
}

func ran(key string) int64 { return tallyOf(key).n.Load() }

var ship = workflow.Define("outbox-ship", func(ctx workflow.Ctx, in order) (string, error) {
	return workflow.Run(ctx, "count", func(context.Context) (string, error) {
		tallyOf(in.Test + "/" + in.ID).add()
		return in.ID, nil
	})
})

// other is a flow no relay in these tests routes, but one.
var other = workflow.Define("outbox-other", func(ctx workflow.Ctx, in order) (string, error) { return in.ID, nil })

// rig is one test's store, engine, worker and outbox.
type rig struct {
	e   enginetest.Engine
	loc string
	st  *sqlstore.Store
	eng *engine.Engine
	ob  *outbox.Outbox
	ctx context.Context
}

// newRig opens a store, starts a worker on an engine over it and migrates
// the outbox beside it, under the store's prefix.
func newRig(t *testing.T, e enginetest.Engine) *rig {
	t.Cleanup(func() { // last of all, so that the same test in another round (-count) counts from none
		runs.Range(func(key, _ any) bool {
			if strings.HasPrefix(key.(string), t.Name()+"/") {
				runs.Delete(key)
			}
			return true
		})
		held.Delete(t.Name())
	})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	loc := e.Loc(t)
	st := e.Open(t, loc)
	eng := engine.New(st.Backend(), engine.Poll(20*time.Millisecond))
	w := eng.Worker()
	if err := w.Register(ship, other, changes, limited); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	wctx, stop := context.WithCancel(ctx)
	go func() { errc <- w.Start(wctx) }()
	t.Cleanup(func() {
		stop()
		if err := <-errc; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
	var opts []outbox.Option
	if e.Name == "postgres" {
		opts = append(opts, outbox.WithTablePrefix(loc))
	}
	ob, err := outbox.New(st.DB(), e.Dialect(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := ob.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return &rig{e: e, loc: loc, st: st, eng: eng, ob: ob, ctx: ctx}
}

// write keeps one start in its own transaction, committed or rolled back.
func (r *rig) write(t *testing.T, commit bool, fl workflow.Flow[order, string], in order, opts ...outbox.WriteOption) string {
	tx, err := r.st.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := outbox.Write(r.ctx, r.ob, tx, fl, in, opts...)
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if commit {
		err = tx.Commit()
	} else {
		err = tx.Rollback()
	}
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// table is the outbox table's name for raw statements.
func (r *rig) table() string {
	if r.e.Name == "postgres" {
		return r.loc + "outboxes"
	}
	return sqlstore.DefaultTablePrefix + "outboxes"
}

// q writes ? as the engine's placeholder.
func (r *rig) q(s string) string {
	if r.e.Name != "postgres" {
		return s
	}
	out, n := "", 0
	for _, c := range s {
		if c == '?' {
			n++
			out += fmt.Sprintf("$%d", n)
			continue
		}
		out += string(c)
	}
	return out
}

// keep reads an entry as written and returns what puts it back after its
// delivery, as if the relay had died before it could delete it.
func (r *rig) keep(t *testing.T, id string) (again func()) {
	cols := "id, flow, version, input, run_key, keep_key, run_at, queue, priority, labels, status, attempts, due, lease_until, created_at"
	row, ptrs := make([]any, 15), make([]any, 15)
	for i := range row {
		ptrs[i] = &row[i]
	}
	if err := r.st.DB().QueryRowContext(r.ctx, r.q("SELECT "+cols+" FROM "+r.table()+" WHERE id = ?"), id).Scan(ptrs...); err != nil {
		t.Fatal(err)
	}
	return func() {
		if _, err := r.st.DB().ExecContext(r.ctx, r.q("INSERT INTO "+r.table()+" ("+cols+") VALUES (?"+strings.Repeat(", ?", 14)+")"), row...); err != nil {
			t.Fatal(err)
		}
	}
}

func (r *rig) pending(t *testing.T) int {
	var n int
	if err := r.st.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+r.table()).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestRelayStartsOnce: a committed start runs once, a rolled-back one
// never, and an entry delivered again after the run started (a relay that
// died before its delete) finds the run by its kept key instead of
// starting another, even after the run has ended.
func TestRelayStartsOnce(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		test := t.Name()
		id := r.write(t, true, ship, order{Test: test, ID: "a"})
		r.write(t, false, ship, order{Test: test, ID: "rolled-back"})
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		again := r.keep(t, id)
		if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
			t.Fatalf("flush: %d, %v; want 1", n, err)
		}
		out, err := ship.Attach(r.eng, ship.Key(id)).Result(r.ctx)
		if err != nil || out != "a" {
			t.Fatalf("result %q, %v", out, err)
		}
		if r.pending(t) != 0 {
			t.Fatal("a delivered entry is still in the table")
		}
		again()
		if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
			t.Fatalf("second delivery: %d, %v; want 1 (taken as delivered)", n, err)
		}
		if r.pending(t) != 0 {
			t.Fatal("a delivered entry is still in the table")
		}
		// Whichever run holds the key now is done before the count is read,
		// so a second run would have counted.
		if _, err := ship.Attach(r.eng, ship.Key(id)).Result(r.ctx); err != nil {
			t.Fatal(err)
		}
		if n := ran(test + "/a"); n != 1 {
			t.Fatalf("the flow ran %d times, want once", n)
		}
		if n := ran(test + "/rolled-back"); n != 0 {
			t.Fatalf("a rolled-back start ran %d times", n)
		}
	})
}

// TestRelayOwnKey: a start written with its own key is relayed under that
// key, so two entries with one key and one input make one run.
func TestRelayOwnKey(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		test := t.Name()
		in := order{Test: test, ID: "k"}
		r.write(t, true, ship, in, outbox.Key("order-k"), outbox.KeepKey(), outbox.Labels(map[string]string{"team": "a"}))
		r.write(t, true, ship, in, outbox.Key("order-k"), outbox.KeepKey()) // kept: the first run may have ended by now
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 2 {
			t.Fatalf("flush: %d, %v; want 2", n, err)
		}
		h := ship.Attach(r.eng, ship.Key("order-k"))
		if _, err := h.Result(r.ctx); err != nil {
			t.Fatal(err)
		}
		info, err := h.Info(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.Labels["team"] != "a" {
			t.Fatalf("labels %v, want team=a", info.Labels)
		}
		if n := ran(test + "/k"); n != 1 {
			t.Fatalf("the flow ran %d times, want once", n)
		}
	})
}

// TestRelayKeyIsFreeAgain: a key means the same in an entry as in a Start. It is
// free once its run has ended, and KeepKey keeps it. An entry that starts no run
// is told, and one delivered twice never makes a second run, whoever has its key.
func TestRelayKeyIsFreeAgain(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		test := t.Name()
		in := order{Test: test, ID: "k"}
		var dropped []string
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship), outbox.Target(limited)},
			outbox.WithOnDropped(func(_ context.Context, d outbox.DeadEntry, cause error) {
				if !errors.Is(cause, workflow.ErrExists) || errors.Is(cause, workflow.ErrKeyConflict) {
					t.Errorf("entry %s was dropped for %v, want ErrExists", d.ID, cause)
				}
				dropped = append(dropped, d.ID)
			}))
		if err != nil {
			t.Fatal(err)
		}
		flush := func() {
			t.Helper()
			if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
				t.Fatalf("flush: %d, %v; want 1", n, err)
			}
		}
		done := func(key string, want int64) {
			t.Helper()
			if _, err := ship.Attach(r.eng, ship.Key(key)).Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			if n := ran(test + "/k"); n != want {
				t.Fatalf("the flow ran %d times, want %d", n, want)
			}
		}
		again := r.keep(t, r.write(t, true, ship, in, outbox.Key("nightly")))
		flush()
		done("nightly", 1)
		again() // its run has ended and the key is free: still the same entry
		flush()
		done("nightly", 1)
		r.write(t, true, ship, in, outbox.Key("nightly"))
		flush()
		done("nightly", 2)
		again() // the key is another run's now
		flush()
		done("nightly", 2)
		if len(dropped) != 0 {
			t.Fatalf("dropped %v, want nothing yet", dropped)
		}
		r.write(t, true, ship, in, outbox.Key("once"), outbox.KeepKey())
		flush()
		done("once", 3)
		late := r.write(t, true, ship, in, outbox.Key("once"), outbox.KeepKey())
		flush()
		done("once", 3)

		held := order{Test: test, ID: "held"}
		r.write(t, true, limited, held, outbox.Key("busy"))
		flush()
		beside := r.write(t, true, limited, held, outbox.Key("busy")) // its run is at work
		flush()
		close(holdFor(test))
		if want := []string{late, beside}; !slices.Equal(dropped, want) {
			t.Errorf("dropped %v, want %v", dropped, want)
		}
	})
}

// TestRelayRoutes: a relay claims only the flows it routes; the rest stay
// for the relays that route them.
func TestRelayRoutes(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		test := t.Name()
		r.write(t, true, other, order{Test: test, ID: "o"})
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 0 {
			t.Fatalf("flush: %d, %v; want 0", n, err)
		}
		if r.pending(t) != 1 {
			t.Fatal("an entry of an unrouted flow was taken")
		}
		both, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship), outbox.Target(other)})
		if err != nil {
			t.Fatal(err)
		}
		if n, err := both.Flush(r.ctx); err != nil || n != 1 {
			t.Fatalf("flush with the route: %d, %v; want 1", n, err)
		}
		if _, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship), outbox.Target(ship)}); !errors.Is(err, outbox.ErrInvalid) {
			t.Fatalf("two routes for one flow: %v, want ErrInvalid", err)
		}
	})
}

// TestRelayDead: a start the host refuses (its key held by a run with
// another input) is retried, goes dead after WithMaxAttempts, is told to
// the hook and listed, and Requeue makes it pending again.
func TestRelayDead(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		test := t.Name()
		r.write(t, true, ship, order{Test: test, ID: "first"}, outbox.Key("shared"), outbox.KeepKey()) // kept: its run may end between the flushes
		bad := r.write(t, true, ship, order{Test: test, ID: "second"}, outbox.Key("shared"))
		var told []outbox.DeadEntry
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, outbox.WithMaxAttempts(2), outbox.WithBackoff(0, 0),
			outbox.WithOnDead(func(_ context.Context, d outbox.DeadEntry, cause error) {
				if !errors.Is(cause, workflow.ErrKeyConflict) {
					t.Errorf("cause %v, want ErrKeyConflict", cause)
				}
				told = append(told, d)
			}))
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
			t.Fatalf("first flush: %d, %v; want 1", n, err)
		}
		if len(told) != 0 {
			t.Fatal("dead after one failure, with two allowed")
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 0 {
			t.Fatalf("second flush: %d, %v; want 0", n, err)
		}
		if len(told) != 1 || told[0].ID != bad || told[0].Attempts != 2 || told[0].Key != "shared" {
			t.Fatalf("dead hook told %+v", told)
		}
		dead, err := r.ob.ListDead(r.ctx, outbox.DeadQuery{Flow: ship.Name()})
		if err != nil || len(dead) != 1 || dead[0].ID != bad || string(dead[0].Input) == "" {
			t.Fatalf("ListDead: %+v, %v", dead, err)
		}
		if _, err := r.ob.ListDead(r.ctx, outbox.DeadQuery{After: "nope"}); !errors.Is(err, workflow.ErrNotFound) {
			t.Fatalf("ListDead after an unknown id: %v, want ErrNotFound", err)
		}
		if err := r.ob.Requeue(r.ctx, bad); err != nil {
			t.Fatal(err)
		}
		if err := r.ob.Requeue(r.ctx, bad); !errors.Is(err, workflow.ErrNotFound) {
			t.Fatalf("requeue of a pending entry: %v, want ErrNotFound", err)
		}
		if dead, _ := r.ob.ListDead(r.ctx, outbox.DeadQuery{}); len(dead) != 0 {
			t.Fatalf("a requeued entry is still listed dead: %+v", dead)
		}
		if n := r.pending(t); n != 1 {
			t.Fatalf("%d entries after the requeue, want the requeued one", n)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 0 || len(told) != 1 {
			t.Fatalf("a flush after the requeue: %d, %v, told dead %d times; want one more failure, and its tries counted anew", n, err, len(told))
		}
		if n := ran(test + "/second"); n != 0 {
			t.Fatalf("a refused start ran %d times", n)
		}
	})
}

// strict is an order as a later deploy reads it: it takes none any more.
type strict struct{ order }

func (*strict) UnmarshalJSON([]byte) error { return errors.New("no order is taken any more") }

// An entry delivered again after a deploy that refuses its input does not go
// dead: its run is there.
func TestRelayFindsTheRunWhateverTheStartAnswers(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		in := order{Test: t.Name(), ID: "k"}
		opt := outbox.WithMaxAttempts(1)
		before, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, opt)
		if err != nil {
			t.Fatal(err)
		}
		after, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(workflow.Define(ship.Name(), func(workflow.Ctx, strict) (string, error) { return "", nil }))}, opt)
		if err != nil {
			t.Fatal(err)
		}
		again := r.keep(t, r.write(t, true, ship, in))
		if n, err := before.Flush(r.ctx); err != nil || n != 1 {
			t.Fatalf("flush: %d, %v; want 1", n, err)
		}
		again()
		if n, err := after.Flush(r.ctx); err != nil || n != 1 {
			t.Errorf("flush of the entry put back: %d, %v; want 1", n, err)
		}
		never := r.write(t, true, ship, in) // the same refusal for an entry without a run
		if n, err := after.Flush(r.ctx); err != nil || n != 0 {
			t.Errorf("flush of a refused entry: %d, %v; want 0", n, err)
		}
		if dead, err := r.ob.ListDead(r.ctx, outbox.DeadQuery{}); err != nil || len(dead) != 1 || dead[0].ID != never {
			t.Errorf("dead: %+v, %v; want %s alone", dead, err, never)
		}
	})
}

// meeting holds each relay at its first start until all of them have a batch.
type meeting struct {
	left atomic.Int64  // the relays that have none yet
	all  chan struct{} // closed when left is 0
}

// at is the host as one relay sees it.
func (m *meeting) at(h workflow.Host) workflow.Host { return &meetingHost{Host: h, m: m} }

type meetingHost struct {
	workflow.Host
	m    *meeting
	once sync.Once
}

func (h *meetingHost) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	h.once.Do(func() {
		if h.m.left.Add(-1) == 0 {
			close(h.m.all)
		}
	})
	select {
	case <-h.m.all:
		return h.Host.Start(ctx, req)
	case <-ctx.Done():
		return workflow.RunRef{}, ctx.Err()
	}
}

// TestRelaysShare: several relays flushing one table at once start every
// entry exactly once. None starts an entry before each has claimed some, so no quick
// one does all the work.
func TestRelaysShare(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		test := t.Name()
		const entries, relays = 60, 4
		for i := range entries {
			r.write(t, true, ship, order{Test: test, ID: fmt.Sprint(i)})
		}
		var wg sync.WaitGroup
		all := &meeting{all: make(chan struct{})}
		all.left.Store(relays)
		sent := make([]int, relays)
		for i := range relays {
			relay, err := r.ob.NewRelay(all.at(r.eng), []outbox.Route{outbox.Target(ship)}, outbox.WithBatchSize(5),
				outbox.WithStartTimeout(time.Minute), outbox.WithLease(10*time.Minute)) // a slow machine may take long to bring them together
			if err != nil {
				t.Fatal(err)
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 50 {
					n, err := relay.Flush(r.ctx)
					if err != nil {
						t.Error(err)
						return
					}
					sent[i] += n
					if r.pending(t) == 0 {
						return
					}
				}
			}()
		}
		wg.Wait()
		total := 0
		for i, n := range sent {
			total += n
			if n == 0 {
				t.Errorf("relay %d of %d delivered nothing: it did not share", i+1, relays)
			}
		}
		if total != entries || r.pending(t) != 0 {
			t.Fatalf("relayed %d, %d left; want %d and 0", total, r.pending(t), entries)
		}
		for i := range entries {
			if _, err := waitRan(r.ctx, test+"/"+fmt.Sprint(i)); err != nil {
				t.Fatal(err)
			}
		}
		for i := range entries {
			if n := ran(test + "/" + fmt.Sprint(i)); n != 1 {
				t.Fatalf("entry %d ran %d times, want once", i, n)
			}
		}
	})
}

// waitRan waits until key has run at least once.
func waitRan(ctx context.Context, key string) (int64, error) {
	select {
	case <-tallyOf(key).first:
		return ran(key), nil
	case <-ctx.Done():
		return 0, fmt.Errorf("%s never ran: %w", key, ctx.Err())
	}
}

// TestRelayLoop: Start relays without a Flush what is there already, Notify wakes it
// for what comes after, and Stop ends it: a Notify then does nothing.
func TestRelayLoop(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		test := t.Name()
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, outbox.WithPollInterval(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		r.write(t, true, ship, order{Test: test, ID: "before"})
		if err := relay.Start(r.ctx); err != nil {
			t.Fatal(err)
		}
		defer relay.Stop()
		if err := relay.Start(r.ctx); !errors.Is(err, outbox.ErrAlreadyStarted) {
			t.Fatalf("second Start: %v", err)
		}
		if _, err := waitRan(r.ctx, test+"/before"); err != nil {
			t.Fatal(err)
		}
		r.write(t, true, ship, order{Test: test, ID: "n"}) // after the look that took the first: the next poll is an hour away
		relay.Notify()
		if _, err := waitRan(r.ctx, test+"/n"); err != nil {
			t.Fatal(err)
		}
		for r.pending(t) > 0 { // the relay deletes an entry after its start; the question is a round trip
		}
		relay.Stop()
		relay.Stop()
		r.write(t, true, ship, order{Test: test, ID: "after"})
		relay.Notify()
		select {
		case <-tallyOf(test + "/after").first:
			t.Error("a stopped relay started a run")
		case <-time.After(500 * time.Millisecond):
		}
		if n := r.pending(t); n != 1 {
			t.Errorf("%d entries wait after Stop, want the one written since", n)
		}
	})
}

// Stop before Start does nothing, twice too: a Start after it relays.
func TestStopBeforeStart(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		relay.Stop()
		relay.Stop()
		r.write(t, true, ship, order{Test: t.Name(), ID: "a"})
		if err := relay.Start(r.ctx); err != nil {
			t.Fatal(err)
		}
		defer relay.Stop()
		if _, err := waitRan(r.ctx, t.Name()+"/a"); err != nil {
			t.Fatal(err)
		}
	})
}

// TestMigrateBeside: the outbox migrates into the store's own ledger under
// the store's lock, beside the store's rows, and again without change.
func TestMigrateBeside(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		sc, oc := r.st.MigrateConfig(), r.ob.MigrateConfig()
		if sc.Ledger.Table != oc.Ledger.Table || sc.Ledger.Schema != oc.Ledger.Schema || sc.Ledger.Lock != oc.Ledger.Lock {
			t.Fatalf("ledger %+v, store's %+v", oc.Ledger, sc.Ledger)
		}
		if err := r.ob.Migrate(r.ctx); err != nil {
			t.Fatal(err)
		}
		if err := r.st.Migrate(r.ctx); err != nil {
			t.Fatal(err)
		}
		var owners int
		if err := r.st.DB().QueryRowContext(r.ctx, "SELECT COUNT(DISTINCT owner) FROM "+ledger(r)).Scan(&owners); err != nil {
			t.Fatal(err)
		}
		if owners != 2 {
			t.Fatalf("%d owners in the ledger, want the store's and the outbox's", owners)
		}
	})
}

func ledger(r *rig) string {
	if r.e.Name == "postgres" {
		return r.loc + "migrations"
	}
	return sqlstore.DefaultTablePrefix + "migrations"
}

// An action that writes an entry and dies before its call is saved writes it again. The same key finds
// the first run while that one works. Once it has ended, only a kept key does: without KeepKey the
// work is done twice.
func TestAnEntryWrittenAgainNeedsAKeptKey(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		for kept, want := range map[bool]int64{true: 1, false: 2} {
			in := order{Test: t.Name(), ID: fmt.Sprint("kept-", kept)}
			opts := []outbox.WriteOption{outbox.Key(in.ID)}
			if kept {
				opts = append(opts, outbox.KeepKey())
			}
			for range 2 { // the action, and the action again
				id := r.write(t, true, ship, in, opts...)
				if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
					t.Fatalf("entry %s: %d relayed, %v", id, n, err)
				}
				r.ended(t, in.ID)
			}
			if n := ran(t.Name() + "/" + in.ID); n != want {
				t.Errorf("kept %v: the work was done %d times, want %d", kept, n, want)
			}
		}
	})
}

// ended waits until no run of ship under the key works.
func (r *rig) ended(t *testing.T, key string) {
	t.Helper()
	if _, err := ship.Attach(r.eng, ship.Key(key)).Result(r.ctx); err != nil {
		t.Fatal(err)
	}
}

// An action has no key of the work: a hash of its CallKey is the same at each try. The CallKey
// itself holds characters that no run key may have.
func TestAnActionWritesUnderAHashOfItsCallKey(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		in, tries := order{Test: t.Name(), ID: "hashed"}, 0
		fl := workflow.Define("writes", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Do(ctx, "write", writer(func(ctx context.Context) error {
				callKey, _ := workflow.CallKey(ctx)
				sum := sha256.Sum256([]byte(callKey))
				write := func(key string) error {
					tx, err := r.st.DB().BeginTx(ctx, nil)
					if err != nil {
						return err
					}
					defer func() { _ = tx.Rollback() }()
					if _, err := outbox.Write(ctx, r.ob, tx, ship, in, outbox.Key(key), outbox.KeepKey()); err != nil {
						return err
					}
					return tx.Commit()
				}
				if err := write(callKey); !errors.Is(err, workflow.ErrMisuse) {
					t.Errorf("the CallKey itself: %v, want ErrMisuse", err)
				}
				key := hex.EncodeToString(sum[:])
				if err := write(key); err != nil {
					return err
				}
				if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
					t.Errorf("%d relayed, %v", n, err)
				}
				r.ended(t, key)
				if tries++; tries == 1 {
					return errors.New("the reply is lost after the commit")
				}
				return nil
			}), "x", workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
		})
		if _, err := workflow.RunInline(r.ctx, fl, "x"); err != nil {
			t.Fatal(err)
		}
		if n := ran(t.Name() + "/" + in.ID); n != 1 || tries != 2 {
			t.Errorf("the work was done %d times in %d tries, want once in 2", n, tries)
		}
	})
}

// writer is an action made of a function.
type writer func(context.Context) error

func (writer) Name() string                                        { return "write" }
func (writer) Keyed() bool                                         { return true }
func (w writer) Run(ctx context.Context, _ string) (string, error) { return "", w(ctx) }
