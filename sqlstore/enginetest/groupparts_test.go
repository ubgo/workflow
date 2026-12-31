package enginetest_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// partsKids is a group counted in two parts, one per 64 children: the
// children with an even index in part 0, the others in part 1.
const partsKids = 130

// TestTakeBackFromAFullPart: two failed children are resumed
// after their part of the group filled, so their ends are taken back from a
// full part. The part and the group row count them out, the group does not
// close when the other part fills, and it closes once, with the ends of
// their second try, when they end again.
func TestTakeBackFromAFullPart(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := openPool(t, e, loc)
		db := s.DB()
		var fixed atomic.Bool
		odd, again := make(chan struct{}), make(chan struct{})
		wait := func(ctx context.Context, c chan struct{}) error {
			select {
			case <-c:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		kid := workflow.Define("part-kid", func(ctx workflow.Ctx, i int) (int, error) {
			o, err := workflow.Run(ctx, "work", func(ctx context.Context) (int, error) {
				if i%2 == 1 {
					return i, wait(ctx, odd)
				}
				return i, nil
			})
			if err != nil || i != 0 && i != 2 {
				return o, err
			}
			if !fixed.Load() {
				return 0, workflow.Permanent(errors.New("a bug in the body"))
			}
			_, err = workflow.Run(ctx, "again", func(ctx context.Context) (int, error) { return 0, wait(ctx, again) })
			return o, err
		})
		eng := engine.New(s.Backend(), engine.Poll(10*time.Millisecond))
		w := eng.Worker(engine.Slots(partsKids + 10))
		parent := countingParent("part-parent", kid)
		if err := w.Register(parent, kid); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		h, err := parent.Start(ctx, eng, partsKids)
		if err != nil {
			t.Fatal(err)
		}
		// counts are the ends of part 0 and part 1, and the full parts.
		type counts struct{ part0, part1, filled, closed int }
		read := func() (c counts) {
			t.Helper()
			p := e.Table(loc, "group_parts")
			id := string(h.Ref().ID)
			q := "SELECT COALESCE((SELECT ended FROM " + p + " WHERE parent = '" + id + "' AND part = 0), 0), COALESCE((SELECT ended FROM " + p + " WHERE parent = '" + id +
				"' AND part = 1), 0), COALESCE(MAX(filled), 0), COALESCE(MAX(closed), 0) FROM " + e.Table(loc, "groups") + " WHERE parent = '" + id + "'"
			if err := db.QueryRowContext(ctx, q).Scan(&c.part0, &c.part1, &c.filled, &c.closed); err != nil {
				t.Fatal(err)
			}
			return c
		}
		reach := func(what string, want counts) {
			t.Helper()
			var got counts
			defer func() {
				if got != want {
					t.Logf("%s: counts %+v, want %+v", what, got, want)
				}
			}()
			until(t, ctx, what, func() bool { got = read(); return got == want })
		}
		reach("part 0 full", counts{65, 0, 1, 0})
		var failed []workflow.RunID
		rows, err := db.QueryContext(ctx, "SELECT id FROM "+e.Table(loc, "runs")+" WHERE flow = 'part-kid' AND status = 'failed'")
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			failed = append(failed, workflow.RunID(id))
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil || len(failed) != 2 {
			t.Fatalf("%d failed children (%v), want 2", len(failed), err)
		}
		fixed.Store(true)
		for _, id := range failed {
			if err := eng.Resume(ctx, workflow.RunRef{ID: id}); err != nil {
				t.Fatal(err)
			}
		}
		if got, want := read(), (counts{63, 0, 0, 0}); got != want {
			t.Fatalf("after two ends were taken back: counts %+v, want %+v", got, want)
		}
		close(odd)
		reach("part 1 full", counts{63, 65, 1, 0})
		close(again)
		if got, err := h.Result(ctx); err != nil || got != partsKids {
			t.Fatalf("the parent saw %d children done (%v), want %d", got, err, partsKids)
		}
		if got, want := read(), (counts{65, 65, 2, 1}); got != want {
			t.Fatalf("at the end: counts %+v, want %+v", got, want)
		}
	})
}

// TestGroupsCloseOnceUnderRaces: several groups' children all
// end at once on two workers, while the failed children of each group are
// resumed as soon as they fail. Whichever comes first, the resume or the
// close, every parent gets one Done with an end for every child, and a
// child's end in it is the resumed one exactly when the resume was accepted.
func TestGroupsCloseOnceUnderRaces(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const bad = 4
		parents := 6
		if e.Name == "sqlite" {
			parents = 2 // one writer at a time: the race is on Postgres
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		gate := make(chan struct{})
		var running atomic.Int64
		var tried sync.Map // the input of a child that failed once
		type outcome struct {
			ref     workflow.RunRef
			resumed bool
		}
		fails := make(chan int, parents*bad)
		var refs sync.Map // the input of a bad child -> its run
		kid := workflow.Define("race-kid", func(ctx workflow.Ctx, i int) (int, error) {
			o, err := workflow.Run(ctx, "work", func(ctx context.Context) (int, error) {
				if running.Add(1) == int64(parents*partsKids) {
					close(gate)
				}
				select {
				case <-gate:
					return i, nil
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			})
			if err != nil || i%partsKids >= bad {
				return o, err
			}
			if _, again := tried.LoadOrStore(i, true); !again {
				refs.Store(i, workflow.Info(ctx).Ref)
				fails <- i
				return 0, workflow.Permanent(errors.New("a bug in the body"))
			}
			return o, nil
		})
		type seen struct {
			Children int
			Failed   []int // the inputs of the children the parent saw fail
		}
		parent := workflow.Define("race-parent", func(ctx workflow.Ctx, p int) (seen, error) {
			ins := make([]int, partsKids)
			for i := range ins {
				ins[i] = p*partsKids + i
			}
			g, err := workflow.Spawn(ctx, "kids", kid, ins)
			if err != nil {
				return seen{}, err
			}
			res, err := workflow.Wait(ctx, "all", g.Done())
			if err != nil {
				return seen{}, err
			}
			out := seen{Children: len(res.Children)}
			for _, c := range res.Children {
				if c.Status != workflow.StatusDone {
					out.Failed = append(out.Failed, ins[c.Index])
				}
			}
			return out, nil
		})
		var eng *engine.Engine
		for i := range 2 {
			en := engine.New(openPool(t, e, loc).Backend(), engine.Poll(10*time.Millisecond), engine.Node("race"+string(rune('a'+i))))
			w := en.Worker(engine.Slots(parents*partsKids/2 + 50))
			if err := w.Register(parent, kid); err != nil {
				t.Fatal(err)
			}
			runWorker(t, ctx, w)
			eng = en
		}
		var hs []workflow.Handle[seen]
		for p := range parents {
			h, err := parent.Start(ctx, eng, p)
			if err != nil {
				t.Fatal(err)
			}
			hs = append(hs, h)
		}
		var wg sync.WaitGroup
		results := make([]outcome, parents*partsKids)
		for range parents * bad {
			select {
			case i := <-fails:
				wg.Add(1)
				go func() {
					defer wg.Done()
					v, _ := refs.Load(i)
					ref := v.(workflow.RunRef)
					results[i].ref = ref
					for ctx.Err() == nil {
						info, err := eng.Info(ctx, ref)
						if err != nil {
							t.Error(err)
							return
						}
						if info.Status == workflow.StatusFailed {
							break
						}
						time.Sleep(time.Millisecond) // a poll of its own: until ends the test, which a goroutine may not
					}
					switch err := eng.Resume(ctx, ref); {
					case err == nil:
						results[i].resumed = true
					case !errors.Is(err, journal.ErrMisuse) && !errors.Is(err, journal.ErrRunEnded):
						t.Errorf("resume of child %d: %v", i, err)
					}
				}()
			case <-ctx.Done():
				t.Fatal("the children never failed")
			}
		}
		wg.Wait()
		resumed := 0
		for p, h := range hs {
			got, err := h.Result(ctx)
			if err != nil {
				t.Fatalf("parent %d: %v", p, err)
			}
			if got.Children != partsKids {
				t.Errorf("parent %d saw %d children, want %d", p, got.Children, partsKids)
			}
			failed := map[int]bool{}
			for _, i := range got.Failed {
				failed[i] = true
			}
			for i := p * partsKids; i < p*partsKids+bad; i++ {
				if results[i].resumed {
					resumed++
				}
				if failed[i] == results[i].resumed {
					t.Errorf("child %d: resumed %v, and its parent saw it fail %v", i, results[i].resumed, failed[i])
				}
				delete(failed, i)
			}
			if len(failed) > 0 {
				t.Errorf("parent %d saw children fail that did not: %v", p, failed)
			}
		}
		t.Logf("%d of %d resumes came before the group closed", resumed, parents*bad)
		if resumed == 0 && e.Name == "postgres" {
			t.Error("no resume came before its group closed: only one of the two orders was tried")
		}
	})
}

// openPool opens a store whose pool is small enough that SQLite's writers do
// not spend the test waiting for each other.
func openPool(t *testing.T, e enginetest.Engine, loc string) *sqlstore.Store {
	s := e.Open(t, loc)
	if e.Name == "sqlite" {
		s.DB().SetMaxOpenConns(4)
	}
	return s
}

// countingParent spawns n children of kid, waits for Done and returns how
// many ended done with their own index as the output; another end is an error.
func countingParent(name string, kid workflow.Flow[int, int]) workflow.Flow[int, int] {
	return workflow.Define(name, func(ctx workflow.Ctx, n int) (int, error) {
		ins := make([]int, n)
		for i := range ins {
			ins[i] = i
		}
		g, err := workflow.Spawn(ctx, "kids", kid, ins)
		if err != nil {
			return 0, err
		}
		res, err := workflow.Wait(ctx, "all", g.Done())
		if err != nil {
			return 0, err
		}
		for _, c := range res.Children {
			if c.Status != workflow.StatusDone || c.Out != c.Index {
				return 0, errors.New("a child ended " + string(c.Status))
			}
		}
		return len(res.Children), nil
	})
}

// TestPartsFillAtTheSameMoment: in each of many groups of two
// parts, every child has ended but the last of each part, and those two end
// at the same moment. In half of the groups a failed child of part 0 is also
// reset at that moment, racing the end that fills its part. Every group
// closes exactly once, with every child's end; a reset that was accepted
// shows the end of the child's second try, and each part's count is right.
func TestPartsFillAtTheSameMoment(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const size = 128 // two parts of 64
		groups := 24
		if e.Name == "sqlite" {
			groups = 4 // one writer at a time: the race is on Postgres
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := openPool(t, e, loc)
		db := s.DB()
		type gate struct {
			open    chan struct{}
			held    atomic.Int64  // of the two last children, how many wait now
			failed  chan struct{} // child 0 failed once
			ref     workflow.RunRef
			again   atomic.Bool
			resetOK bool
		}
		gates := make([]*gate, groups)
		for g := range gates {
			gates[g] = &gate{open: make(chan struct{}), failed: make(chan struct{})}
		}
		kid := workflow.Define("last-kid", func(ctx workflow.Ctx, i int) (int, error) {
			g, idx := gates[i/size], i%size
			if idx == 0 && i/size%2 == 1 && !g.again.Swap(true) {
				g.ref = workflow.Info(ctx).Ref
				close(g.failed)
				return 0, workflow.Permanent(errors.New("a bug in the body"))
			}
			return workflow.Run(ctx, "work", func(ctx context.Context) (int, error) {
				if idx < size-2 {
					return i, nil
				}
				g.held.Add(1)
				defer g.held.Add(-1) // a body that lost its lease waits no more; the run's next one does
				select {
				case <-g.open:
					return i, nil
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			})
		})
		parent := workflow.Define("last-parent", func(ctx workflow.Ctx, p int) (int, error) {
			ins := make([]int, size)
			for i := range ins {
				ins[i] = p*size + i
			}
			g, err := workflow.Spawn(ctx, "kids", kid, ins)
			if err != nil {
				return 0, err
			}
			res, err := workflow.Wait(ctx, "all", g.Done())
			if err != nil {
				return 0, err
			}
			done := 0
			for _, c := range res.Children {
				if c.Status == workflow.StatusDone {
					done++
				}
			}
			if len(res.Children) != size {
				return 0, errors.New("Done misses an end")
			}
			return done, nil
		})
		var eng *engine.Engine
		for _, node := range []string{"last-a", "last-b"} {
			en := engine.New(openPool(t, e, loc).Backend(), engine.Poll(10*time.Millisecond), engine.Node(node))
			w := en.Worker(engine.Slots(200))
			if err := w.Register(parent, kid); err != nil {
				t.Fatal(err)
			}
			runWorker(t, ctx, w)
			eng = en
		}
		hs := make([]workflow.Handle[int], groups)
		for p := range hs {
			h, err := parent.Start(ctx, eng, p)
			if err != nil {
				t.Fatal(err)
			}
			hs[p] = h
		}
		var wg sync.WaitGroup
		for p, g := range gates {
			wg.Add(1)
			go func() {
				defer wg.Done()
				where := " WHERE parent = '" + string(hs[p].Ref().ID) + "'"
				for { // every end but the last of each part is counted
					var parts, ended int
					if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(ended), 0) FROM "+e.Table(loc, "group_parts")+where).Scan(&parts, &ended); err != nil {
						t.Error(err)
						return
					}
					if ended == size-2 && g.held.Load() == 2 {
						break
					}
					time.Sleep(20 * time.Millisecond) // a poll of its own, as above
				}
				if p%2 == 0 {
					close(g.open)
					return
				}
				<-g.failed
				start := make(chan struct{})
				var both sync.WaitGroup
				both.Add(1)
				go func() {
					defer both.Done()
					<-start
					time.Sleep(time.Duration(p%5) * time.Millisecond) // the reset lands before, at and after the ends
					err := eng.Reset(ctx, g.ref, journal.ResetRequest{From: journal.FromBody})
					g.resetOK = err == nil
					if err != nil && !errors.Is(err, journal.ErrMisuse) && !errors.Is(err, journal.ErrRunEnded) && !errors.Is(err, journal.ErrLeaseLost) { // the last: the parent ended first, and cancelled it under the operator
						t.Errorf("reset in group %d: %v", p, err)
					}
				}()
				close(start)
				if p == 1 { // here the reset comes first for sure
					both.Wait()
				}
				close(g.open)
				both.Wait()
			}()
		}
		wg.Wait()
		accepted := 0
		for p, h := range hs {
			want := size
			if p%2 == 1 {
				if gates[p].resetOK {
					accepted++
				} else {
					want-- // the parent saw child 0 failed
				}
			}
			if got, err := h.Result(ctx); err != nil || got != want {
				t.Errorf("group %d: %d children done (%v), want %d", p, got, err, want)
			}
			var parts, short, filled, closed int
			where := " WHERE parent = '" + string(h.Ref().ID) + "'"
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(CASE WHEN ended = size THEN 0 ELSE 1 END), 0) FROM "+e.Table(loc, "group_parts")+where).Scan(&parts, &short); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRowContext(ctx, "SELECT filled, closed FROM "+e.Table(loc, "groups")+where).Scan(&filled, &closed); err != nil {
				t.Fatal(err)
			}
			if parts != 2 || short != 0 || filled != 2 || closed != 1 {
				t.Errorf("group %d: %d parts, %d of them not full, %d counted full, closed %d; want 2, 0, 2, 1", p, parts, short, filled, closed)
			}
		}
		t.Logf("%d of %d resets came before the group closed", accepted, groups/2)
		if !gates[1].resetOK {
			t.Error("a reset beside an open group was refused")
		}
	})
}

// TestTakeBackWaitsAtThePartFirst (Postgres):
// a reset of a child whose part another end holds waits at the part and holds
// nothing of the group row meanwhile. The end that holds the part goes on to
// the group row when it fills the part, so a reset that took the group row
// first would wait for that end while the end waits for it.
func TestTakeBackWaitsAtThePartFirst(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	loc := e.Loc(t)
	s := e.Open(t, loc)
	db := e.Open(t, loc).DB()
	open := make(chan struct{})
	var fixed atomic.Bool
	kid := workflow.Define("order-kid", func(ctx workflow.Ctx, i int) (int, error) {
		if i == 0 && !fixed.Load() {
			return 0, workflow.Permanent(errors.New("a bug in the body"))
		}
		return workflow.Run(ctx, "work", func(ctx context.Context) (int, error) {
			select {
			case <-open:
				return i, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
	})
	parent := countingParent("order-parent", kid)
	eng := engine.New(s.Backend(), engine.Poll(10*time.Millisecond))
	w := eng.Worker()
	if err := w.Register(parent, kid); err != nil {
		t.Fatal(err)
	}
	runWorker(t, ctx, w)
	h, err := parent.Start(ctx, eng, 3)
	if err != nil {
		t.Fatal(err)
	}
	where := " WHERE parent = '" + string(h.Ref().ID) + "'"
	groups, parts := e.Table(loc, "groups"), e.Table(loc, "group_parts")
	some := func(what, q string) {
		t.Helper()
		until(t, ctx, what, func() bool {
			var n int
			if err := db.QueryRowContext(ctx, q).Scan(&n); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			return n > 0
		})
	}
	some("the failed child's end", "SELECT COUNT(*) FROM "+parts+where+" AND ended = 1")
	var bad string
	if err := db.QueryRowContext(ctx, "SELECT id FROM "+e.Table(loc, "runs")+where+" AND status = 'failed'").Scan(&bad); err != nil {
		t.Fatal(err)
	}
	end, err := db.BeginTx(ctx, nil) // an end that counted itself and has not committed
	if err != nil {
		t.Fatal(err)
	}
	defer end.Rollback()
	if _, err := end.ExecContext(ctx, "UPDATE "+parts+" SET ended = ended"+where); err != nil {
		t.Fatal(err)
	}
	fixed.Store(true)
	reset := make(chan error, 1)
	go func() {
		reset <- eng.Reset(ctx, workflow.RunRef{ID: workflow.RunID(bad)}, journal.ResetRequest{From: journal.FromBody})
	}()
	some("the reset waiting", "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%"+parts+"%'")
	if _, err := end.ExecContext(ctx, "SELECT size FROM "+groups+where+" FOR UPDATE NOWAIT"); err != nil {
		t.Errorf("the reset waits for the part and holds the group row: %v", err)
	}
	if err := end.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := <-reset; err != nil {
		t.Fatal(err)
	}
	close(open)
	if got, err := h.Result(ctx); err != nil || got != 3 {
		t.Fatalf("the parent saw %d children done (%v), want 3", got, err)
	}
}
