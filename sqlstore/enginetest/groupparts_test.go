package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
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
// resumed as soon as they fail. In every second group one child works on until the
// resumes were answered, so those come before the close; in the others they race it.
// Whichever comes first, every parent gets one Done with an end for every child, and
// a child's end in it is the resumed one exactly when the resume was accepted. Each
// group is closed by one write, and its parent keeps one Done: a second close that
// changes nothing is an error too.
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
		var fixed sync.Map // the input of a bad child whose body has its bug no more
		var told bell      // a child's status changed
		type outcome struct {
			ref     workflow.RunRef
			resumed bool
		}
		type held struct {
			left atomic.Int64  // the resumes of the group that have no answer yet
			done chan struct{} // closed when left is 0
		}
		resumes := make([]*held, parents)
		for p := range resumes {
			resumes[p] = &held{done: make(chan struct{})}
			resumes[p].left.Store(bad)
		}
		waits := func(i int) bool { return i/partsKids%2 == 0 && i%partsKids == partsKids-1 }
		fails := make(chan int, parents*bad)
		var refs sync.Map // the input of a bad child -> its run
		kid := workflow.Define("race-kid", func(ctx workflow.Ctx, i int) (int, error) {
			o, err := workflow.Run(ctx, "work", func(ctx context.Context) (int, error) {
				if running.Add(1) == int64(parents*partsKids) {
					close(gate)
				}
				select {
				case <-gate:
				case <-ctx.Done():
					return 0, ctx.Err()
				}
				if waits(i) {
					select {
					case <-resumes[i/partsKids].done:
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				}
				return i, nil
			})
			if err != nil || i%partsKids >= bad {
				return o, err
			}
			if _, ok := fixed.Load(i); !ok { // each try before the resume, also one after a lost lease
				if _, again := refs.LoadOrStore(i, workflow.Info(ctx).Ref); !again {
					fails <- i
				}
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
		store := openPool(t, e, loc)
		var stops []func()
		for i := range 2 {
			if i > 0 {
				store = openPool(t, e, loc)
			}
			en := engine.New(store.Backend(), engine.Poll(10*time.Millisecond), engine.Node("race"+string(rune('a'+i))), told.ringAt("race-kid"))
			w := en.Worker(engine.Slots(parents*partsKids/2 + 50))
			if err := w.Register(parent, kid); err != nil {
				t.Fatal(err)
			}
			stops = append(stops, runWorker(t, ctx, w))
			eng = en
		}
		closes := countCloses(t, e, store.DB(), loc)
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
					defer func() {
						if h := resumes[i/partsKids]; h.left.Add(-1) == 0 {
							close(h.done)
						}
					}()
					v, _ := refs.Load(i)
					ref := v.(workflow.RunRef)
					results[i].ref = ref
					var looked error
					var last workflow.RunStatus
					if err := told.wait(ctx, func() bool {
						info, err := eng.Info(ctx, ref)
						looked, last = err, info.Status
						// Cancelled: its parent got Done and ended before this look, so the resume is refused.
						return err != nil || last == workflow.StatusFailed || last == workflow.StatusCancelled
					}); err != nil || looked != nil {
						t.Errorf("child %d never read as failed, but as %q: %v, %v", i, last, err, looked)
						return
					}
					fixed.Store(i, true)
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
				} else if p%2 == 0 {
					t.Errorf("child %d: its resume was refused beside an open group", i)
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
		for _, stop := range stops {
			stop() // nothing closes a group after the counts
		}
		for p, h := range hs {
			if n := closes(h.Ref().ID); n != 1 {
				t.Errorf("%d writes closed the group of parent %d, want 1", n, p)
			}
			if n := keptDones(t, store, h.Ref().ID); n != 1 {
				t.Errorf("parent %d keeps %d Dones of its group, want 1", p, n)
			}
		}
		t.Logf("%d of %d resumes came before the group closed", resumed, parents*bad)
	})
}

// countCloses makes the database count each write that closes a group, or closes it again.
// The answer reads how many did so for the groups of a parent.
func countCloses(t *testing.T, e enginetest.Engine, db *sql.DB, loc string) func(parent workflow.RunID) int {
	t.Helper()
	groups, closes := e.Table(loc, "groups"), e.Table(loc, "closes")
	insert := "INSERT INTO " + closes + " (parent) VALUES (NEW.parent);"
	on := "CREATE TRIGGER count_closes AFTER UPDATE ON " + groups + " FOR EACH ROW WHEN (NEW.closed = 1) "
	steps := []string{"CREATE TABLE " + closes + " (parent TEXT NOT NULL)", on + "BEGIN " + insert + " END"}
	if e.Name == "postgres" {
		fn := loc + "count_closes()"
		steps = []string{steps[0], "CREATE FUNCTION " + fn + " RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " + insert + " RETURN NEW; END $$",
			on + "EXECUTE FUNCTION " + fn}
		t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP FUNCTION IF EXISTS "+fn+" CASCADE") })
	}
	for _, q := range steps {
		if _, err := db.ExecContext(t.Context(), q); err != nil {
			t.Fatal(err)
		}
	}
	return func(parent workflow.RunID) (n int) {
		t.Helper()
		if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+closes+" WHERE parent = "+ph(e, 1), string(parent)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
}

// keptDones counts the Dones of groups that a run keeps, taken or not, and those that came
// after it had ended.
func keptDones(t *testing.T, s *sqlstore.Store, run workflow.RunID) (n int) {
	t.Helper()
	v, err := s.Backend().View(t.Context(), run)
	if err != nil {
		t.Fatal(err)
	}
	records := v.Records
	for _, p := range v.Past {
		records = append(records, p.Records...)
	}
	for _, r := range records {
		if r.Kind == journal.KindSignal && strings.HasPrefix(r.ID, "~group/") {
			n++
		}
	}
	return n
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

// resetOrder is when the failed child of a group is reset, beside the last two ends.
type resetOrder string

const (
	noReset     resetOrder = "never"
	resetFirst  resetOrder = "before the ends"
	resetLast   resetOrder = "after the group closed"
	resetBeside resetOrder = "with the ends"
)

// resetIn is the order in group p: a reset in each odd one, in each order by turns.
func resetIn(p int) resetOrder {
	if p%2 == 0 {
		return noReset
	}
	return []resetOrder{resetFirst, resetLast, resetBeside}[p/2%3]
}

// TestPartsFillAtTheSameMoment: in each of many groups of two
// parts, every child has ended but the last of each part, and those two end
// at the same moment. In half of the groups a failed child of part 0 is reset too:
// before those ends, after the group closed, or at the same moment, racing the end
// that fills its part. Every group closes exactly once, with every child's end; a
// reset that was accepted shows the end of the child's second try, and each part's
// count is right.
func TestPartsFillAtTheSameMoment(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const size = 128 // two parts of 64
		groups := 24
		if e.Name == "sqlite" {
			groups = 6 // one writer at a time: the race is on Postgres, and here each order comes once
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := openPool(t, e, loc)
		db := s.DB()
		type gate struct {
			open    chan struct{}
			held    atomic.Int64                    // of the two last children, how many wait now
			ref     atomic.Pointer[workflow.RunRef] // of child 0
			fixed   atomic.Bool                     // child 0's body has its bug no more
			resetOK bool
		}
		var told bell // a child's status changed, or one of the last two began to wait
		gates := make([]*gate, groups)
		for g := range gates {
			gates[g] = &gate{open: make(chan struct{})}
		}
		kid := workflow.Define("last-kid", func(ctx workflow.Ctx, i int) (int, error) {
			g, idx := gates[i/size], i%size
			if idx == 0 && i/size%2 == 1 && !g.fixed.Load() { // each try before the reset, also one after a lost lease
				ref := workflow.Info(ctx).Ref
				g.ref.Store(&ref)
				return 0, workflow.Permanent(errors.New("a bug in the body"))
			}
			return workflow.Run(ctx, "work", func(ctx context.Context) (int, error) {
				if idx < size-2 {
					return i, nil
				}
				g.held.Add(1)
				told.ring()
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
			en := engine.New(openPool(t, e, loc).Backend(), engine.Poll(10*time.Millisecond), engine.Node(node), told.ringAt("last-kid", "last-parent"))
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
				var looked error
				if err := told.wait(ctx, func() bool { // every end but the last of each part is counted
					if g.held.Load() != 2 {
						return false
					}
					var parts, ended int
					looked = db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(ended), 0) FROM "+e.Table(loc, "group_parts")+where).Scan(&parts, &ended)
					return looked != nil || ended == size-2
				}); err != nil || looked != nil {
					t.Errorf("group %d: the ends before the last two: %v, %v", p, err, looked)
					return
				}
				if p%2 == 0 {
					close(g.open)
					return
				}
				reset := func() { // child 0 failed: its end is one of those counted
					g.fixed.Store(true)
					err := eng.Reset(ctx, *g.ref.Load(), journal.ResetRequest{From: journal.FromBody})
					g.resetOK = err == nil
					if err != nil && !errors.Is(err, journal.ErrMisuse) && !errors.Is(err, journal.ErrRunEnded) && !errors.Is(err, journal.ErrLeaseLost) { // the last: the parent ended first, and cancelled it under the operator
						t.Errorf("reset in group %d: %v", p, err)
					}
				}
				switch resetIn(p) {
				case resetFirst:
					reset()
					close(g.open)
				case resetLast:
					close(g.open)
					if err := told.wait(ctx, func() bool {
						var closed int
						looked = db.QueryRowContext(ctx, "SELECT closed FROM "+e.Table(loc, "groups")+where).Scan(&closed)
						return looked != nil || closed == 1
					}); err != nil || looked != nil {
						t.Errorf("group %d never closed: %v, %v", p, err, looked)
						return
					}
					reset()
				default:
					var both sync.WaitGroup
					both.Go(reset)
					close(g.open)
					both.Wait()
				}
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
		for p, g := range gates {
			if order := resetIn(p); order == resetFirst && !g.resetOK || order == resetLast && g.resetOK {
				t.Errorf("group %d: the reset came %s, and was let through: %v", p, order, g.resetOK)
			}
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
