package enginetest_test

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// planRuns makes n runs of the flow plan, and answers the last id there is then.
func (r *rig) planRuns(n int) (last string) {
	r.t.Helper()
	for n > 0 {
		part := make([]backend.NewRun, min(n, 500))
		for i := range part {
			part[i] = planRun()
		}
		r.add(part...)
		n -= len(part)
	}
	if err := r.s.DB().QueryRowContext(r.ctx, "SELECT MAX(id) FROM "+r.e.Table(r.loc, "runs")).Scan(&last); err != nil {
		r.t.Fatal(err)
	}
	return last
}

// TestAMoveOfManyRunsGoesInParts: a move of 4,000 runs is saved in parts. In one
// transaction it would hold the row of each running run among them, and on SQLite the
// write lock of the file, until the last is moved, and no lease is renewed meanwhile.
func TestAMoveOfManyRunsGoesInParts(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const runs = 4000
		r := newRig(t, limited(t, 4*time.Minute), e, nil)
		r.planRuns(runs)
		running := r.claim(1, "plan")
		if len(running) != 1 {
			t.Fatal("setting: no run was claimed")
		}
		type answer struct {
			n    int
			err  error
			took time.Duration
		}
		done, renewed := make(chan answer, 1), make(chan time.Duration, 1)
		over := make(chan struct{})
		go func() {
			began := time.Now()
			n, err := r.be.MoveMatching(r.ctx, backend.MoveFilter{Flow: "plan", Pin: 1}, 2, runs)
			close(over)
			done <- answer{n, err, time.Since(began)}
		}()
		go func() {
			var longest time.Duration
			defer func() { renewed <- longest }()
			for {
				began := time.Now()
				if _, err := r.be.Renew(r.ctx, running[0].Row.ID, running[0].Lease, time.Minute); err != nil {
					t.Errorf("a renewal beside the move: %v", err)
					return
				}
				longest = max(longest, time.Since(began))
				select {
				case <-over:
					return
				case <-time.After(time.Millisecond):
				}
			}
		}()
		between, looks := 0, 0 // looks that found a part of the move saved
		for going := true; going; {
			select {
			case <-over:
				going = false
			default:
				looks++
				if n := r.countRuns("pin = 2"); n > 0 && n < runs {
					between++
				}
			}
		}
		a, longest := <-done, <-renewed
		if a.err != nil || a.n != runs {
			t.Fatalf("moved %d runs, %v; want %d", a.n, a.err, runs)
		}
		if looks < 20 {
			t.Fatalf("setting: only %d looks during the move, so they prove nothing", looks)
		}
		t.Logf("the move took %v, the longest renewal beside it %v; %d of %d looks found a part saved", a.took, longest, between, looks)
		if between == 0 {
			t.Errorf("%d runs were moved in one transaction of %v: a renewal beside it waited %v", runs, a.took, longest)
		}
	})
}

// TestAMoveThatFailsSaysHowManyItMoved: a move that fails after its first part answers the
// runs it has moved beside the error, and the same call again moves the others.
func TestAMoveThatFailsSaysHowManyItMoved(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const runs = 700
		r := newRig(t, limited(t, 2*time.Minute), e, nil)
		last := r.planRuns(runs)
		table := e.Table(r.loc, "runs")
		refuse := "CREATE TRIGGER no_move BEFORE UPDATE ON " + table + " WHEN OLD.id = '" + last + "' BEGIN SELECT RAISE(ABORT, 'no move'); END"
		allow := "DROP TRIGGER no_move"
		if e.Name == "postgres" {
			refuse = "ALTER TABLE " + table + " ADD CONSTRAINT no_move CHECK (id <> '" + last + "') NOT VALID"
			allow = "ALTER TABLE " + table + " DROP CONSTRAINT no_move"
		}
		exec := func(q string) {
			t.Helper()
			if _, err := r.s.DB().ExecContext(r.ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		move := func() (int, error) {
			return r.be.MoveMatching(r.ctx, backend.MoveFilter{Flow: "plan", Pin: 1}, 2, runs)
		}
		exec(refuse)
		n, err := move()
		if err == nil {
			t.Fatal("setting: the move of a run that cannot be written did not fail")
		}
		if moved := r.countRuns("pin = 2"); n == 0 || n != moved {
			t.Errorf("a move that failed (%v) answers %d moved runs, want the %d that are, and some", err, n, moved)
		}
		exec(allow)
		if rest, err := move(); err != nil || n+rest != runs {
			t.Errorf("the same call again moved %d runs, %v; want the other %d", rest, err, runs-n)
		}
	})
}
