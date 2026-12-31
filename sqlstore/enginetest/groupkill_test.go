package enginetest_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// strict is an input its flow cannot read when it is negative.
type strict int

func (s *strict) UnmarshalJSON(b []byte) error {
	n, err := strconv.Atoi(string(b))
	if *s = strict(n); err == nil && n < 0 {
		err = errors.New("a negative number")
	}
	return err
}

// groupOf is a parent of n children, whose item bad cannot be read (-1: none),
// and the child, which counts its bodies in ran.
func groupOf(n, bad int, ran *atomic.Int64) (parent workflow.Flow[int, int], child workflow.Flow[strict, int]) {
	child = workflow.Define("kid", func(_ workflow.Ctx, i strict) (int, error) { ran.Add(1); return int(i), nil })
	return workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
		in := make([]strict, n)
		for i := range in {
			if in[i] = strict(i); i == bad {
				in[i] = -1
			}
		}
		g, err := workflow.Spawn(ctx, "kids", child, in, workflow.CountsOnly())
		if err != nil {
			return 0, err
		}
		all, err := workflow.Wait(ctx, "all", g.Done())
		return all.Succeeded, err
	}), child
}

// diesAt kills its process just before the at-th Create of children.
type diesAt struct {
	*sqlstore.Backend
	at int64
	n  atomic.Int64
}

func (d *diesAt) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	if runs[0].Parent != nil && d.n.Add(1) == d.at {
		die()
	}
	return d.Backend.Create(ctx, runs...)
}

// kidsIn counts the runs of the children.
func kidsIn(t *testing.T, e enginetest.Engine, s *sqlstore.Store, loc string) (all, done int) {
	t.Helper()
	q := "SELECT count(*), coalesce(sum(CASE WHEN status = 'done' THEN 1 ELSE 0 END), 0) FROM " + e.Table(loc, "runs") + " WHERE flow = 'kid'"
	if err := s.DB().QueryRowContext(t.Context(), q).Scan(&all, &done); err != nil {
		t.Fatal(err)
	}
	return all, done
}

// A worker process is killed between two parts of a big group. The next worker
// goes on from the children that are there: each exists once and runs once.
func TestAGroupGoesOnAfterAKillBetweenItsParts(t *testing.T) {
	const n = 350
	if os.Getenv(envKill) != "" { // the process that dies
		var ran atomic.Int64
		parent, _ := groupOf(n, -1, &ran)
		s := killStore(t, os.Getenv(envKillDB), os.Getenv(envKillLoc))
		defer s.DB().Close()
		be := &diesAt{Backend: s.Backend(), at: 3}
		w := engine.New(be, engine.Poll(20*time.Millisecond), engine.Lease(killLease)).Worker()
		if err := w.Register(parent); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		t.Fatalf("the worker ended: %v", w.Start(ctx))
	}
	if testing.Short() {
		t.Skip("kills processes; not in -short")
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		var ran atomic.Int64
		parent, child := groupOf(n, -1, &ran)
		loc := e.Loc(t)
		s := killStore(t, e.Name, loc)
		defer s.DB().Close()
		eng := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Lease(10*time.Second))
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		h, err := parent.Start(ctx, eng, 0)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAGroupGoesOnAfterAKillBetweenItsParts$", "-test.count=1")
		cmd.Env = append(os.Environ(), envKill+"="+t.TempDir(), envKillDB+"="+e.Name, envKillLoc+"="+loc)
		out, err := cmd.CombinedOutput()
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("the process was not killed: %v\n%s", err, out)
		}
		if all, _ := kidsIn(t, e, s, loc); all != 200 {
			t.Fatalf("%d children after the kill, want those of the first two parts", all)
		}
		w := eng.Worker(engine.Slots(8))
		if err := w.Register(parent, child); err != nil {
			t.Fatal(err)
		}
		wctx, stop := context.WithCancel(ctx)
		ended := make(chan error, 1)
		go func() { ended <- w.Start(wctx) }()
		defer func() { stop(); <-ended }()
		if got, err := h.Result(ctx); err != nil || got != n {
			t.Fatalf("the parent saw %d of %d children done, %v", got, n, err)
		}
		if all, done := kidsIn(t, e, s, loc); all != n || done != n || ran.Load() != n {
			t.Errorf("%d children, %d done, %d bodies ran; want %d of each", all, done, ran.Load(), n)
		}
	})
}

// An input the child's code cannot read, in the second part of a group, stops the
// parent before any child is there.
func TestAGroupWithAnUnreadableInputHasNoChild(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		var ran atomic.Int64
		parent, child := groupOf(250, 150, &ran)
		loc := e.Loc(t)
		s := e.Open(t, loc)
		eng := engine.New(s.Backend(), engine.Poll(20*time.Millisecond))
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		w := eng.Worker(engine.Slots(4))
		if err := w.Register(parent, child); err != nil {
			t.Fatal(err)
		}
		wctx, stop := context.WithCancel(ctx)
		ended := make(chan error, 1)
		go func() { ended <- w.Start(wctx) }()
		defer func() { stop(); <-ended }()
		h, err := parent.Start(ctx, eng, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Result(ctx); !errors.Is(err, workflow.ErrChanged) {
			t.Fatalf("the parent: %v, want ErrChanged", err)
		}
		if all, _ := kidsIn(t, e, s, loc); all != 0 || ran.Load() != 0 {
			t.Errorf("%d children, %d bodies ran; want none", all, ran.Load())
		}
	})
}
