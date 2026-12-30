package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
)

// TestOutput holds the program to output.txt, whose parts the page shows.
func TestOutput(t *testing.T) {
	var got bytes.Buffer
	if err := run(t.Context(), &got); err != nil {
		t.Fatal(err, "\n", &got)
	}
	b, err := os.ReadFile("output.txt")
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	for line := range strings.Lines(string(b)) {
		if !strings.HasPrefix(line, "# snippet:") {
			want.WriteString(line)
		}
	}
	if got.String() != want.String() {
		t.Fatalf("got:\n%s\nwant:\n%s", &got, &want)
	}
}

func alerts(t *testing.T, eng *engine.Engine, want ...string) {
	t.Helper()
	got, err := check(t.Context(), eng)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %q, %v, want %q", got, err, want)
	}
}

// The check of the page names a failed run, a queue that is late and a missing
// worker, and is silent about a queue somebody paused.
func TestCheck(t *testing.T) {
	ctx, clk := t.Context(), clock.NewFake(monday)
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk), engine.Log(nil))
	bad := workflow.Define("bad", func(workflow.Ctx, string) (string, error) { return "", errors.New("no") })
	alerts(t, eng, "no worker is alive")

	worker := eng.Worker(engine.Queues("")) // nobody takes "slow"
	slow := workflow.Define("slow", func(workflow.Ctx, string) (string, error) { return "", nil }, workflow.Queue("slow"))
	if err := worker.Register(bad, slow); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	defer func() {
		if err := errors.Join(worker.Drain(ctx), <-ended); err != nil {
			t.Error(err)
		}
	}()
	if err := worker.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	alerts(t, eng)

	if _, err := bad.Start(ctx, eng, ""); err != nil {
		t.Fatal(err)
	}
	if err := worker.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	failed := "1 run(s) failed"
	alerts(t, eng, failed)

	if _, err := slow.Start(ctx, eng, ""); err != nil {
		t.Fatal(err)
	}
	clk.Advance(6 * time.Minute)
	if err := worker.Idle(ctx); err != nil { // it looks again: it is alive
		t.Fatal(err)
	}
	alerts(t, eng, failed, `queue "slow": the oldest run is 6m0s late`)
	if err := eng.Pause(ctx, backend.PauseTarget{Queue: "slow"}); err != nil {
		t.Fatal(err)
	}
	alerts(t, eng, failed)
}

// More runs wait than the look at the queues reads. The failed ones are found
// all the same, and the check says that it did not see everything.
func TestCheckWithManyRuns(t *testing.T) {
	ctx, clk := t.Context(), clock.NewFake(monday)
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk), engine.Log(nil))
	bad := workflow.Define("bad", func(workflow.Ctx, int) (int, error) { return 0, errors.New("no") })
	worker := eng.Worker()
	if err := worker.Register(bad); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	defer func() {
		if err := errors.Join(worker.Drain(ctx), <-ended); err != nil {
			t.Error(err)
		}
	}()
	start := func(n int, opts ...workflow.StartOption) {
		t.Helper()
		for i := range n {
			if _, err := bad.Start(ctx, eng, i, opts...); err != nil {
				t.Fatal(err)
			}
		}
		if err := worker.Idle(ctx); err != nil {
			t.Fatal(err)
		}
	}
	start(3)
	start(10_000, workflow.At(monday.Add(24*time.Hour)))
	alerts(t, eng, "3 run(s) failed", "only 10000 runs were looked at: others may be late")
	start(97)
	alerts(t, eng, "100 runs or more are failed", "only 10000 runs were looked at: others may be late")
}

// While an old and a new release run side by side, each takes the runs it has
// the code of, and the old one leaves the others alone.
func TestRollingDeploy(t *testing.T) {
	ctx, path := t.Context(), filepath.Join(t.TempDir(), "shop.db")
	store, err := openSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(store.Migrate(ctx), store.DB().Close()); err != nil {
		t.Fatal(err)
	}
	var old, new bytes.Buffer
	s := shop{path: path, clk: clock.NewFake(monday), w: io.Discard}
	err = s.release(ctx, "old", func(ctx context.Context, oldEng *engine.Engine) error {
		if err := oldEng.Idle(ctx); err != nil {
			return err
		}
		return s.release(ctx, "new", func(ctx context.Context, eng *engine.Engine) error {
			fl := orderV2(&new)
			if err := s.order(ctx, eng, fl, "order-1"); err != nil {
				return err
			}
			if err := oldEng.Idle(ctx); err != nil {
				return err
			}
			// Both run: a start that names no version still gets the old one.
			v, err := versions.Read(ctx, eng.Backend(), "order")
			if err == nil && v.Current != 1 {
				t.Errorf("current is version %d", v.Current)
			}
			return err
		}, orderV1(&new), orderV2(&new))
	}, orderV1(&old))
	if err != nil || old.Len() > 0 || new.String() != "charge order-1\n" {
		t.Fatalf("%v, old did %q, new did %q", err, &old, &new)
	}
}

// The page tells to give a deploy's migrate step to several processes, and to
// run it again.
func TestMigrateTwice(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shop.db")
	ended := make(chan error, 3)
	for range 3 {
		go func() {
			store, err := openSQLite(path, sqlstore.WithClock(clock.NewFake(monday)))
			if err == nil {
				err = errors.Join(store.Migrate(t.Context()), store.Migrate(t.Context()), store.DB().Close())
			}
			ended <- err
		}()
	}
	for range 3 {
		if err := <-ended; err != nil {
			t.Error(err)
		}
	}
}

// The web server starts beside workers that accept what it sends, and before
// any worker, and it fails beside workers that do not.
func TestOpenWeb(t *testing.T) {
	ctx, s := t.Context(), shop{path: filepath.Join(t.TempDir(), "shop.db"), clk: clock.NewFake(monday), w: io.Discard}
	store, err := openSQLite(s.path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.DB().Close()
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	web := func() error {
		_, err := openWeb(ctx, store, "web", io.Discard, engine.Clock(s.clk))
		return err
	}
	if err := web(); err != nil {
		t.Errorf("no worker yet: %v", err)
	}
	for _, c := range []struct {
		body workflow.Definition
		want error
	}{
		{orderV1(io.Discard), nil},
		{workflow.Define("order", func(_ workflow.Ctx, in string) (string, error) { return in, nil }), workflow.ErrUnknownSignal},
	} {
		err := s.release(ctx, "server-a", func(ctx context.Context, eng *engine.Engine) error {
			if err := eng.Idle(ctx); err != nil {
				return err
			}
			if err := web(); !errors.Is(err, c.want) {
				t.Errorf("%v, want %v", err, c.want)
			}
			return nil
		}, c.body)
		if err != nil {
			t.Fatal(err)
		}
	}
}
