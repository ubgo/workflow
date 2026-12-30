package enginetest_test

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/pgnotify"
)

// envResultPrefix names, for the process TestResultWokenByTheNotice starts,
// the tables of the run it ends.
const envResultPrefix = "WFTEST_RESULT_PREFIX"

// everyWake is a listener that says when it called wake.
type everyWake struct {
	*pgnotify.Notifier
	woke chan struct{}
}

func (h everyWake) Listen(ctx context.Context, channel string, wake func()) error {
	return h.Notifier.Listen(ctx, channel, func() {
		wake()
		h.woke <- struct{}{}
	})
}

// looked is a backend that says when a run was read.
type looked struct {
	*sqlstore.Backend
	at chan struct{}
}

func (l looked) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	row, err := l.Backend.Get(ctx, ref)
	select {
	case l.at <- struct{}{}:
	default:
	}
	return row, err
}

// endsWhenTold is a flow whose one call ends when hold returns.
func endsWhenTold(hold func()) workflow.Flow[string, string] {
	return workflow.Define("result-notice", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "hold", func(context.Context) (string, error) { hold(); return "did " + in, nil })
	})
}

// TestResultWokenByTheNotice (design 6.2.1, 6.6): a process that waits for a
// run's result, with a worker that listens and a poll that is far away, has
// the result as soon as another process ends the run. Without a listener the
// same wait takes its whole poll.
func TestResultWokenByTheNotice(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	if prefix := os.Getenv(envResultPrefix); prefix != "" {
		endOneRun(t, enginetest.Postgres(dsn), prefix)
		return
	}
	t.Run("with a listener", func(t *testing.T) {
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		l := everyWake{pgnotify.New(db), make(chan struct{}, 100)}
		if took := waitForResult(t, dsn, time.Minute, l); took > quick {
			t.Fatalf("the result came %v after the other process ended the run, under a poll of a minute: no notice reached the waiter", took)
		}
	})
	t.Run("without", func(t *testing.T) {
		const poll = 5 * time.Second
		if took := waitForResult(t, dsn, poll, everyWake{}); took < poll/2 {
			t.Fatalf("the result came after %v, long before the poll of %v: something else woke the waiter", took, poll)
		}
	})
}

// waitForResult has another process end a run this one waits for, and answers
// how long after it was told to end the result came.
func waitForResult(t *testing.T, dsn string, poll time.Duration, l everyWake) time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel) // after the other process has ended
	e := enginetest.Postgres(dsn)
	prefix := e.Loc(t)
	var opts []sqlstore.Option
	if l.Notifier != nil {
		opts = append(opts, sqlstore.WithListener(l))
	}
	be := looked{e.Open(t, prefix, opts...).Backend(), make(chan struct{}, 1)}
	eng := engine.New(be, engine.Poll(poll), engine.Node("waiter"))
	w := eng.Worker() // it serves another flow: only a worker listens
	if err := w.Register(workflow.Define("another", func(_ workflow.Ctx, in string) (string, error) { return in, nil })); err != nil {
		t.Fatal(err)
	}
	runWorker(t, ctx, w)
	hears := func() {
		if l.Notifier != nil {
			within(t, l.woke, time.Now(), "a notice")
		}
	}
	hears() // it listens from now on
	h, err := endsWhenTold(nil).Start(ctx, eng, "x")
	if err != nil {
		t.Fatal(err)
	}
	hears() // of the start: from here on the only news is the end
	running, end := otherProcess(t, ctx, prefix)
	within(t, running, time.Now(), "the other process's call")

	select {
	case <-be.at: // of the start
	default:
	}
	type result struct {
		out string
		err error
	}
	got := make(chan result, 1)
	go func() {
		out, err := h.Result(ctx)
		got <- result{out, err}
	}()
	within(t, be.at, time.Now(), "the wait's first look")
	since := time.Now()
	end()
	r := <-got
	took := time.Since(since).Round(time.Millisecond)
	if r.err != nil || r.out != "did x" {
		t.Fatalf("%q %v after %v", r.out, r.err, took)
	}
	t.Logf("the result after %v under a poll of %v", took, poll)
	return took
}

// otherProcess starts this test again as a process whose worker runs the run:
// running tells that it is inside the call, end lets the call end.
func otherProcess(t *testing.T, ctx context.Context, prefix string) (running <-chan struct{}, end func()) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestResultWokenByTheNotice$", "-test.count=1")
	cmd.Env = append(os.Environ(), envResultPrefix+"="+prefix)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	inside, read := make(chan struct{}, 1), make(chan struct{})
	go func() {
		defer close(read)
		for sc := bufio.NewScanner(out); sc.Scan(); {
			if strings.HasSuffix(sc.Text(), "inside") {
				inside <- struct{}{}
			}
		}
	}()
	t.Cleanup(func() {
		_ = in.Close() // it ends when its input does
		<-read
		if err := cmd.Wait(); err != nil {
			t.Errorf("the other process: %v", err)
		}
	})
	return inside, func() {
		if _, err := io.WriteString(in, "end\n"); err != nil {
			t.Error(err)
		}
	}
}

// endOneRun is the other process: its worker runs the run, whose call ends at
// a line of input, and works on until the input ends.
func endOneRun(t *testing.T, e enginetest.Engine, prefix string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	in := bufio.NewReader(os.Stdin)
	fl := endsWhenTold(func() {
		_, _ = os.Stdout.WriteString("inside\n")
		_, _ = in.ReadString('\n')
	})
	eng := engine.New(e.Open(t, prefix).Backend(), engine.Poll(50*time.Millisecond), engine.Node("ender"))
	w := eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	runWorker(t, ctx, w)
	if err := eng.Idle(ctx); err != nil { // the run has ended, or a poll will find it
		t.Fatal(err)
	}
	if _, err := in.ReadString('\n'); !errors.Is(err, io.EOF) {
		t.Fatalf("the input: %v", err)
	}
}
